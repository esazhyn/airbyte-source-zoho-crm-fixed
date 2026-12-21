"""Bounded-memory Deals, Contacts, Products and Products Form reads without the Get Records page_token ceiling."""

import datetime as dt
import logging
import re
import time

import requests

logger = logging.getLogger(__name__)
UTC = dt.timezone.utc
COQL_PAGE_SIZE = 2000
# Keep IDs and field names comfortably below ordinary HTTP URL size limits.
RECORD_BATCH_SIZE = 100
MANDATORY = ("id", "Deal_Name", "Stage", "Pipeline", "Owner", "Created_Time", "Modified_Time")
CONTACTS_MANDATORY = ("id", "Modified_Time")
# Keep an explicit allowlist; preserve the actual API name sent by discovery.
CATALOG_MODULES = frozenset({"products", "products_form"})

def is_catalog_module(api_name):
    return isinstance(api_name, str) and api_name.lower() in CATALOG_MODULES

def minimal_mandatory_fields(module):
    return module == "Contacts" or is_catalog_module(module)



def build_deals_batches(field_names, mandatory=MANDATORY):
    # Repeat identity and mandatory fields in each batch; versions come from COQL.
    extra = [name for name in dict.fromkeys(field_names) if name not in mandatory]
    size = 50 - len(mandatory)
    return [list(mandatory) + extra[i:i + size] for i in range(0, len(extra), size)] or [list(mandatory)]


def parse_time(value):
    if not isinstance(value, str):
        raise ValueError("Deals Modified_Time is missing or invalid")
    result = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    # Match the historical connector's handling of configured dates without an offset.
    return result.replace(tzinfo=UTC) if result.tzinfo is None else result.astimezone(UTC)


def stamp(value):
    return value.astimezone(UTC).isoformat(timespec="seconds")


def record_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[1-9][0-9]*", value):
        raise ValueError("Zoho returned an invalid record ID")
    return int(value)


class DealsReader:
    def __init__(self, api_url, authenticator, module, field_batches, minimum_snapshot_rows=1):
        if module not in ("Deals", "Potentials", "Contacts") and not is_catalog_module(module):
            raise ValueError("Unexpected keyset module API name")
        self.api_url = api_url.rstrip("/")
        self.authenticator = authenticator
        self.module = module
        self.mandatory = CONTACTS_MANDATORY if minimal_mandatory_fields(module) else MANDATORY
        self.field_batches = [list(batch) for batch in field_batches]
        if not self.field_batches or any(
            len(batch) > 50 or not set(self.mandatory).issubset(batch)
            for batch in self.field_batches
        ):
            raise ValueError("Deals batches must include mandatory fields and at most 50 fields")
        self.minimum_snapshot_rows = int(minimum_snapshot_rows)
        if self.minimum_snapshot_rows < 1:
            raise ValueError('Deals minimum snapshot rows must be positive')
        self.session = requests.Session()
        self.high_watermark = None

    def close(self):
        self.session.close()

    def _request(self, method, path, **kwargs):
        for attempt in range(6):
            try:
                response = self.session.request(
                    method, self.api_url + path,
                    headers=self.authenticator.get_auth_header(),
                    timeout=(15, 120), **kwargs
                )
            except (requests.ConnectionError, requests.Timeout):
                if attempt == 5:
                    raise
                time.sleep(min(2 ** attempt, 60))
                continue
            if response.status_code == 204:
                return {"data": [], "info": {"more_records": False, "count": 0}}
            if response.status_code == 429 or 500 <= response.status_code < 600:
                if attempt < 5:
                    try:
                        delay = float(response.headers.get("Retry-After", "0"))
                    except ValueError:
                        delay = 0
                    time.sleep(max(2 ** attempt, min(delay, 120)))
                    continue
            if not 200 <= response.status_code < 300:
                try:
                    code = response.json().get("code", "UNKNOWN")
                except (ValueError, AttributeError):
                    code = "UNKNOWN"
                if code == "OAUTH_SCOPE_MISMATCH":
                    raise RuntimeError("Deals COQL/Records access denied: add ZohoCRM.coql.READ and retain existing module scopes")
                raise RuntimeError("Deals API returned HTTP %s (%s)" % (response.status_code, code))
            payload = response.json()
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                raise RuntimeError("Deals API returned an invalid data envelope")
            return payload
        raise RuntimeError("Deals API retry limit reached")

    def _query(self, last_id, lower, upper, limit=COQL_PAGE_SIZE):
        criteria = "id > %d" % last_id if last_id else "id is not null"
        if lower is not None:
            criteria = "(%s and Modified_Time >= '%s')" % (criteria, stamp(lower))
        if upper is not None:
            criteria = "(%s and Modified_Time <= '%s')" % (criteria, stamp(upper))
        return "select id, Modified_Time from %s where %s order by id asc limit 0, %d" % (
            self.module, criteria, limit
        )

    def probe(self):
        # Check scope without reading a full snapshot.
        result = self._request("POST", "/crm/v8/coql", json={"select_query": self._query(0, None, None, 1)})
        if not result["data"]:
            raise RuntimeError("Deals COQL probe returned no rows; refusing to sync")
        record_id(result["data"][0].get("id"))
        parse_time(result["data"][0].get("Modified_Time"))

    def _snapshot_count(self):
        query = "select COUNT(id) from %s where id is not null" % self.module
        payload = self._request("POST", "/crm/v8/coql", json={"select_query": query})
        data = payload["data"]
        if len(data) != 1:
            raise RuntimeError("Deals count query returned an invalid result")
        value = data[0].get("COUNT(id)")
        if isinstance(value, bool) or not isinstance(value, int) or value < self.minimum_snapshot_rows:
            raise RuntimeError("Deals count below configured minimum (%s): %s" % (self.minimum_snapshot_rows, value))
        return value

    def _ids(self, lower, upper):
        last_id = 0
        while True:
            payload = self._request(
                "POST", "/crm/v8/coql",
                json={"select_query": self._query(last_id, lower, upper)}
            )
            data = payload["data"]
            info = payload.get("info")
            if not isinstance(info, dict) or not isinstance(info.get("more_records"), bool):
                raise RuntimeError("Deals COQL pagination metadata is missing")
            if len(data) > COQL_PAGE_SIZE or info.get("count", len(data)) != len(data):
                raise RuntimeError("Deals COQL page count does not match the response")
            if not data:
                if info["more_records"]:
                    raise RuntimeError("Deals COQL returned an empty non-final page")
                return
            for row in data:
                rid = record_id(row.get("id"))
                if rid <= last_id:
                    raise RuntimeError("Deals COQL cursor did not advance strictly")
                modified = parse_time(row.get("Modified_Time"))
                if lower is not None and modified < lower:
                    raise RuntimeError("Deals COQL returned a record below the cursor window")
                if upper is not None and modified > upper:
                    raise RuntimeError("Deals COQL returned a record above the cursor window")
                last_id = rid
                yield row["id"], modified
            if not info["more_records"] and len(data) < COQL_PAGE_SIZE:
                return

    def _versions(self, ids):
        # Get Records may omit Modified_Time even when explicitly requested.
        # COQL is the authoritative source for this field.
        expected = set(ids)
        if not ids or len(expected) != len(ids) or len(ids) > RECORD_BATCH_SIZE:
            raise ValueError("Invalid Deals version batch")
        numeric_ids = ",".join(str(record_id(rid)) for rid in ids)
        query = ("select id, Modified_Time from %s where id in (%s) "
                 "order by id asc limit 0, 100") % (self.module, numeric_ids)
        payload = self._request("POST", "/crm/v8/coql", json={"select_query": query})
        data = payload["data"]
        info = payload.get("info")
        if (not isinstance(info, dict) or info.get("more_records") is not False
                or info.get("count") != len(data)):
            raise RuntimeError("Deals COQL version batch has invalid pagination metadata")
        versions = {}
        for row in data:
            rid = row.get("id")
            record_id(rid)
            if rid not in expected or rid in versions:
                raise RuntimeError("Deals COQL version batch contains unexpected or duplicate IDs")
            versions[rid] = parse_time(row.get("Modified_Time"))
        if set(versions) != expected:
            raise RuntimeError("Deals COQL version batch incomplete; refusing partial snapshot")
        return versions

    def _hydrate(self, ids):
        expected = set(ids)
        required = set(self.mandatory) - {"Modified_Time"}
        # Read versions immediately before and after all field batches.
        # Emit nothing from a group until its IDs and observed versions agree.
        for attempt in range(3):
            before = self._versions(ids)
            merged = {}
            for batch in self.field_batches:
                fields = [field for field in batch if field != "Modified_Time"]
                payload = self._request(
                    "GET", "/crm/v8/" + self.module,
                    params={"ids": ",".join(ids), "fields": ",".join(fields), "per_page": len(ids)}
                )
                if payload.get("info", {}).get("more_records", False):
                    raise RuntimeError("Deals ID batch was unexpectedly paginated")
                seen = set()
                for row in payload["data"]:
                    rid = row.get("id")
                    record_id(rid)
                    if rid not in expected or rid in seen:
                        raise RuntimeError("Deals ID batch contains unexpected or duplicate IDs")
                    seen.add(rid)
                    if not required.issubset(row):
                        raise RuntimeError("Deals ID batch is missing mandatory fields")
                    merged.setdefault(rid, {}).update(row)
                if seen != expected:
                    raise RuntimeError("Deals ID batch incomplete; cursor not committed (record may have been deleted concurrently)")
            after = self._versions(ids)
            if before == after:
                for rid in ids:
                    merged[rid]["Modified_Time"] = stamp(after[rid])
                return [merged[rid] for rid in ids]
            logger.warning("%s changed during field batches; retrying the group (%s/3)", self.module, attempt + 1)
        raise RuntimeError("Deals field batches remained inconsistent; cursor not committed")

    def read(self, *, incremental, cursor):
        self.high_watermark = None
        # Full refresh must never inherit an incremental state filter.
        # Use a fixed incremental upper bound and replay one second at the lower
        # bound, including records sharing a timestamp. The state is committed by
        # the stream only after successful exhaustion of the entire iterator.
        lower = parse_time(cursor) - dt.timedelta(seconds=1) if incremental else None
        upper = dt.datetime.now(UTC).replace(microsecond=0) if incremental else None
        high = parse_time(cursor) if incremental else None
        self.probe()
        expected_before = self._snapshot_count() if not incremental else None
        logger.info("%s keyset read started: incremental=%s expected_snapshot=%s minimum_snapshot=%s",
                    self.module, incremental, expected_before, self.minimum_snapshot_rows)
        group = []
        total = 0
        for rid, modified in self._ids(lower, upper):
            group.append(rid)
            if incremental:
                high = max(high, modified)
            if len(group) == RECORD_BATCH_SIZE:
                yield from self._hydrate(group)
                total += len(group)
                group = []
        if group:
            yield from self._hydrate(group)
            total += len(group)
        if not incremental:
            expected_after = self._snapshot_count()
            if total < self.minimum_snapshot_rows or not min(expected_before, expected_after) <= total <= max(expected_before, expected_after):
                raise RuntimeError("Incomplete Deals snapshot: emitted=%s count_before=%s count_after=%s; refusing successful completion" %
                                   (total, expected_before, expected_after))
        if incremental:
            self.high_watermark = stamp(high)
        logger.info("%s keyset read completed: records=%s incremental=%s", self.module, total, incremental)
