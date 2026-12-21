import datetime as dt
import re
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from source_zoho_crm.deals_reader import (
    CONTACTS_MANDATORY, DealsReader, MANDATORY, build_deals_batches, parse_time, minimal_mandatory_fields
)
from source_zoho_crm.streams import IncrementalZohoCrmStream, DealsAvailabilityStrategy, module_stream_selected, normalize_stream_name, uses_keyset_reader, ZohoStreamFactory
from source_zoho_crm.source import SourceZohoCrm

TIME = "2026-12-01T10:00:00+00:00"


class FakeReader(DealsReader):
    def __init__(self, count, batches=None, failure=None, module="Deals"):
        super().__init__("https://example.invalid", None, module,
                         batches or [list(CONTACTS_MANDATORY if minimal_mandatory_fields(module) else MANDATORY)])
        self.count = count
        self.failure = failure
        self.queries = []
        self.get_calls = 0
        self.expected_count = count
        self.version_calls = 0

    def probe(self):
        # Tested separately against the real reader's request/response handling.
        return None

    def _request(self, method, path, **kwargs):
        if method == "POST":
            query = kwargs["json"]["select_query"]
            if query.startswith("select COUNT(id)"):
                return {"data": [{"COUNT(id)": self.expected_count}], "info": {"count": 1, "more_records": False}}
            if "id in (" in query:
                self.version_calls += 1
                ids = re.search(r"id in \(([^)]+)\)", query).group(1).split(",")
                modified = TIME
                if self.failure == "version" and self.version_calls % 2 == 0:
                    modified = "2026-12-01T10:00:01+00:00"
                if self.failure == "version_once" and self.version_calls >= 2:
                    modified = "2026-12-01T10:00:01+00:00"
                data = [{"id": rid, "Modified_Time": modified} for rid in ids]
                if self.failure == "version_missing":
                    data.pop()
                if self.failure == "version_duplicate":
                    data.append(data[0])
                if self.failure == "version_no_time":
                    data[0].pop("Modified_Time")
                return {"data": data, "info": {"count": len(data), "more_records": False}}
            self.queries.append(query)
            match = re.search(r"id > (\d+)", query)
            last = int(match.group(1)) if match else 0
            limit = int(query.rsplit(",", 1)[1])
            data = [{"id": str(i), "Modified_Time": TIME}
                    for i in range(last + 1, min(last + limit, self.count) + 1)]
            if self.failure == "stuck" and last:
                data = [{"id": str(last), "Modified_Time": TIME}]
            return {"data": data, "info": {"count": len(data),
                                            "more_records": last + limit < self.count}}
        self.get_calls += 1
        params = kwargs["params"]
        assert "page_token" not in params
        assert "If-Modified-Since" not in kwargs
        ids = params["ids"].split(",")
        fields = params["fields"].split(",")
        assert len(ids) <= 100 and len(fields) <= 50
        assert "Modified_Time" not in fields
        if self.failure == "api_error" and self.get_calls == 2:
            raise RuntimeError("simulated API failure")
        data = []
        for rid in ids:
            row = {field: "value-" + field for field in fields}
            row.update(id=rid)
            data.append(row)
        if self.failure == "missing" and self.get_calls == 2:
            data.pop()
        if self.failure == "duplicate" and self.get_calls == 2:
            data.append(data[0])
        return {"data": list(reversed(data)), "info": {"more_records": False}}


class TestDealsReader(unittest.TestCase):
    def test_batches_preserve_all_fields(self):
        fields = list(MANDATORY) + ["custom_%d" % i for i in range(147)]
        batches = build_deals_batches(fields)
        self.assertEqual(set(fields), set().union(*map(set, batches)))
        self.assertTrue(all(len(batch) <= 50 and set(MANDATORY) <= set(batch)
                            for batch in batches))

    def test_more_than_100000_full_refresh(self):
        batches = build_deals_batches(list(MANDATORY) + ["field_%d" % i for i in range(60)])
        reader = FakeReader(100001, batches)
        last = 0
        for row in reader.read(incremental=False, cursor="2026-12-13T00:00:00+00:00"):
            last += 1
            self.assertEqual(str(last), row["id"])
            self.assertIn("field_59", row)
        self.assertEqual(last, 100001)
        self.assertEqual(len(reader.queries), 51)
        self.assertTrue(all("Modified_Time >=" not in q and "Modified_Time <=" not in q
                            for q in reader.queries))
        self.assertIsNone(reader.high_watermark)

    def test_exact_page_boundary(self):
        reader = FakeReader(2000)
        self.assertEqual(sum(1 for _ in reader.read(incremental=False, cursor=None)), 2000)
        self.assertEqual(len(reader.queries), 2)

    def test_incremental_replays_same_second_and_defers_state(self):
        reader = FakeReader(2001)
        records = reader.read(incremental=True, cursor=TIME)
        self.assertEqual(next(records)["id"], "1")
        self.assertIsNone(reader.high_watermark)
        self.assertEqual(sum(1 for _ in records), 2000)
        self.assertEqual(reader.high_watermark, TIME)
        self.assertTrue(all("Modified_Time >= '2026-12-01T09:59:59+00:00'" in q
                            and "Modified_Time <=" in q for q in reader.queries))

    def test_partial_field_batch_never_emitted(self):
        batches = [list(MANDATORY) + ["one"], list(MANDATORY) + ["two"]]
        for failure in ("missing", "duplicate", "api_error", "version"):
            with self.subTest(failure=failure):
                reader = FakeReader(10, batches, failure=failure)
                with self.assertRaises(RuntimeError):
                    next(reader.read(incremental=True, cursor=TIME))
                self.assertIsNone(reader.high_watermark)

    def test_get_records_without_modified_time_uses_coql(self):
        reader = FakeReader(5)
        rows = list(reader.read(incremental=False, cursor=None))
        self.assertEqual(len(rows), 5)
        self.assertEqual(reader.version_calls, 2)
        self.assertTrue(all(row["Modified_Time"] == TIME for row in rows))
        self.assertTrue(all("Pipeline" in row for row in rows))

    def test_changed_group_retries_and_emits_new_coql_version(self):
        reader = FakeReader(5, failure="version_once")
        rows = list(reader.read(incremental=False, cursor=None))
        self.assertEqual(reader.version_calls, 4)
        self.assertEqual(reader.get_calls, 2)
        self.assertTrue(all(row["Modified_Time"] == "2026-12-01T10:00:01+00:00"
                            for row in rows))

    def test_invalid_coql_versions_never_emit_group(self):
        for failure in ("version_missing", "version_duplicate", "version_no_time"):
            with self.subTest(failure=failure):
                reader = FakeReader(5, failure=failure)
                with self.assertRaises((RuntimeError, ValueError)):
                    next(reader.read(incremental=False, cursor=None))
                self.assertIsNone(reader.high_watermark)

    def test_version_query_matches_live_api_and_preserves_large_ids(self):
        reader = DealsReader("https://example.invalid", Mock(), "Deals", [list(MANDATORY)])
        ids = ["984727000001691100", "984727000001695086"]
        reader._request = Mock(return_value={
            "data": [{"id": rid, "Modified_Time": "2026-12-07T15:10:43+02:00"} for rid in ids],
            "info": {"count": 2, "more_records": False},
        })
        self.assertEqual(reader._versions(ids), {
            rid: dt.datetime(2026, 12, 7, 13, 10, 43, tzinfo=dt.timezone.utc) for rid in ids
        })
        reader._request.assert_called_once_with(
            "POST", "/crm/v8/coql", json={
                "select_query": "select id, Modified_Time from Deals where id in "
                "(984727000001691100,984727000001695086) order by id asc limit 0, 100"
            })

    def test_failure_after_emission_does_not_commit_and_can_retry(self):
        reader = FakeReader(101, failure="api_error")
        records = reader.read(incremental=True, cursor=TIME)
        for i in range(100):
            self.assertEqual(next(records)["id"], str(i + 1))
        with self.assertRaises(RuntimeError):
            next(records)
        self.assertIsNone(reader.high_watermark)
        retry = FakeReader(101)
        self.assertEqual(len(list(retry.read(incremental=True, cursor=TIME))), 101)
        self.assertEqual(retry.high_watermark, TIME)

    def test_nonadvancing_keyset_fails(self):
        reader = FakeReader(2001, failure="stuck")
        with self.assertRaises(RuntimeError):
            list(reader.read(incremental=True, cursor=TIME))
        self.assertIsNone(reader.high_watermark)

    def test_scope_error_is_explicit(self):
        reader = DealsReader("https://example.invalid", Mock(), "Deals", [list(MANDATORY)])
        response = Mock(status_code=401)
        response.json.return_value = {"code": "OAUTH_SCOPE_MISMATCH"}
        reader.session.request = Mock(return_value=response)
        with self.assertRaisesRegex(RuntimeError, "ZohoCRM.coql.READ"):
            reader.probe()

    def test_stream_mode_dispatch_and_state(self):
        for mode in ("full_refresh", "incremental"):
            reader = FakeReader(1)
            stream = SimpleNamespace(
                module=SimpleNamespace(api_name="Deals", module_name="Deals"),
                cursor_field="Modified_Time", state={"Modified_Time": TIME},
                _start_datetime="1970-01-01T00:00:00+00:00",
                _make_deals_reader=lambda: reader,
            )
            result = list(IncrementalZohoCrmStream.read_records(
                stream, sync_mode=mode, stream_state={"Modified_Time": TIME}
            ))
            self.assertEqual(len(result), 1)
            self.assertEqual(stream.state["Modified_Time"], TIME)
            self.assertEqual("Modified_Time >=" in reader.queries[0], mode == "incremental")

    def test_snapshot_count_matches_real_zoho_count_id_response(self):
        reader = DealsReader("https://example.invalid", Mock(), "Deals", [list(MANDATORY)],
                             minimum_snapshot_rows=100000)
        reader._request = Mock(return_value={
            "data": [{"COUNT(id)": 106827}],
            "info": {"count": 1, "more_records": False},
        })
        self.assertEqual(reader._snapshot_count(), 106827)
        reader._request.assert_called_once_with(
            "POST", "/crm/v8/coql",
            json={"select_query": "select COUNT(id) from Deals where id is not null"},
        )

    def test_snapshot_count_rejects_wrong_response_key(self):
        reader = DealsReader("https://example.invalid", Mock(), "Deals", [list(MANDATORY)])
        reader._request = Mock(return_value={"data": [{"COUNT(Owner)": 106827}]})
        with self.assertRaisesRegex(RuntimeError, "below configured minimum"):
            reader._snapshot_count()

    def test_empty_full_refresh_fails(self):
        reader = FakeReader(0)
        with self.assertRaisesRegex(RuntimeError, "below configured minimum"):
            list(reader.read(incremental=False, cursor=None))

    def test_incomplete_full_refresh_fails_even_after_emission(self):
        reader = FakeReader(101)
        reader.expected_count = 150
        with self.assertRaisesRegex(RuntimeError, "Incomplete Deals snapshot"):
            list(reader.read(incremental=False, cursor=None))

    def test_minimum_snapshot_floor(self):
        reader = FakeReader(5)
        reader.minimum_snapshot_rows = 90000
        with self.assertRaisesRegex(RuntimeError, "below configured minimum"):
            next(reader.read(incremental=False, cursor=None))

    def test_empty_incremental_is_valid(self):
        reader = FakeReader(0)
        self.assertEqual(list(reader.read(incremental=True, cursor=TIME)), [])
        self.assertEqual(reader.high_watermark, TIME)

    def test_empty_probe_is_error(self):
        reader = DealsReader("https://example.invalid", Mock(), "Deals", [list(MANDATORY)])
        reader.session.request = Mock(return_value=Mock(status_code=204))
        with self.assertRaisesRegex(RuntimeError, "probe returned no rows"):
            reader.probe()

    def test_discovery_does_not_silently_drop_configured_deals(self):
        source = SourceZohoCrm()
        source._configured_deals_names = {"incremental_deals_zoho_crm_stream"}
        with patch("source_zoho_crm.source.ZohoStreamFactory") as factory:
            factory.return_value.produce.return_value = []
            with self.assertRaisesRegex(RuntimeError, "missing from discovery"):
                source.streams({})

    def test_availability_does_not_swallow_deals_error(self):
        stream = Mock(spec=IncrementalZohoCrmStream)
        stream.module = SimpleNamespace(api_name="Deals", module_name="Deals")
        self.assertEqual(DealsAvailabilityStrategy().check_availability(stream, Mock()), (True, None))
        stream._make_deals_reader.assert_not_called()

    def test_timezone_offsets_normalized(self):
        self.assertEqual(parse_time("2026-12-01T12:00:00+02:00"),
                         dt.datetime(2026, 12, 1, 10, tzinfo=dt.timezone.utc))


class ContactsFix14Tests(unittest.TestCase):
    def test_contacts_batches_use_only_contact_mandatory_fields(self):
        fields = ["field_%d" % i for i in range(60)]
        batches = build_deals_batches(fields, CONTACTS_MANDATORY)
        self.assertEqual(len(batches), 2)
        self.assertTrue(all(len(b) <= 50 and set(CONTACTS_MANDATORY).issubset(b) for b in batches))
        self.assertNotIn("Deal_Name", batches[0])
        reader = FakeReader(101, batches=batches, module="Contacts")
        rows = list(reader.read(incremental=True, cursor=TIME))
        self.assertEqual(len(rows), 101)
        self.assertEqual(reader.high_watermark, TIME)
        self.assertTrue(all(set(fields).issubset(row) for row in rows))
        self.assertTrue(all("from Contacts" in q for q in reader.queries))
        self.assertNotIn("Deal_Name", rows[0])

    def test_contacts_dispatch_preserves_state(self):
        reader = FakeReader(1, module="Contacts")
        stream = SimpleNamespace(module=SimpleNamespace(api_name="Contacts", module_name="Contacts"),
                                 cursor_field="Modified_Time", state={"Modified_Time": TIME},
                                 _start_datetime=TIME, _make_deals_reader=lambda: reader)
        self.assertTrue(uses_keyset_reader(stream.module))
        self.assertEqual(len(list(IncrementalZohoCrmStream.read_records(stream, sync_mode="incremental", stream_state=stream.state))), 1)
        self.assertEqual(stream.state["Modified_Time"], TIME)

    def test_only_configured_modules_are_selected_during_read(self):
        names = {normalize_stream_name("incremental_contacts_zoho_crm_stream"),
                 normalize_stream_name("incremental_deleted_deals_zoho_crm_stream")}
        contacts = SimpleNamespace(api_name="Contacts")
        deals = SimpleNamespace(api_name="Deals")
        code_words = SimpleNamespace(api_name="Code_Words")
        self.assertTrue(module_stream_selected(contacts, names))
        self.assertFalse(module_stream_selected(contacts, names, deleted=True))
        self.assertFalse(module_stream_selected(deals, names))
        self.assertTrue(module_stream_selected(deals, names, deleted=True))
        self.assertFalse(module_stream_selected(code_words, names))
        self.assertTrue(module_stream_selected(code_words, None))
        self.assertTrue(module_stream_selected(code_words, None, deleted=True))

class CatalogFix15Tests(unittest.TestCase):
    def test_catalog_modules_incremental_and_fields(self):
        for module in ("Products", "Products_form", "Products_Form"):
            with self.subTest(module=module):
                fields = ["field_%d" % i for i in range(39)]
                batches = build_deals_batches(fields, CONTACTS_MANDATORY)
                reader = FakeReader(201, batches=batches, module=module)
                meta = SimpleNamespace(api_name=module, module_name=module)
                self.assertTrue(uses_keyset_reader(meta))
                rows = list(reader.read(incremental=True, cursor=TIME))
                self.assertEqual(len(rows), 201)
                self.assertEqual(reader.high_watermark, TIME)
                self.assertTrue(all(set(fields).issubset(row) for row in rows))
                self.assertTrue(all("from " + module in q for q in reader.queries))
                self.assertTrue(all("Modified_Time >=" in q for q in reader.queries))
                self.assertNotIn("Deal_Name", rows[0])
                self.assertEqual(reader.get_calls, 3)

    def test_catalog_empty_delta_preserves_cursor(self):
        for module in ("Products", "Products_form"):
            reader = FakeReader(0, module=module)
            self.assertEqual(list(reader.read(incremental=True, cursor=TIME)), [])
            self.assertEqual(reader.high_watermark, TIME)

    def test_catalog_state_not_committed_after_partial_failure(self):
        for module in ("Products", "Products_form"):
            reader = FakeReader(101, module=module, failure="api_error")
            records = reader.read(incremental=True, cursor=TIME)
            for _ in range(100):
                next(records)
            with self.assertRaises(RuntimeError):
                next(records)
            self.assertIsNone(reader.high_watermark)

    def test_catalog_full_refresh_ignores_cursor_and_checks_count(self):
        for module in ("Products", "Products_form"):
            reader = FakeReader(3, module=module)
            self.assertEqual(len(list(reader.read(incremental=False, cursor=TIME))), 3)
            self.assertTrue(all("Modified_Time >=" not in q for q in reader.queries))
            self.assertIsNone(reader.high_watermark)
            reader.expected_count = 5
            with self.assertRaises(RuntimeError):
                list(reader.read(incremental=False, cursor=TIME))

    def test_unrelated_modules_keep_previous_reader(self):
        for module in ("Accounts", "Code_Words", "CustomModule12", "Products_form_extra"):
            self.assertFalse(uses_keyset_reader(SimpleNamespace(api_name=module, module_name=module)))
            with self.assertRaises(ValueError):
                DealsReader("https://example.invalid", Mock(), module, [list(CONTACTS_MANDATORY)])

    def test_optional_form_deleted_discovery(self):
        factory = SimpleNamespace(api=Mock(), _config={})
        factory.api.supports_deleted_records.return_value = False
        module = SimpleNamespace(api_name="Products_form")
        self.assertEqual(ZohoStreamFactory._produce_deleted_streams(factory, [module]), [])
        factory.api.supports_deleted_records.assert_called_once_with("Products_form")
        from requests import HTTPError, Response
        response = Response()
        response.status_code = 403
        factory.api.supports_deleted_records.side_effect = HTTPError(response=response)
        self.assertEqual(ZohoStreamFactory._produce_deleted_streams(factory, [module]), [])
        response.status_code = 500
        with self.assertRaises(HTTPError):
            ZohoStreamFactory._produce_deleted_streams(factory, [module])

if __name__ == "__main__":
    unittest.main()
