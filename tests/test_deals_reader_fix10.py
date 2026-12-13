import datetime as dt
import re
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from source_zoho_crm.deals_reader import (
    DealsReader, MANDATORY, build_deals_batches, parse_time
)
from source_zoho_crm.streams import IncrementalZohoCrmStream

TIME = "2026-12-01T10:00:00+00:00"


class FakeReader(DealsReader):
    def __init__(self, count, batches=None, failure=None):
        super().__init__("https://example.invalid", None, "Deals",
                         batches or [list(MANDATORY)])
        self.count = count
        self.failure = failure
        self.queries = []
        self.get_calls = 0

    def _request(self, method, path, **kwargs):
        if method == "POST":
            query = kwargs["json"]["select_query"]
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
        if self.failure == "api_error" and self.get_calls == 2:
            raise RuntimeError("simulated API failure")
        data = []
        for rid in ids:
            row = {field: "value-" + field for field in fields}
            row.update(id=rid, Modified_Time=TIME)
            if self.failure == "version" and self.get_calls % 2 == 0:
                row["Modified_Time"] = "2026-12-01T10:00:01+00:00"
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

    def test_timezone_offsets_normalized(self):
        self.assertEqual(parse_time("2026-12-01T12:00:00+02:00"),
                         dt.datetime(2026, 12, 1, 10, tzinfo=dt.timezone.utc))


if __name__ == "__main__":
    unittest.main()
