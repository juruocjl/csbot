"""Offline checks for DataBroker._main() query execution and result bounds.

No database, network, NoneBot driver or real QQ message is used. A fake async
session records the issued guard statements and proves that _main() no longer
opens a server-side cursor via session.stream().
"""
from __future__ import annotations

import asyncio
import datetime
import decimal
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ai_runtime.data import DataBroker, MAX_BYTES  # noqa: E402


class FakeResult:
    def __init__(self, rows=()):
        self._rows = [dict(row) for row in rows]
        self.mappings_called = False
        self.closed = False

    def mappings(self):
        self.mappings_called = True
        return iter(self._rows)

    def close(self):
        self.closed = True


class _FakeBegin:
    def __init__(self, session):
        self.session = session

    async def __aenter__(self):
        return self.session

    async def __aexit__(self, *exc):
        return False


class FakeSession:
    def __init__(self, rows):
        self.rows = rows
        self.statements = []
        self.query_result = None
        self.stream_calls = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def begin(self):
        return _FakeBegin(self)

    async def execute(self, statement, *args, **kwargs):
        sql = str(statement)
        self.statements.append(sql)
        if sql.lstrip().upper().startswith("SELECT"):
            self.query_result = FakeResult(self.rows)
            return self.query_result
        return FakeResult()

    def stream(self, *args, **kwargs):
        self.stream_calls += 1
        raise AssertionError("DataBroker._main must not use session.stream()")


class DataBrokerMainChecks(unittest.TestCase):
    def run_main(self, rows):
        session = FakeSession(rows)
        broker = DataBroker(lambda: session, "832126798")
        statement = "SELECT * FROM (SELECT 1) AS cs_result LIMIT 501"
        result = asyncio.run(broker._main(statement))
        return session, result

    def test_uses_execute_keeps_guards_and_closes_result(self):
        session, result = self.run_main([{"id": 1, "value": "ok"}])

        self.assertEqual(session.stream_calls, 0)
        self.assertEqual(
            session.statements,
            [
                "SET TRANSACTION READ ONLY",
                "SET LOCAL statement_timeout = '8000ms'",
                "SET LOCAL lock_timeout = '1000ms'",
                "SET LOCAL work_mem = '4MB'",
                "SET LOCAL search_path = pg_catalog",
                "SELECT * FROM (SELECT 1) AS cs_result LIMIT 501",
            ],
        )
        self.assertIsNotNone(session.query_result)
        self.assertTrue(session.query_result.mappings_called)
        self.assertTrue(session.query_result.closed)
        self.assertEqual(
            result,
            {
                "rows": [{"id": 1, "value": "ok"}],
                "truncated": False,
                "row_limit": 500,
                "byte_limit": MAX_BYTES,
            },
        )

    def test_row_limit_truncates_after_500_rows(self):
        rows = [{"id": index, "value": "x"} for index in range(501)]
        session, result = self.run_main(rows)

        self.assertEqual(session.stream_calls, 0)
        self.assertEqual(len(result["rows"]), 500)
        self.assertEqual([row["id"] for row in result["rows"]], list(range(500)))
        self.assertTrue(result["truncated"])
        self.assertEqual(result["row_limit"], 500)
        self.assertTrue(session.query_result.closed)

    def test_exactly_500_rows_is_not_truncated(self):
        rows = [{"id": index, "value": "x"} for index in range(500)]
        _, result = self.run_main(rows)

        self.assertEqual(len(result["rows"]), 500)
        self.assertFalse(result["truncated"])

    def test_byte_limit_truncates_oversized_row(self):
        rows = [
            {"id": 1, "value": "small"},
            {"id": 2, "value": "x" * MAX_BYTES},
        ]
        session, result = self.run_main(rows)

        self.assertEqual(result["rows"], [{"id": 1, "value": "small"}])
        self.assertTrue(result["truncated"])
        self.assertEqual(result["byte_limit"], MAX_BYTES)
        self.assertEqual(session.stream_calls, 0)
        self.assertTrue(session.query_result.closed)

    def test_json_value_conversion_unchanged(self):
        _, result = self.run_main(
            [
                {
                    "when": datetime.datetime(2026, 12, 16, 15, 30, 0),
                    "day": datetime.date(2026, 12, 16),
                    "amount": decimal.Decimal("12.50"),
                }
            ]
        )

        self.assertEqual(
            result["rows"],
            [
                {
                    "when": "2026-12-16T15:30:00",
                    "day": "2026-12-16",
                    "amount": 12.5,
                }
            ],
        )
        self.assertFalse(result["truncated"])


if __name__ == "__main__":
    unittest.main()
