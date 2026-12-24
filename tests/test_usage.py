"""``UsageClient`` reads usage through the real Rust binding.

A scripted HTTP server answers the Platform API usage routes. Paging must
pin the first page's window, and amounts must parse without precision loss.
"""

import json
import os
import threading
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest import mock
from urllib.parse import parse_qs, urlparse

from tensorlake import UsageClient
from tensorlake.usage import UsageError

_WINDOW_START = "2026-10-01T00:00:00.000Z"
_WINDOW_END = "2026-10-28T12:00:00.000Z"


def _resource(quantity: str, unit: str, amount: str) -> dict:
    return {
        "quantity": quantity,
        "unit": unit,
        "attributedAmountMinor": amount,
        "usageValueAmountMinor": None,
    }


def _sandbox(sandbox_id: str, amount: str) -> dict:
    return {
        "sandboxId": sandbox_id,
        "project": {"projectId": "proj-1", "projectName": "Default"},
        "attributedAmountMinor": amount,
        "usageValueAmountMinor": None,
        "resources": {
            "cpu": _resource("1.5", "vCPU-hour", amount),
            "memory": _resource("0", "GiB-hour", "0"),
            "sandboxStorage": _resource("0", "GiB-hour", "0"),
            "snapshotStorage": _resource("0", "GiB-hour", "0"),
            "networkEgress": _resource("0", "GiB", "0"),
        },
    }


def _export(rows: list[dict], end: bool = True, kind: str = "sandbox") -> bytes:
    records = [
        {
            "type": "window",
            "windowStart": _WINDOW_START,
            "windowEnd": _WINDOW_END,
            "attributedUsageCharge": {
                "currency": "usd",
                "amountMinor": "300",
                "basis": "current_price_estimate",
            },
            "includedUsage": None,
            "attributedUsageValue": None,
        },
        *({"type": kind, **row} for row in rows),
    ]
    if end:
        records.append({"type": "end", "count": len(rows)})
    return "".join(json.dumps(record) + "\n" for record in records).encode()


class _UsageHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):  # noqa: A002 - BaseHTTPRequestHandler API
        return None

    def do_GET(self):
        url = urlparse(self.path)
        query = parse_qs(url.query)
        self.server.requests.append((url.path, query))
        if url.path.endswith("/sandbox-usage/breakdown"):
            payload = {
                "granularity": "day",
                "windowStart": _WINDOW_START,
                "windowEnd": _WINDOW_END,
                "computeUnits": "12345678901234567890.5",
                "resources": None,
                "usagePricing": None,
                "usageCost": None,
                "usageCharge": None,
                "billedSpendCents": None,
                "runningSandboxes": 2,
                "series": [],
                "projects": [
                    {
                        "projectId": "proj-1",
                        "projectName": "Default",
                        "computeUnits": "1.25",
                    }
                ],
            }
        else:
            if url.path.endswith("/snapshots/export"):
                if self.server.snapshot_failures_remaining:
                    self.server.snapshot_failures_remaining -= 1
                    self.send_response(503)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                body = _export(
                    [
                        {
                            "snapshotId": "s1",
                            "project": {
                                "projectId": "proj-1",
                                "projectName": "Default",
                            },
                            **_resource("16.000000000001", "GiB-hour", "300"),
                        }
                    ],
                    end=not self.server.truncate_export,
                    kind="snapshot",
                )
            else:
                body = _export(
                    [_sandbox("sb-1", "200"), _sandbox("sb-2", "100")],
                    end=not self.server.truncate_export,
                )
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class TestUsageClient(unittest.TestCase):
    def setUp(self):
        self.server = HTTPServer(("127.0.0.1", 0), _UsageHandler)
        self.server.requests = []
        self.server.truncate_export = False
        self.server.snapshot_failures_remaining = 0
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.client = UsageClient(
            api_key="test-key",
            organization_id="org-1",
            api_url=f"http://127.0.0.1:{self.server.server_port}",
        )

    def tearDown(self):
        self.client.close()
        self.server.shutdown()
        self.server.server_close()

    def test_snapshot_storage_keeps_decimal_precision(self):
        usage = self.client.snapshots()
        self.assertEqual(len(usage.snapshots), 1)
        self.assertEqual(usage.snapshots[0].snapshot_id, "s1")
        self.assertEqual(usage.snapshots[0].quantity, Decimal("16.000000000001"))
        self.assertEqual(usage.snapshots[0].attributed_amount_minor, 300)

    def test_snapshot_export_retries_transient_status_in_same_window(self):
        self.server.snapshot_failures_remaining = 1
        self.assertEqual(
            self.client.snapshots(last="7d").snapshots[0].snapshot_id, "s1"
        )
        self.assertEqual(len(self.server.requests), 2)
        self.assertEqual(self.server.requests[0], self.server.requests[1])

    def test_summary_for_current_period_sends_no_dates(self):
        summary = self.client.summary()

        path, query = self.server.requests[0]
        self.assertEqual(
            path, "/platform/v1/organizations/org-1/sandbox-usage/breakdown"
        )
        self.assertEqual(query, {"granularity": ["day"]})
        self.assertEqual(summary.compute_units, Decimal("12345678901234567890.5"))
        self.assertIsNone(summary.usage_charge)
        self.assertEqual(summary.projects[0].compute_units, Decimal("1.25"))

    def test_summary_lookback_sends_an_exact_range(self):
        self.client.summary(last="7d")

        _, query = self.server.requests[0]
        self.assertIn("fromDate", query)
        self.assertIn("toDate", query)

    def test_sandboxes_read_the_export_once(self):
        export = self.client.sandboxes()

        self.assertEqual([s.sandbox_id for s in export.sandboxes], ["sb-1", "sb-2"])
        self.assertEqual(export.sandboxes[0].attributed_amount_minor, 200)
        self.assertEqual(export.sandboxes[0].resources.cpu.quantity, Decimal("1.5"))
        self.assertEqual(export.window_start, _WINDOW_START)
        self.assertEqual(export.attributed_usage_charge.amount_minor, 300)
        self.assertEqual(export.attributed_usage_charge.basis, "current_price_estimate")
        self.assertEqual(len(self.server.requests), 1)
        path, query = self.server.requests[0]
        self.assertEqual(
            path, "/platform/v1/organizations/org-1/sandbox-usage/sandboxes/export"
        )
        self.assertEqual(query, {})

    def test_sandboxes_range_sends_its_dates(self):
        self.client.sandboxes(
            from_date=datetime(2026, 10, 25, tzinfo=timezone.utc),
            to_date=datetime(2026, 10, 26, 2, tzinfo=timezone(timedelta(hours=2))),
        )

        _, query = self.server.requests[0]
        self.assertEqual(
            query,
            {
                "fromDate": ["2026-10-25T00:00:00.000Z"],
                "toDate": ["2026-10-26T00:00:00.000Z"],
            },
        )

    def test_range_without_end_runs_through_now(self):
        self.client.summary(from_date=datetime(2026, 10, 25, tzinfo=timezone.utc))

        _, query = self.server.requests[0]
        self.assertEqual(
            query,
            {"granularity": ["day"], "fromDate": ["2026-10-25T00:00:00.000Z"]},
        )

    def test_naive_datetimes_are_local_time(self):
        naive = datetime(2026, 10, 25, 12)
        expected = naive.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")

        self.client.sandboxes(from_date=naive)

        _, query = self.server.requests[0]
        self.assertEqual(query, {"fromDate": [expected]})

    def test_rejects_invalid_ranges(self):
        day = datetime(2026, 10, 25, tzinfo=timezone.utc)
        with self.assertRaises(UsageError):
            self.client.sandboxes(last="7d", from_date=day)
        with self.assertRaises(UsageError):
            self.client.sandboxes(to_date=day)
        with self.assertRaises(UsageError):
            self.client.sandboxes(from_date="2026-10-25")
        self.assertEqual(self.server.requests, [])

    def test_truncated_export_raises(self):
        self.server.truncate_export = True
        with self.assertRaisesRegex(Exception, "missing end record"):
            self.client.sandboxes(last="30d")

    def test_rejects_unsupported_lookback(self):
        with self.assertRaises(UsageError):
            self.client.sandboxes(last="2d")
        self.assertEqual(self.server.requests, [])

    def test_requires_organization(self):
        env = {k: v for k, v in os.environ.items() if k != "TENSORLAKE_ORGANIZATION_ID"}
        with mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaises(UsageError):
                UsageClient(api_key="test-key")


if __name__ == "__main__":
    unittest.main()
