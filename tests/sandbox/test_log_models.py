"""Persisted sandbox logs should survive the SDK's default JSON serialization."""

import unittest

from tensorlake.sandbox import SandboxLogsResponse, SandboxProcessLogFiltersResponse


class TestSandboxLogModels(unittest.TestCase):
    def test_empty_log_page_keeps_next_token(self):
        page = SandboxLogsResponse.model_validate({"logs": [], "nextToken": "cursor"})
        restored = SandboxLogsResponse.model_validate_json(page.model_dump_json())
        self.assertEqual(restored.next_token, "cursor")

    def test_log_page_preserves_record_attributes(self):
        payload = {
            "logs": [
                {
                    "timestamp": 1700000000,
                    "uuid": "00000000-0000-0000-0000-000000000001",
                    "namespace": "default",
                    "sandboxId": "sbx-1",
                    "resourceAttributes": [["stream", "stdout"]],
                    "body": "hello",
                    "logAttributes": "{}",
                    "functionRuns": ["run-1"],
                }
            ],
            "nextToken": "cursor",
        }
        page = SandboxLogsResponse.model_validate(payload)
        restored = SandboxLogsResponse.model_validate_json(page.model_dump_json())
        self.assertEqual(restored, page)
        self.assertEqual(
            page.model_dump(mode="json", by_alias=True, exclude_unset=True), payload
        )

    def test_process_filters_preserve_process_metadata(self):
        filters = SandboxProcessLogFiltersResponse.model_validate(
            {
                "processes": [
                    {
                        "processId": "proc-1",
                        "processPid": "42",
                        "processCommand": "echo hello",
                        "processManagedId": "managed-1",
                        "processManagedName": "worker",
                        "firstSeen": 1700000000,
                        "lastSeen": 1700000001,
                        "logCount": 2,
                    }
                ]
            }
        )
        restored = SandboxProcessLogFiltersResponse.model_validate_json(
            filters.model_dump_json()
        )
        self.assertEqual(restored, filters)


if __name__ == "__main__":
    unittest.main()
