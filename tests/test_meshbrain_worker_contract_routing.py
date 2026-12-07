import unittest

from meshbrain_resilience import filter_workers_by_task_contract


def worker(node_id, max_characters, operations=None):
    return {
        "node_id": node_id,
        "capabilities": {
            "manifest": {
                "executors": {
                    "llm": {
                        "input": {"type": "text", "max_characters": max_characters},
                        "runtime": {"operations": operations or ["chat", "code", "document_qa"]},
                    }
                }
            }
        },
    }


class WorkerContractRoutingTests(unittest.TestCase):
    def setUp(self):
        self.oneplus = worker("android-ocr-01", 1800)
        self.windows = worker("windows-llm-01", 16000)

    def test_short_code_request_can_use_both_android_and_windows_llm_workers(self):
        task = {"type": "llm", "parameters": {"operation": "code"}}
        eligible, excluded = filter_workers_by_task_contract(
            [self.oneplus, self.windows], task, {"text": "Write add(a, b)."}
        )
        self.assertEqual([item["node_id"] for item in eligible], ["android-ocr-01", "windows-llm-01"])
        self.assertEqual(excluded, [])

    def test_large_document_consolidation_skips_small_context_android_worker(self):
        task = {"type": "llm", "parameters": {"operation": "document_qa"}}
        eligible, excluded = filter_workers_by_task_contract(
            [self.oneplus, self.windows], task, {"text": "x" * 6000}
        )
        self.assertEqual([item["node_id"] for item in eligible], ["windows-llm-01"])
        self.assertEqual(excluded, [("android-ocr-01", "input_too_large:6000>1800")])

    def test_worker_without_operation_support_is_skipped(self):
        restricted = worker("android-lite", 1800, operations=["chat", "code"])
        task = {"type": "llm", "parameters": {"operation": "document_qa"}}
        eligible, excluded = filter_workers_by_task_contract(
            [restricted, self.windows], task, {"text": "Short document."}
        )
        self.assertEqual([item["node_id"] for item in eligible], ["windows-llm-01"])
        self.assertEqual(excluded, [("android-lite", "operation_not_supported")])

    def test_legacy_worker_without_m3_contract_remains_eligible(self):
        legacy = {"node_id": "legacy-llm", "tasks": ["llm"]}
        task = {"type": "llm", "parameters": {"operation": "code"}}
        eligible, excluded = filter_workers_by_task_contract(
            [legacy, self.windows], task, {"text": "Write add(a, b)."}
        )
        self.assertEqual([item["node_id"] for item in eligible], ["legacy-llm", "windows-llm-01"])
        self.assertEqual(excluded, [])

    def test_non_llm_task_is_not_filtered(self):
        task = {"type": "ocr", "parameters": {}}
        eligible, excluded = filter_workers_by_task_contract(
            [self.oneplus, self.windows], task, {"image": "test.png"}
        )
        self.assertEqual(len(eligible), 2)
        self.assertEqual(excluded, [])


if __name__ == "__main__":
    unittest.main()
