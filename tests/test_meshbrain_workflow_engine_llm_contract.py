import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _load_engine():
    config_module = types.ModuleType("meshbrain_config")
    config_module.load_config = lambda: {
        "cluster": {"api_token": "test-token", "coordinator_url": "auto"},
        "workflow": {"image_path": "unused.png"},
        "resilience": {},
    }
    discovery_module = types.ModuleType("meshbrain_discovery")
    discovery_module.resolve_coordinator_url = lambda *args, **kwargs: "http://127.0.0.1:8000"
    name = "_meshbrain_workflow_engine_llm_test"
    spec = importlib.util.spec_from_file_location(name, PROJECT_ROOT / "meshbrain_workflow_engine.py")
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, {"meshbrain_config": config_module, "meshbrain_discovery": discovery_module}):
        spec.loader.exec_module(module)
    return module


class _Response:
    ok = True
    status_code = 200
    content = b'{"output":{"text":"hello"}}'
    request = None

    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload


class WorkflowEngineGenericLLMContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = _load_engine()

    def _payload(self, text="hello", operation="chat", metrics=None):
        return {
            "protocol_version": "1.0",
            "workflow_id": "workflow-test",
            "task_id": "attempt-test",
            "node_id": "windows-llm-01",
            "task_type": "llm",
            "status": "completed",
            "output": {"text": text, "operation": operation},
            "metrics": {"execution_time_ms": 120.0} if metrics is None else metrics,
        }

    def test_worker_response_validator_accepts_generic_llm_text(self):
        result = self.engine.validate_worker_response(
            _Response(self._payload()), "workflow-test", "attempt-test", "llm", "windows-llm-01"
        )
        self.assertEqual(result["output"]["text"], "hello")

    def test_worker_response_validator_rejects_empty_generic_llm_text(self):
        with self.assertRaisesRegex(RuntimeError, "output text must be a non-empty string"):
            self.engine.validate_worker_response(
                _Response(self._payload("  ")), "workflow-test", "attempt-test", "llm", "windows-llm-01"
            )

    def test_worker_response_validator_checks_expected_llm_operation(self):
        with self.assertRaisesRegex(RuntimeError, "operation mismatch"):
            self.engine.validate_worker_response(
                _Response(self._payload(operation="chat")),
                "workflow-test", "attempt-test", "llm", "windows-llm-01", "code",
            )

    def test_worker_response_validator_rejects_unknown_llm_operation(self):
        with self.assertRaisesRegex(RuntimeError, "supported generic LLM operation"):
            self.engine.validate_worker_response(
                _Response(self._payload(operation="execute_code")),
                "workflow-test", "attempt-test", "llm", "windows-llm-01",
            )

    def test_worker_response_validator_accepts_consistent_truncation_metadata(self):
        metrics = {
            "execution_time_ms": 120.0,
            "finish_reason": "length",
            "output_truncated": True,
            "generated_tokens": 512,
        }
        result = self.engine.validate_worker_response(
            _Response(self._payload(metrics=metrics)),
            "workflow-test", "attempt-test", "llm", "windows-llm-01", "chat",
        )
        self.assertTrue(result["metrics"]["output_truncated"])

    def test_worker_response_validator_rejects_malformed_llm_metrics(self):
        malformed_metrics = (
            {"output_truncated": "true", "finish_reason": "length"},
            {"output_truncated": True, "finish_reason": "stop"},
            {"output_truncated": False, "finish_reason": "length"},
            {"generated_tokens": -1},
            {"generated_tokens": True},
            {"finish_reason": 123},
        )
        for metrics in malformed_metrics:
            with self.subTest(metrics=metrics):
                with self.assertRaises(RuntimeError):
                    self.engine.validate_worker_response(
                        _Response(self._payload(metrics=metrics)),
                        "workflow-test", "attempt-test", "llm", "windows-llm-01",
                    )

    def test_execute_remote_task_uses_json_adapter_for_generic_llm(self):
        task = {"id": "generate_answer", "type": "llm", "parameters": {"operation": "chat"}}
        worker = {"node_id": "windows-llm-01", "base_url": "http://127.0.0.1:5002"}
        def fake_post(url, headers, json, timeout):
            payload = self._payload()
            payload["workflow_id"] = json["workflow_id"]
            payload["task_id"] = json["task_id"]
            return _Response(payload)
        with mock.patch.object(self.engine.requests, "post", side_effect=fake_post) as post:
            result, _, status, _ = self.engine.execute_remote_task(
                worker, "workflow-test", task, {"text": "Say hello"}
            )
        self.assertEqual(status, 200)
        self.assertEqual(result["output"]["text"], "hello")
        kwargs = post.call_args.kwargs
        self.assertEqual(kwargs["json"]["task_type"], "llm")
        self.assertEqual(kwargs["json"]["input"], {"text": "Say hello"})
        self.assertEqual(kwargs["headers"]["X-MeshBrain-Token"], "test-token")


if __name__ == "__main__":
    unittest.main()
