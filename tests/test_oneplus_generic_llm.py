import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


class FakeFlaskApp:
    def __init__(self):
        self.config = {}

    def _decorator(self, *args, **kwargs):
        def decorate(function):
            return function
        return decorate

    get = _decorator
    post = _decorator
    errorhandler = _decorator

    def run(self, *args, **kwargs):
        raise AssertionError("Tests must not start Flask.")


class FakeResponse:
    def __init__(self, payload=None, status_code=200):
        self.payload = payload or {}
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError("unexpected fake HTTP status")

    def json(self):
        return self.payload


def load_oneplus_worker():
    config = {
        "worker": {"node_id": "android-ocr-01", "port": 5001},
        "cluster": {"api_token": "test-token"},
        "ocr": {
            "language": "eng",
            "page_segmentation_mode": 6,
            "max_image_size_mb": 8,
        },
        "llm": {},
    }
    request = types.SimpleNamespace(
        is_json=True,
        mimetype="application/json",
        headers={"X-MeshBrain-Token": "test-token"},
        files={},
        form={},
        get_json=lambda silent=True: None,
    )
    config_module = types.ModuleType("meshbrain_config")
    config_module.load_config = lambda: config
    membership_module = types.ModuleType("meshbrain_membership")
    membership_module.WorkerMembership = type("WorkerMembership", (), {})
    flask_module = types.ModuleType("flask")
    flask_module.Flask = lambda name: FakeFlaskApp()
    flask_module.request = request
    flask_module.jsonify = lambda value: value

    module_name = "_meshbrain_oneplus_generic_llm_test"
    source = PROJECT_ROOT / "oneplus13R" / "app.py"
    spec = importlib.util.spec_from_file_location(module_name, source)
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, {
        "meshbrain_config": config_module,
        "meshbrain_membership": membership_module,
        "flask": flask_module,
    }):
        with mock.patch.dict(os.environ, {
            "MESHBRAIN_LLM_SERVER_URL": "http://127.0.0.1:8080",
            "MESHBRAIN_LLM_MODEL": "qwen2.5-1.5b",
            "MESHBRAIN_LLM_BACKEND": "CPU",
        }, clear=False):
            spec.loader.exec_module(module)
    module._test_request = request
    return module


class OnePlusGenericLLMTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.worker = load_oneplus_worker()

    def setUp(self):
        with self.worker._LLM_HEALTH_LOCK:
            self.worker._LLM_HEALTH_CACHE.update({
                "checked_at": 0.0,
                "healthy": False,
                "sampled_at": None,
            })

    def test_llm_is_advertised_only_when_existing_llama_server_is_healthy(self):
        with mock.patch.object(self.worker.shutil, "which", return_value="/usr/bin/tesseract"), \
             mock.patch.object(self.worker.requests, "get", return_value=FakeResponse(status_code=200)):
            document = self.worker.build_capabilities(force_llm_refresh=True)

        self.assertIn("llm", document["tasks"])
        self.assertIn("summarize", document["tasks"])
        self.assertEqual(document["max_concurrent_tasks"], 1)
        self.assertEqual(
            document["manifest"]["executors"]["llm"]["runtime"]["operations"],
            ["chat", "code", "document_qa"],
        )
        self.assertEqual(document["engines"]["llm"]["max_output_tokens"], 256)

    def test_unhealthy_llama_server_withdraws_llm_and_summarize(self):
        with mock.patch.object(self.worker.shutil, "which", return_value="/usr/bin/tesseract"), \
             mock.patch.object(self.worker.requests, "get", return_value=FakeResponse(status_code=503)):
            document = self.worker.build_capabilities(force_llm_refresh=True)

        self.assertNotIn("llm", document["tasks"])
        self.assertNotIn("summarize", document["tasks"])
        self.assertIn("ocr", document["tasks"])

    def test_generic_code_request_uses_existing_llama_cpp_server_and_returns_llm_contract(self):
        task = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-oneplus-llm",
            "task_id": "code-task",
            "task_type": "llm",
            "input": {"text": "Generate a Python function that adds two numbers."},
            "parameters": {"operation": "code", "language": "python", "max_tokens": 512},
        }
        fake_model = FakeResponse({
            "choices": [{
                "message": {"content": "```python\ndef add(a, b):\n    return a + b\n```"},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 60, "completion_tokens": 20},
            "timings": {"predicted_ms": 800.0},
        })
        with mock.patch.object(self.worker, "is_llm_server_healthy", return_value=True), \
             mock.patch.object(self.worker.requests, "post", return_value=fake_model) as post:
            result = self.worker.execute_generic_llm_task(task)

        self.assertEqual(result["task_type"], "llm")
        self.assertEqual(result["output"]["operation"], "code")
        self.assertIn("def add", result["output"]["text"])
        self.assertEqual(result["metrics"]["requested_max_tokens"], 512)
        self.assertEqual(result["metrics"]["effective_max_tokens"], 256)
        self.assertEqual(post.call_args.kwargs["json"]["max_tokens"], 256)
        self.assertIn("llama.cpp", result["metrics"]["llm_runtime"])

    def test_generic_chat_supports_bounded_history(self):
        task = {
            "workflow_id": "workflow-oneplus-llm",
            "task_id": "chat-task",
            "task_type": "llm",
            "input": {"text": "What number did I mention?"},
            "parameters": {
                "operation": "chat",
                "history": [{"role": "user", "content": "The number is 42."}],
            },
        }
        fake_model = FakeResponse({
            "choices": [{"message": {"content": "42."}, "finish_reason": "stop"}],
            "usage": {},
            "timings": {},
        })
        with mock.patch.object(self.worker, "is_llm_server_healthy", return_value=True), \
             mock.patch.object(self.worker.requests, "post", return_value=fake_model) as post:
            result = self.worker.execute_generic_llm_task(task)

        prompt = post.call_args.kwargs["json"]["messages"][0]["content"]
        self.assertIn("USER: The number is 42.", prompt)
        self.assertEqual(result["output"]["text"], "42.")

    def test_generic_llm_rejects_input_exceeding_android_limit(self):
        task = {
            "workflow_id": "workflow-oneplus-llm",
            "task_id": "large-task",
            "task_type": "llm",
            "input": {"text": "x" * (self.worker.GENERIC_LLM_MAX_INPUT_CHARACTERS + 1)},
            "parameters": {"operation": "chat"},
        }
        result, status = self.worker.execute_generic_llm_task(task)
        self.assertEqual(status, 413)
        self.assertEqual(result["error"]["code"], "LLM_INPUT_TOO_LARGE_FOR_ANDROID")

    def test_generic_llm_rejects_unsupported_operation(self):
        task = {
            "workflow_id": "workflow-oneplus-llm",
            "task_id": "bad-operation",
            "task_type": "llm",
            "input": {"text": "Translate this."},
            "parameters": {"operation": "translate"},
        }
        result, status = self.worker.execute_generic_llm_task(task)
        self.assertEqual(status, 400)
        self.assertEqual(result["error"]["code"], "UNSUPPORTED_LLM_OPERATION")

    def test_json_execute_route_dispatches_llm_through_shared_single_slot(self):
        task = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-oneplus-llm",
            "task_id": "route-task",
            "task_type": "llm",
            "input": {"text": "Add two numbers."},
            "parameters": {"operation": "code"},
        }
        self.worker._test_request.is_json = True
        self.worker._test_request.headers = {"X-MeshBrain-Token": "test-token"}
        self.worker._test_request.get_json = lambda silent=True: task
        with mock.patch.object(self.worker.task_slots, "acquire", return_value=True) as acquire, \
             mock.patch.object(self.worker.task_slots, "release") as release, \
             mock.patch.object(self.worker.EXECUTOR_REGISTRY, "dispatch", return_value={"ok": True}) as dispatch:
            result = self.worker.execute()

        self.assertEqual(result, {"ok": True})
        acquire.assert_called_once_with(blocking=False)
        dispatch.assert_called_once_with("llm", task)
        release.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
