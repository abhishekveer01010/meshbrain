import importlib.util
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

import requests
import psutil


class _FakeFlaskApp:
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
        raise AssertionError("The test must not start the Flask development server.")


class _FakeResponse:
    def __init__(self, payload=None, error=None):
        self.payload = payload
        self.error = error

    def raise_for_status(self):
        if self.error is not None:
            raise self.error

    def json(self):
        return self.payload


def _load_worker_module():
    source_path = Path(__file__).resolve().parents[1] / "windows_worker.py"
    if not source_path.is_file():
        raise RuntimeError(f"Windows worker source not found: {source_path}")

    temp_dir = tempfile.TemporaryDirectory(prefix="meshbrain-worker-test-")
    tesseract_path = Path(temp_dir.name) / "tesseract.exe"
    tesseract_path.write_bytes(b"test executable placeholder")

    config = {
        "worker": {"node_id": "windows-m3-test", "port": 5002},
        "cluster": {"api_token": "test-token"},
        "llm": {
            "base_url": "http://127.0.0.1:11434",
            "model": "qwen2.5:1.5b-instruct",
        },
        "ocr": {
            "executable": "tesseract",
            "language": "eng",
            "page_segmentation_mode": 6,
            "max_image_size_mb": 8,
            "timeout_seconds": 60,
        },
    }

    config_module = types.ModuleType("meshbrain_config")
    config_module.load_config = lambda: config

    membership_module = types.ModuleType("meshbrain_membership")
    membership_module.WorkerMembership = type("WorkerMembership", (), {})

    flask_module = types.ModuleType("flask")
    flask_module.Flask = lambda name: _FakeFlaskApp()
    flask_module.request = types.SimpleNamespace(
        is_json=False,
        mimetype=None,
        headers={},
        files={},
        form={},
    )
    flask_module.jsonify = lambda value: value

    module_name = "_meshbrain_windows_worker_m3_test"
    spec = importlib.util.spec_from_file_location(module_name, source_path)
    module = importlib.util.module_from_spec(spec)

    injected_modules = {
        "meshbrain_config": config_module,
        "meshbrain_membership": membership_module,
        "flask": flask_module,
        "psutil": psutil,
    }
    with mock.patch.dict(sys.modules, injected_modules):
        with mock.patch("shutil.which", return_value=str(tesseract_path)):
            spec.loader.exec_module(module)

    module._test_temp_dir = temp_dir
    return module


class WindowsWorkerM3CapabilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.worker = _load_worker_module()

    @classmethod
    def tearDownClass(cls):
        cls.worker._test_temp_dir.cleanup()

    def setUp(self):
        with self.worker._OLLAMA_RUNTIME_LOCK:
            self.worker._OLLAMA_RUNTIME_CACHE["sampled_at_monotonic"] = 0.0
            self.worker._OLLAMA_RUNTIME_CACHE["state"] = None
        with self.worker._VISION_RUNTIME_LOCK:
            self.worker._VISION_RUNTIME_CACHE["sampled_at_monotonic"] = 0.0
            self.worker._VISION_RUNTIME_CACHE["state"] = None
        with self.worker._RESOURCE_METRICS_LOCK:
            self.worker._RESOURCE_METRICS_CACHE.clear()
        self.vision_probe = mock.patch.object(
            self.worker,
            "_probe_vision_runtime",
            return_value={
                "available": False,
                "loaded": False,
                "reason": "onnxruntime_not_installed",
                "sampled_at": 1_800_000_000.0,
            },
        )
        self.vision_probe.start()
        self.addCleanup(self.vision_probe.stop)

    def _mock_ollama(self, installed=True, loaded=None, tags_error=None, ps_error=None):
        model = self.worker.MODEL_NAME
        models = [{"name": model, "model": model}] if installed else []
        calls = []

        def fake_get(url, timeout):
            calls.append((url, timeout))
            if url.endswith("/api/tags"):
                if tags_error is not None:
                    raise tags_error
                return _FakeResponse({"models": models})
            if url.endswith("/api/ps"):
                if ps_error is not None:
                    raise ps_error
                loaded_models = (
                    [{"name": model, "model": model}] if loaded else []
                )
                return _FakeResponse({"models": loaded_models})
            raise AssertionError(f"Unexpected Ollama endpoint: {url}")

        return mock.patch.object(self.worker.requests, "get", side_effect=fake_get), calls

    def test_capability_document_uses_m3_contract_and_preserves_legacy_fields(self):
        patcher, calls = self._mock_ollama(installed=True, ps_error=requests.ConnectionError())
        with patcher:
            document = self.worker.build_capabilities()

        from meshbrain_capabilities import validate_capability_document

        validated = validate_capability_document(
            document,
            expected_node_id="windows-m3-test",
            require_m3=True,
        )

        self.assertEqual(validated["protocol_version"], "1.0")
        self.assertEqual(validated["node_id"], "windows-m3-test")
        self.assertIn("ocr", validated["engines"])
        self.assertIn("summarize", validated["engines"])
        self.assertIn("llm", validated["engines"])
        self.assertIn("vision", validated["engines"])
        self.assertEqual(set(validated["tasks"]), {"ocr", "summarize", "llm"})
        self.assertEqual(
            set(validated["manifest"]["executors"]),
            {"ocr", "summarize", "llm", "vision"},
        )
        self.assertFalse(validated["runtime_profile"]["executors"]["vision"]["available"])
        model_state = validated["runtime_profile"]["models"]["summary_model"]
        self.assertTrue(model_state["available"])
        self.assertIsNone(model_state["loaded"])
        self.assertIsNone(model_state["warm"])
        self.assertEqual(len(calls), 2)
        self.assertIs(
            self.worker.EXECUTORS["summarize"],
            self.worker.execute_summarization,
        )

    def test_missing_ollama_model_withdraws_dynamic_task_but_keeps_static_manifest(self):
        patcher, _ = self._mock_ollama(installed=False)
        with patcher:
            document = self.worker.build_capabilities()

        self.assertEqual(document["tasks"], ["ocr"])
        self.assertIn("summarize", document["manifest"]["executors"])
        self.assertIn("llm", document["manifest"]["executors"])
        self.assertIn("vision", document["manifest"]["executors"])
        model_state = document["runtime_profile"]["models"]["summary_model"]
        self.assertFalse(model_state["available"])
        self.assertEqual(model_state["reason"], "configured_model_not_installed")

    def test_loaded_model_is_reported_without_claiming_warm_state(self):
        patcher, _ = self._mock_ollama(installed=True, loaded=True)
        with patcher:
            document = self.worker.build_capabilities()

        model_state = document["runtime_profile"]["models"]["summary_model"]
        self.assertTrue(model_state["available"])
        self.assertTrue(model_state["loaded"])
        self.assertIsNone(model_state["warm"])

    def test_model_not_loaded_is_distinguished_from_model_not_available(self):
        patcher, _ = self._mock_ollama(installed=True, loaded=False)
        with patcher:
            document = self.worker.build_capabilities()

        model_state = document["runtime_profile"]["models"]["summary_model"]
        self.assertTrue(model_state["available"])
        self.assertFalse(model_state["loaded"])
        self.assertIsNone(model_state["warm"])
        self.assertIn("summarize", document["tasks"])
        self.assertIn("llm", document["tasks"])

    def test_unreachable_ollama_withdraws_summarization(self):
        patcher, _ = self._mock_ollama(
            tags_error=requests.ConnectionError("offline")
        )
        with patcher:
            document = self.worker.build_capabilities()

        self.assertEqual(document["tasks"], ["ocr"])
        model_state = document["runtime_profile"]["models"]["summary_model"]
        self.assertFalse(model_state["available"])
        self.assertEqual(model_state["reason"], "ollama_unreachable")
        self.assertIsNone(model_state["loaded"])

    def test_ollama_probe_is_cached_between_heartbeats(self):
        patcher, calls = self._mock_ollama(installed=True, loaded=True)
        with patcher:
            first = self.worker.build_capabilities()
            second = self.worker.build_capabilities()

        self.assertEqual(len(calls), 2)
        self.assertEqual(
            first["runtime_profile"]["models"]["summary_model"]["sampled_at"],
            second["runtime_profile"]["models"]["summary_model"]["sampled_at"],
        )

    def test_invalid_resource_measurements_remain_null_not_zero(self):
        sampled_at = 1_800_000_000.0
        with self.worker._RESOURCE_METRICS_LOCK:
            self.worker._RESOURCE_METRICS_CACHE.update({
                "cpu_utilization_percent": None,
                "cpu_measurement_valid": False,
                "cpu_measurement_source": "psutil_interval",
                "cpu_sampled_at": sampled_at,
            })

        measurements = self.worker._build_runtime_resource_measurements()
        cpu = measurements["cpu_utilization_percent"]
        self.assertIsNone(cpu["value"])
        self.assertFalse(cpu["valid"])
        self.assertEqual(cpu["sampled_at"], sampled_at)

    def _summary_task(self, parameters=None):
        self.worker.request.is_json = True
        return {
            "protocol_version": "1.0",
            "workflow_id": "workflow-adapter-test",
            "task_id": "summary-adapter-test",
            "task_type": "summarize",
            "input": {"text": "A short source passage."},
            "parameters": {} if parameters is None else parameters,
        }

    def _ollama_summary_response(self, done_reason="stop"):
        return _FakeResponse({
            "response": "- A short summary.",
            "done_reason": done_reason,
            "total_duration": 1_000_000,
            "load_duration": 100_000,
            "prompt_eval_duration": 200_000,
            "eval_duration": 300_000,
            "prompt_eval_count": 12,
            "eval_count": 8,
        })

    def test_summarization_defaults_preserve_existing_ollama_request(self):
        task = self._summary_task()
        with mock.patch.object(
            self.worker.requests,
            "post",
            return_value=self._ollama_summary_response("stop"),
        ) as post:
            result = self.worker.execute_summarization(task)

        payload = post.call_args.kwargs["json"]
        self.assertEqual(payload["options"], {"temperature": 0.2})
        self.assertNotIn("keep_alive", payload)
        self.assertEqual(payload["stream"], False)
        self.assertEqual(result["metrics"]["finish_reason"], "stop")

    def test_summarization_forwards_explicit_adapter_v11_controls(self):
        task = self._summary_task({
            "max_bullets": 4,
            "max_tokens": 128,
            "temperature": 0.35,
            "seed": 42,
            "keep_alive": "0",
        })
        with mock.patch.object(
            self.worker.requests,
            "post",
            return_value=self._ollama_summary_response("length"),
        ) as post:
            result = self.worker.execute_summarization(task)

        payload = post.call_args.kwargs["json"]
        self.assertEqual(payload["options"], {
            "temperature": 0.35,
            "num_predict": 128,
            "seed": 42,
        })
        self.assertEqual(payload["keep_alive"], "0")
        self.assertEqual(result["metrics"]["finish_reason"], "length")

    def test_summarization_rejects_invalid_adapter_v11_controls(self):
        invalid_parameters = [
            {"temperature": True},
            {"temperature": 2.1},
            {"temperature": float("nan")},
            {"temperature": float("inf")},
            {"max_tokens": True},
            {"max_tokens": 257},
            {"seed": True},
            {"seed": "42"},
            {"keep_alive": True},
            {"keep_alive": "  "},
            {"context_mode": "unknown"},
        ]
        for parameters in invalid_parameters:
            with self.subTest(parameters=parameters):
                task = self._summary_task(parameters)
                with mock.patch.object(self.worker.requests, "post") as post:
                    result = self.worker.execute_summarization(task)
                self.assertEqual(result[0]["error"]["code"], "INVALID_PARAMETERS")
                self.assertEqual(result[1], 400)
                post.assert_not_called()

    def test_multimodal_context_mode_uses_uncertainty_aware_prompt(self):
        task = self._summary_task({"context_mode": "multimodal"})
        with mock.patch.object(
            self.worker.requests,
            "post",
            return_value=self._ollama_summary_response(),
        ) as post:
            result = self.worker.execute_summarization(task)

        prompt = post.call_args.kwargs["json"]["prompt"]
        self.assertIn("SUPPLIED EVIDENCE:", prompt)
        self.assertIn("OCR-extracted text", prompt)
        self.assertIn("uncertain predictions, not confirmed objects", prompt)
        self.assertNotIn("Use only information contained in the extracted text.", prompt)
        self.assertIn("summary", result["output"])

    def test_execute_route_dispatches_through_registry(self):
        task = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-test",
            "task_id": "task-test",
            "task_type": "ocr",
            "input": {},
            "parameters": {},
        }
        self.worker.request.is_json = True
        self.worker.request.headers = {"X-MeshBrain-Token": "test-token"}
        self.worker.request.get_json = lambda silent=True: task

        with mock.patch.object(
            self.worker.EXECUTOR_REGISTRY,
            "dispatch",
            return_value={"dispatch": "ok"},
        ) as dispatch:
            response = self.worker.execute()

        self.assertEqual(response, {"dispatch": "ok"})
        dispatch.assert_called_once_with("ocr", task)

    def test_vision_capability_is_advertised_only_when_runtime_is_ready(self):
        ready_state = {
            "available": True,
            "loaded": True,
            "reason": None,
            "sampled_at": 1_800_000_001.0,
        }
        with mock.patch.object(self.worker, "_probe_vision_runtime", return_value=ready_state):
            with self._mock_ollama(installed=True, loaded=True)[0]:
                document = self.worker.build_capabilities()

        self.assertIn("vision", document["tasks"])
        self.assertTrue(document["runtime_profile"]["executors"]["vision"]["available"])
        self.assertTrue(document["runtime_profile"]["models"][self.worker.VISION_MODEL_ID]["loaded"])

    def test_execute_vision_returns_ranked_classifications(self):
        class _Upload:
            filename = "test.png"

            def read(self, size):
                self.asserted_limit = size
                return b"image-bytes"

        upload = _Upload()
        self.worker.request.mimetype = "multipart/form-data"
        self.worker.request.files = {"image": upload}
        task = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-vision-test",
            "task_id": "task-vision-test",
            "task_type": "vision",
            "input": {"attachment": "image", "filename": "test.png"},
            "parameters": {"top_k": 2},
        }
        expected_output = {
            "model_id": "mobilenetv2-12",
            "predictions": [{"rank": 1, "label": "cat", "confidence": 0.9}],
        }
        expected_metrics = {
            "preprocessing_time_ms": 1.0,
            "inference_time_ms": 2.0,
            "execution_time_ms": 3.0,
            "model_load_duration_ms": 4.0,
        }

        with mock.patch.object(
            self.worker.VISION_CLASSIFIER,
            "predict",
            return_value=(expected_output, expected_metrics),
        ) as predict:
            response = self.worker.execute_vision(task)

        self.assertEqual(response["task_type"], "vision")
        self.assertEqual(response["status"], "completed")
        self.assertEqual(response["output"], expected_output)
        self.assertEqual(response["metrics"]["input_size_bytes"], len(b"image-bytes"))
        self.assertEqual(upload.asserted_limit, self.worker.MAX_IMAGE_SIZE + 1)
        predict.assert_called_once_with(b"image-bytes", top_k=2)

    def test_execute_vision_rejects_invalid_top_k_before_inference(self):
        class _Upload:
            filename = "test.png"

            def read(self, size):
                return b"image-bytes"

        self.worker.request.mimetype = "multipart/form-data"
        self.worker.request.files = {"image": _Upload()}
        task = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-vision-test",
            "task_id": "task-vision-test",
            "task_type": "vision",
            "input": {},
            "parameters": {"top_k": 11},
        }

        with mock.patch.object(self.worker.VISION_CLASSIFIER, "predict") as predict:
            response, status = self.worker.execute_vision(task)

        self.assertEqual(status, 400)
        self.assertEqual(response["error"]["code"], "INVALID_TOP_K")
        predict.assert_not_called()

    def test_executor_registry_is_the_dispatch_source_and_legacy_mapping_is_preserved(self):
        self.assertEqual(
            self.worker.EXECUTOR_REGISTRY.task_types(),
            ["ocr", "summarize", "llm", "vision"],
        )
        self.assertTrue(self.worker.EXECUTOR_REGISTRY.supports("ocr"))
        self.assertTrue(self.worker.EXECUTOR_REGISTRY.supports("summarize"))
        self.assertTrue(self.worker.EXECUTOR_REGISTRY.supports("llm"))
        self.assertTrue(self.worker.EXECUTOR_REGISTRY.supports("vision"))
        self.assertEqual(set(self.worker.EXECUTORS), {"ocr", "summarize", "llm", "vision"})

    def _llm_task(self, parameters=None, text="Write a Python function that adds two numbers."):
        self.worker.request.is_json = True
        return {
            "protocol_version": "1.0",
            "workflow_id": "workflow-llm-adapter-test",
            "task_id": "llm-adapter-test",
            "task_type": "llm",
            "input": {"text": text},
            "parameters": {"operation": "code", "language": "python", "max_tokens": 96} if parameters is None else parameters,
        }

    def test_generic_llm_executor_returns_typed_text_and_generation_metrics(self):
        task = self._llm_task()
        fake_response = _FakeResponse({
            "response": "```python\ndef add(a, b):\n    return a + b\n```",
            "done_reason": "stop",
            "prompt_eval_count": 35,
            "eval_count": 22,
            "prompt_eval_duration": 1000000,
            "eval_duration": 2000000,
        })
        with mock.patch.object(self.worker.requests, "post", return_value=fake_response) as post:
            result = self.worker.execute_llm(task)
        payload = post.call_args.kwargs["json"]
        self.assertEqual(payload["model"], self.worker.MODEL_NAME)
        self.assertEqual(payload["options"]["num_predict"], 96)
        self.assertIn("Python", payload["prompt"])
        self.assertEqual(result["task_type"], "llm")
        self.assertEqual(result["output"]["operation"], "code")
        self.assertIn("def add", result["output"]["text"])
        self.assertEqual(result["metrics"]["finish_reason"], "stop")
        self.assertFalse(result["metrics"]["output_truncated"])

    def test_generic_llm_executor_marks_length_finish_as_truncated(self):
        task = self._llm_task({"operation": "code", "language": "python", "max_tokens": 512})
        fake_response = _FakeResponse({
            "response": "```python\ndef unfinished():\n    return 1",
            "done_reason": "length",
            "prompt_eval_count": 140,
            "eval_count": 512,
            "prompt_eval_duration": 1_000_000,
            "eval_duration": 2_000_000,
        })
        with mock.patch.object(self.worker.requests, "post", return_value=fake_response):
            result = self.worker.execute_llm(task)
        self.assertEqual(result["metrics"]["finish_reason"], "length")
        self.assertTrue(result["metrics"]["output_truncated"])
        self.assertEqual(result["metrics"]["generated_tokens"], 512)

    def test_generic_llm_executor_rejects_non_object_model_response(self):
        task = self._llm_task()
        with mock.patch.object(self.worker.requests, "post", return_value=_FakeResponse(["not", "an", "object"])):
            payload, status = self.worker.execute_llm(task)
        self.assertEqual(status, 502)
        self.assertEqual(payload["error"]["code"], "INVALID_MODEL_RESPONSE")

    def test_generic_llm_executor_distinguishes_malformed_from_empty_text(self):
        task = self._llm_task()
        with mock.patch.object(self.worker.requests, "post", return_value=_FakeResponse({"response": 123})):
            payload, status = self.worker.execute_llm(task)
        self.assertEqual(status, 502)
        self.assertEqual(payload["error"]["code"], "INVALID_MODEL_RESPONSE")

        with mock.patch.object(self.worker.requests, "post", return_value=_FakeResponse({"response": "  "})):
            payload, status = self.worker.execute_llm(task)
        self.assertEqual(status, 502)
        self.assertEqual(payload["error"]["code"], "EMPTY_MODEL_RESPONSE")

    def test_generic_llm_executor_rejects_malformed_generation_metadata(self):
        task = self._llm_task()
        malformed_results = (
            {"response": "answer", "done_reason": 7},
            {"response": "answer", "eval_count": "512"},
            {"response": "answer", "prompt_eval_duration": float("nan")},
            {"response": "answer", "eval_duration": -1},
        )
        for result in malformed_results:
            with self.subTest(result=result):
                with mock.patch.object(self.worker.requests, "post", return_value=_FakeResponse(result)):
                    payload, status = self.worker.execute_llm(task)
                self.assertEqual(status, 502)
                self.assertEqual(payload["error"]["code"], "INVALID_MODEL_RESPONSE")

    def test_generic_llm_rejects_unsupported_operation_before_model_call(self):
        task = self._llm_task({"operation": "arbitrary_execution"})
        with mock.patch.object(self.worker.requests, "post") as post:
            payload, status = self.worker.execute_llm(task)
        self.assertEqual(status, 400)
        self.assertEqual(payload["error"]["code"], "UNSUPPORTED_LLM_OPERATION")
        post.assert_not_called()

    def test_generic_llm_rejects_empty_model_output(self):
        task = self._llm_task()
        with mock.patch.object(self.worker.requests, "post", return_value=_FakeResponse({"response": "   "})):
            payload, status = self.worker.execute_llm(task)
        self.assertEqual(status, 502)
        self.assertEqual(payload["error"]["code"], "EMPTY_MODEL_RESPONSE")

    def test_generic_llm_is_not_advertised_when_ollama_model_is_missing(self):
        patcher, _ = self._mock_ollama(installed=False)
        with patcher:
            document = self.worker.build_capabilities()
        self.assertNotIn("llm", document["tasks"])
        self.assertIn("llm", document["manifest"]["executors"])
        self.assertFalse(document["runtime_profile"]["executors"]["llm"]["available"])


if __name__ == "__main__":
    unittest.main()
