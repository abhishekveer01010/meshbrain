import importlib.util
import json
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

import requests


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
        raise AssertionError("Tests must not start the Flask development server.")


class _FakeResponse:
    def __init__(self, status_code=200):
        self.status_code = status_code


class _FakeLLMResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


def _load_worker_module(source_path, node_id, with_llm):
    source_path = Path(source_path)
    if not source_path.is_file():
        raise RuntimeError(f"Android worker source not found: {source_path}")

    config = {
        "worker": {"node_id": node_id, "port": 5001},
        "cluster": {"api_token": "test-token"},
        "ocr": {
            "language": "eng",
            "page_segmentation_mode": 6,
            "max_image_size_mb": 8,
        },
    }
    if with_llm:
        config["llm"] = {}

    config_module = types.ModuleType("meshbrain_config")
    config_module.load_config = lambda: config

    membership_module = types.ModuleType("meshbrain_membership")
    membership_module.WorkerMembership = type("WorkerMembership", (), {})

    request = types.SimpleNamespace(
        is_json=False,
        mimetype=None,
        headers={},
        files={},
        form={},
        get_json=lambda silent=True: None,
    )
    flask_module = types.ModuleType("flask")
    flask_module.Flask = lambda name: _FakeFlaskApp()
    flask_module.request = request
    flask_module.jsonify = lambda value: value

    module_name = f"_meshbrain_{node_id.replace('-', '_')}_m3_test"
    spec = importlib.util.spec_from_file_location(module_name, source_path)
    module = importlib.util.module_from_spec(spec)

    injected_modules = {
        "meshbrain_config": config_module,
        "meshbrain_membership": membership_module,
        "flask": flask_module,
    }
    env = {
        "MESHBRAIN_LLM_SERVER_URL": "http://127.0.0.1:8080",
        "MESHBRAIN_LLM_MODEL": "qwen2.5-1.5b",
        "MESHBRAIN_LLM_BACKEND": "CPU",
    }
    with mock.patch.dict(sys.modules, injected_modules):
        with mock.patch.dict(os.environ, env, clear=False):
            spec.loader.exec_module(module)

    module._test_request = request
    return module


class AndroidWorkersM3Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        project_root = Path(__file__).resolve().parents[1]
        cls.oneplus = _load_worker_module(
            project_root / "oneplus13R" / "app.py",
            "android-ocr-01",
            with_llm=True,
        )
        cls.samsung = _load_worker_module(
            project_root / "Samsung" / "app.py",
            "android-ocr-02",
            with_llm=False,
        )

    def setUp(self):
        with self.oneplus._LLM_HEALTH_LOCK:
            self.oneplus._LLM_HEALTH_CACHE.update({
                "checked_at": 0.0,
                "healthy": False,
                "sampled_at": None,
            })
        with self.oneplus._RESOURCE_METRICS_LOCK:
            self.oneplus._RESOURCE_METRICS_CACHE.clear()
        with self.samsung._RESOURCE_METRICS_LOCK:
            self.samsung._RESOURCE_METRICS_CACHE.clear()

    def _patch_tesseract(self, module, available=True):
        return mock.patch.object(
            module.shutil,
            "which",
            return_value="/data/data/com.termux/files/usr/bin/tesseract" if available else None,
        )

    def test_oneplus_m3_capability_document_preserves_legacy_fields(self):
        with self._patch_tesseract(self.oneplus), mock.patch.object(
            self.oneplus.requests, "get", return_value=_FakeResponse(200)
        ):
            document = self.oneplus.build_capabilities(force_llm_refresh=True)

        from meshbrain_capabilities import validate_capability_document

        validated = validate_capability_document(
            document,
            expected_node_id="android-ocr-01",
            require_m3=True,
        )
        self.assertEqual(validated["protocol_version"], "1.0")
        self.assertEqual(set(validated["tasks"]), {"ocr", "summarize", "llm"})
        self.assertIn("ocr", validated["engines"])
        self.assertIn("summarize", validated["engines"])
        self.assertEqual(
            set(validated["manifest"]["executors"]),
            {"ocr", "summarize", "llm"},
        )
        model = validated["runtime_profile"]["models"]["summary_model"]
        self.assertTrue(model["available"])
        self.assertIsNone(model["loaded"])
        self.assertIsNone(model["warm"])

    def test_oneplus_unhealthy_llama_server_withdraws_dynamic_summarize_only(self):
        with self._patch_tesseract(self.oneplus), mock.patch.object(
            self.oneplus.requests, "get", return_value=_FakeResponse(503)
        ):
            document = self.oneplus.build_capabilities(force_llm_refresh=True)

        self.assertEqual(document["tasks"], ["ocr"])
        self.assertIn("summarize", document["manifest"]["executors"])
        self.assertFalse(
            document["runtime_profile"]["models"]["summary_model"]["available"]
        )
        self.assertEqual(
            document["runtime_profile"]["models"]["summary_model"]["reason"],
            "llm_server_unhealthy",
        )

    def test_oneplus_ocr_unavailable_is_withdrawn_but_static_entry_remains(self):
        with self._patch_tesseract(self.oneplus, available=False), mock.patch.object(
            self.oneplus.requests, "get", return_value=_FakeResponse(503)
        ):
            document = self.oneplus.build_capabilities(force_llm_refresh=True)

        self.assertEqual(document["tasks"], [])
        self.assertIn("ocr", document["manifest"]["executors"])
        self.assertEqual(
            document["runtime_profile"]["executors"]["ocr"]["reason"],
            "tesseract_not_found",
        )

    def test_oneplus_llm_health_probe_is_cached(self):
        with self._patch_tesseract(self.oneplus), mock.patch.object(
            self.oneplus.requests, "get", return_value=_FakeResponse(200)
        ) as get:
            first = self.oneplus.build_capabilities()
            second = self.oneplus.build_capabilities()

        self.assertEqual(get.call_count, 1)
        self.assertEqual(
            first["runtime_profile"]["models"]["summary_model"]["sampled_at"],
            second["runtime_profile"]["models"]["summary_model"]["sampled_at"],
        )

    def test_oneplus_resource_measurements_keep_unknown_values_null(self):
        sampled_at = 1_800_000_000.0
        with self.oneplus._RESOURCE_METRICS_LOCK:
            self.oneplus._RESOURCE_METRICS_CACHE.update({
                "worker_cpu_utilization_percent_device_capacity": None,
                "worker_cpu_measurement_valid": False,
                "worker_cpu_measurement_source": "os_times_process_plus_terminated_children",
                "worker_cpu_sampled_at": sampled_at,
                "memory_available_mb": 1200.0,
                "memory_measurement_valid": True,
                "memory_measurement_source": "proc_meminfo",
                "memory_sampled_at": sampled_at,
                "battery_percent": None,
                "battery_measurement_valid": False,
                "battery_sampled_at": sampled_at,
            })

        measurements = self.oneplus._build_runtime_resource_measurements()
        self.assertIsNone(measurements["worker_cpu_utilization_percent_device_capacity"]["value"])
        self.assertFalse(measurements["worker_cpu_utilization_percent_device_capacity"]["valid"])
        self.assertEqual(measurements["memory_available_mb"]["value"], 1200.0)
        self.assertIsNone(measurements["battery_percent"]["value"])

    def test_oneplus_registry_declares_transport_specific_executors(self):
        self.assertEqual(self.oneplus.EXECUTOR_REGISTRY.task_types(), ["ocr", "summarize", "llm"])
        self.assertEqual(
            self.oneplus.EXECUTOR_REGISTRY.get("ocr").transport,
            "multipart/form-data",
        )
        self.assertEqual(
            self.oneplus.EXECUTOR_REGISTRY.get("summarize").transport,
            "application/json",
        )

    def _oneplus_summary_task(self, parameters=None):
        return {
            "protocol_version": "1.0",
            "workflow_id": "workflow-adapter-test",
            "task_id": "summary-adapter-test",
            "task_type": "summarize",
            "input": {"text": "A short source passage."},
            "parameters": {} if parameters is None else parameters,
        }

    def _llama_summary_response(self):
        return _FakeLLMResponse({
            "choices": [{
                "message": {"content": "- A short summary."},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 10, "completion_tokens": 8},
            "timings": {"cache_n": 0, "prompt_n": 10, "prompt_ms": 20.0, "predicted_ms": 30.0},
        })

    def test_oneplus_summarization_defaults_preserve_existing_request(self):
        task = self._oneplus_summary_task()
        with mock.patch.object(self.oneplus, "is_llm_server_healthy", return_value=True), \
             mock.patch.object(
                 self.oneplus.requests,
                 "post",
                 return_value=self._llama_summary_response(),
             ) as post:
            result = self.oneplus.execute_summarization_task(task)

        payload = post.call_args.kwargs["json"]
        self.assertEqual(payload["max_tokens"], 128)
        self.assertEqual(payload["temperature"], 0.2)
        self.assertNotIn("seed", payload)
        self.assertNotIn("cache_prompt", payload)
        self.assertEqual(result["metrics"]["finish_reason"], "stop")

    def test_oneplus_summarization_forwards_seed_and_cache_prompt(self):
        task = self._oneplus_summary_task({
            "max_tokens": 128,
            "temperature": 0.2,
            "seed": 42,
            "cache_prompt": False,
        })
        with mock.patch.object(self.oneplus, "is_llm_server_healthy", return_value=True), \
             mock.patch.object(
                 self.oneplus.requests,
                 "post",
                 return_value=self._llama_summary_response(),
             ) as post:
            result = self.oneplus.execute_summarization_task(task)

        payload = post.call_args.kwargs["json"]
        self.assertEqual(payload["seed"], 42)
        self.assertIs(payload["cache_prompt"], False)
        self.assertEqual(result["metrics"]["finish_reason"], "stop")

    def test_oneplus_summarization_rejects_invalid_seed_and_cache_prompt(self):
        invalid_parameters = [
            {"seed": True},
            {"seed": "42"},
            {"temperature": float("nan")},
            {"cache_prompt": 0},
            {"cache_prompt": "false"},
            {"context_mode": "unknown"},
        ]
        for parameters in invalid_parameters:
            with self.subTest(parameters=parameters):
                task = self._oneplus_summary_task(parameters)
                with mock.patch.object(self.oneplus.requests, "post") as post:
                    result = self.oneplus.execute_summarization_task(task)
                self.assertEqual(result[0]["error"]["code"], "INVALID_PARAMETERS")
                self.assertEqual(result[1], 400)
                post.assert_not_called()

    def test_oneplus_multimodal_context_mode_uses_uncertainty_aware_prompt(self):
        task = self._oneplus_summary_task({"context_mode": "multimodal"})
        with mock.patch.object(self.oneplus, "is_llm_server_healthy", return_value=True), \
             mock.patch.object(
                 self.oneplus.requests,
                 "post",
                 return_value=self._llama_summary_response(),
             ) as post:
            result = self.oneplus.execute_summarization_task(task)

        prompt = post.call_args.kwargs["json"]["messages"][0]["content"]
        self.assertIn("SUPPLIED EVIDENCE:", prompt)
        self.assertIn("OCR-extracted text", prompt)
        self.assertIn("uncertain predictions, not confirmed objects", prompt)
        self.assertNotIn("Use only information contained in the extracted text.", prompt)
        self.assertEqual(result["output"]["summary"], "- A short summary.")

    def test_oneplus_json_route_dispatches_summarization_through_registry(self):
        task = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-test",
            "task_id": "summary-test",
            "task_type": "summarize",
            "input": {"text": "sample"},
            "parameters": {},
        }
        request = self.oneplus._test_request
        request.is_json = True
        request.headers = {"X-MeshBrain-Token": "test-token"}
        request.get_json = lambda silent=True: task

        with mock.patch.object(
            self.oneplus.EXECUTOR_REGISTRY,
            "dispatch",
            return_value={"dispatch": "ok"},
        ) as dispatch:
            response = self.oneplus.execute()

        self.assertEqual(response, {"dispatch": "ok"})
        dispatch.assert_called_once_with("summarize", task)

    def test_oneplus_multipart_route_dispatches_ocr_through_registry(self):
        task = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-test",
            "task_id": "ocr-test",
            "task_type": "ocr",
            "input": {},
            "parameters": {},
        }
        request = self.oneplus._test_request
        request.is_json = False
        request.mimetype = "multipart/form-data"
        request.headers = {"X-MeshBrain-Token": "test-token"}
        request.form = {"task": json.dumps(task)}

        with mock.patch.object(
            self.oneplus.EXECUTOR_REGISTRY,
            "dispatch",
            return_value={"dispatch": "ok"},
        ) as dispatch:
            response = self.oneplus.execute()

        self.assertEqual(response, {"dispatch": "ok"})
        dispatch.assert_called_once_with("ocr", task)

    def test_samsung_m3_capability_document_is_ocr_only(self):
        with self._patch_tesseract(self.samsung):
            document = self.samsung.build_capabilities()

        from meshbrain_capabilities import validate_capability_document

        validated = validate_capability_document(
            document,
            expected_node_id="android-ocr-02",
            require_m3=True,
        )
        self.assertEqual(validated["protocol_version"], "1.0")
        self.assertEqual(validated["tasks"], ["ocr"])
        self.assertEqual(set(validated["manifest"]["executors"]), {"ocr"})
        self.assertEqual(validated["manifest"]["models"], {})
        self.assertEqual(validated["runtime_profile"]["executors"]["ocr"]["status"], "ready")

    def test_samsung_tesseract_missing_withdraws_dynamic_ocr_but_keeps_manifest(self):
        with self._patch_tesseract(self.samsung, available=False):
            document = self.samsung.build_capabilities()

        self.assertEqual(document["tasks"], [])
        self.assertIn("ocr", document["manifest"]["executors"])
        self.assertFalse(document["runtime_profile"]["executors"]["ocr"]["available"])

    def test_samsung_resource_measurements_preserve_validity_and_source(self):
        sampled_at = 1_800_000_000.0
        with self.samsung._RESOURCE_METRICS_LOCK:
            self.samsung._RESOURCE_METRICS_CACHE.update({
                "worker_cpu_utilization_percent_device_capacity": 1.25,
                "worker_cpu_measurement_valid": True,
                "worker_cpu_measurement_source": "os_times_process_plus_terminated_children",
                "worker_cpu_sampled_at": sampled_at,
                "memory_available_mb": None,
                "memory_measurement_valid": False,
                "memory_measurement_source": "proc_meminfo",
                "memory_sampled_at": sampled_at,
            })

        measurements = self.samsung._build_runtime_resource_measurements()
        cpu = measurements["worker_cpu_utilization_percent_device_capacity"]
        self.assertEqual(cpu["value"], 1.25)
        self.assertTrue(cpu["valid"])
        self.assertEqual(cpu["source"], "os_times_process_plus_terminated_children")
        memory = measurements["memory_available_mb"]
        self.assertIsNone(memory["value"])
        self.assertFalse(memory["valid"])

    def test_samsung_registry_and_route_dispatch_are_ocr_only(self):
        self.assertEqual(self.samsung.EXECUTOR_REGISTRY.task_types(), ["ocr"])
        task = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-test",
            "task_id": "ocr-test",
            "task_type": "ocr",
            "input": {},
            "parameters": {},
        }
        request = self.samsung._test_request
        request.is_json = False
        request.mimetype = "multipart/form-data"
        request.headers = {"X-MeshBrain-Token": "test-token"}
        request.form = {"task": json.dumps(task)}

        with mock.patch.object(
            self.samsung.EXECUTOR_REGISTRY,
            "dispatch",
            return_value={"dispatch": "ok"},
        ) as dispatch:
            response = self.samsung.execute()

        self.assertEqual(response, {"dispatch": "ok"})
        dispatch.assert_called_once_with("ocr", task)


if __name__ == "__main__":
    unittest.main()
