import hashlib
import importlib
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock


class _FakeResponse:
    ok = True
    status_code = 200
    content = b'{"status":"completed"}'

    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload


class MeshBrainVisionTransportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import meshbrain_config

        cls.original_loader = meshbrain_config.load_config
        meshbrain_config.load_config = lambda: {
            "cluster": {
                "api_token": "test-token",
                "coordinator_url": "http://127.0.0.1:8000",
            },
            "worker": {"node_id": "test-engine", "port": 5000},
            "workflow": {"image_path": "meshbrain_ocr_test.jpg"},
        }
        cls.original_discovery = sys.modules.get("meshbrain_discovery")
        discovery_stub = types.ModuleType("meshbrain_discovery")
        discovery_stub.resolve_coordinator_url = lambda *args, **kwargs: "http://127.0.0.1:8000"
        sys.modules["meshbrain_discovery"] = discovery_stub
        sys.modules.pop("meshbrain_workflow_engine", None)
        try:
            cls.engine = importlib.import_module("meshbrain_workflow_engine")
        finally:
            meshbrain_config.load_config = cls.original_loader
            if cls.original_discovery is None:
                sys.modules.pop("meshbrain_discovery", None)
            else:
                sys.modules["meshbrain_discovery"] = cls.original_discovery

    def test_vision_task_uses_multipart_transport_and_vision_timeout(self):
        payload = {
            "protocol_version": "1.0",
            "workflow_id": "workflow-vision-transport",
            "task_id": "attempt-vision-transport",
            "node_id": "windows-llm-01",
            "task_type": "vision",
            "status": "completed",
            "output": {"predictions": []},
            "metrics": {"execution_time_ms": 12.0},
        }
        response = _FakeResponse(payload)

        with tempfile.TemporaryDirectory() as directory:
            image_path = Path(directory) / "camera-photo.png"
            image_path.write_bytes(b"test-image-payload")
            worker = {
                "node_id": "windows-llm-01",
                "base_url": "http://192.0.2.10:5000",
            }
            task = {
                "id": "classify_image",
                "type": "vision",
                "parameters": {"top_k": 5},
            }
            with mock.patch.object(self.engine.requests, "post", return_value=response) as post:
                result, _, status_code, task_id = self.engine.execute_remote_task(
                    worker,
                    "workflow-vision-transport",
                    task,
                    {"image": str(image_path)},
                    attempt_id="attempt-vision-transport",
                )

        self.assertEqual(status_code, 200)
        self.assertEqual(task_id, "attempt-vision-transport")
        self.assertEqual(result["task_type"], "vision")
        kwargs = post.call_args.kwargs
        self.assertEqual(kwargs["timeout"], self.engine.VISION_TIMEOUT)
        self.assertEqual(kwargs["headers"]["X-MeshBrain-Token"], "test-token")
        self.assertIn("files", kwargs)
        self.assertIn("image", kwargs["files"])
        self.assertEqual(kwargs["files"]["image"][0], "camera-photo.png")
        envelope = json.loads(kwargs["data"]["task"])
        self.assertEqual(envelope["task_type"], "vision")
        self.assertEqual(envelope["input"]["attachment"], "image")
        self.assertEqual(envelope["input"]["filename"], "camera-photo.png")

    def test_vision_discovery_uses_image_hash_for_legacy_latency_profile(self):
        with tempfile.TemporaryDirectory() as directory:
            image_path = Path(directory) / "source.png"
            image_bytes = b"image-content-for-vision"
            image_path.write_bytes(image_bytes)
            expected_hash = hashlib.sha256(image_bytes).hexdigest()
            worker = {"node_id": "windows-llm-01"}
            captured = {}

            def fake_select(eligible, task_type, policy, workload_sha256=None, scheduler_state_path=None):
                captured["task_type"] = task_type
                captured["workload_sha256"] = workload_sha256
                return worker, {"policy": policy}

            with mock.patch.object(self.engine, "discover_workers", return_value=[worker]), \
                 mock.patch.object(self.engine, "select_worker", side_effect=fake_select):
                selected, decision = self.engine.discover_worker(
                    "vision",
                    "first",
                    resolved_input={"image": str(image_path)},
                )

        self.assertIs(selected, worker)
        self.assertEqual(decision["policy"], "first")
        self.assertEqual(captured["task_type"], "vision")
        self.assertEqual(captured["workload_sha256"], expected_hash)


if __name__ == "__main__":
    unittest.main()
