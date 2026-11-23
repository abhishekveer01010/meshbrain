import importlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from meshbrain_scheduler import PinnedPlacementError, SchedulerError
from meshbrain_scheduler_integration import (
    history_sample_from_task_record,
    load_placement_document,
    load_policy_document,
    load_scheduler_history,
    measure_http_payload_bytes,
    select_m4_worker,
)


def measurement(value, unit, sampled_at):
    return {
        "value": value,
        "unit": unit,
        "source": "m4b_test",
        "sampled_at": sampled_at,
        "valid": value is not None,
    }


def ocr_node(node_id, now_epoch, status="online", memory_available=1024.0):
    tasks = ["ocr"]
    return {
        "node_id": node_id,
        "base_url": f"http://{node_id}:5000",
        "status": status,
        "tasks": tasks,
        "capabilities": {
            "protocol_version": "1.0",
            "capability_contract_version": "1.0",
            "node_id": node_id,
            "tasks": tasks,
            "engines": {"ocr": {"runtime": "Tesseract"}},
            "manifest": {
                "schema_version": "1.0",
                "executors": {
                    "ocr": {
                        "executor_id": "meshbrain.ocr.tesseract",
                        "version": "1.0",
                        "transport": "multipart/form-data",
                        "input": {"type": "image"},
                        "output": {"type": "text"},
                        "runtime": {"name": "Tesseract"},
                        "resource_requirements": {
                            "memory_min_mb": None,
                            "logical_cores_min": None,
                            "gpu_required": None,
                        },
                    }
                },
                "models": {},
                "hardware": {
                    "memory_total_mb": 2048.0,
                    "logical_cores": 8,
                    "gpu": {"status": "none"},
                },
            },
            "runtime_profile": {
                "schema_version": "1.0",
                "sampled_at": now_epoch - 1,
                "executors": {
                    "ocr": {
                        "available": True,
                        "status": "ready",
                        "sampled_at": now_epoch - 1,
                    }
                },
                "models": {},
                "resources": {
                    "memory_available_mb": measurement(
                        memory_available, "MB", now_epoch - 1
                    )
                },
                "network": {},
            },
        },
    }


def test_policy(name="balanced", weights=None, required=None):
    return {
        "schema_version": "1.0",
        "name": name,
        "weights": weights or {
            "latency": 1.0,
            "energy": 0.0,
            "network_bytes": 0.0,
            "reliability": 0.0,
            "memory": 0.0,
        },
        "required_components": required or [],
        "constraints": {
            "max_profile_age_seconds": 30.0,
            "max_rtt_ms": None,
            "minimum_battery_percent": None,
            "require_m3_manifest": True,
        },
        "predictor": {
            "ewma_alpha": 0.4,
            "min_samples_for_median": 1,
            "cold_model_penalty_ms": 0.0,
        },
        "priors": {"latency_ms_by_task_type": {}},
        "power_class_watts_by_node": {},
    }


def import_engine_with_test_config():
    import meshbrain_config

    original_loader = meshbrain_config.load_config
    meshbrain_config.load_config = lambda: {
        "cluster": {"api_token": "test-token", "coordinator_url": "http://127.0.0.1:8000"},
        "worker": {"node_id": "test-engine", "port": 5000},
        "workflow": {"image_path": "meshbrain_ocr_test.jpg"},
    }
    import types
    original_discovery = sys.modules.get("meshbrain_discovery")
    discovery_stub = types.ModuleType("meshbrain_discovery")
    discovery_stub.resolve_coordinator_url = lambda *args, **kwargs: "http://127.0.0.1:8000"
    sys.modules["meshbrain_discovery"] = discovery_stub
    sys.modules.pop("meshbrain_workflow_engine", None)
    try:
        return importlib.import_module("meshbrain_workflow_engine")
    finally:
        meshbrain_config.load_config = original_loader
        if original_discovery is None:
            sys.modules.pop("meshbrain_discovery", None)
        else:
            sys.modules["meshbrain_discovery"] = original_discovery


class SchedulerHistoryIntegrationTests(unittest.TestCase):
    def test_history_loader_normalizes_records_and_sorts_oldest_to_newest(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            older = {
                "record_type": "workflow",
                "task_records": [{
                    "task_type": "ocr",
                    "node_id": "node-a",
                    "status": "completed",
                    "finished_at": "2026-11-20T10:00:00+00:00",
                    "client_roundtrip_ms": 400,
                    "worker_metrics": {"execution_time_ms": 300},
                    "network_bytes": 1200,
                }],
            }
            newer = {
                "record_type": "workflow",
                "task_records": [{
                    "task_type": "ocr",
                    "node_id": "node-a",
                    "status": "failed",
                    "finished_at": "2026-11-21T10:00:00+00:00",
                    "scheduling_decision": {
                        "candidates": [{
                            "node_id": "node-a",
                            "model_id": "model-a",
                            "runtime": "Tesseract",
                        }]
                    },
                }],
            }
            (root / "older.json").write_text(json.dumps(older), encoding="utf-8")
            (root / "newer.json").write_text(json.dumps(newer), encoding="utf-8")
            (root / "benchmark-x.json").write_text(
                json.dumps({"record_type": "ocr_benchmark", "task_records": []}),
                encoding="utf-8",
            )
            (root / "broken.json").write_text("{", encoding="utf-8")

            history = load_scheduler_history(root)

        self.assertEqual(len(history), 2)
        self.assertEqual(history[0]["latency_ms"], 400.0)
        self.assertEqual(history[0]["busy_time_ms"], 300.0)
        self.assertEqual(history[0]["network_bytes"], 1200.0)
        self.assertEqual(history[1]["status"], "failed")
        self.assertEqual(history[1]["runtime"], "Tesseract")
        self.assertEqual(history[1]["model_id"], "model-a")

    def test_history_sample_preserves_model_state_and_runtime_timing(self):
        sample = history_sample_from_task_record({
            "task_type": "summarize",
            "node_id": "node-a",
            "status": "completed",
            "finished_at": "2026-11-24T10:00:00+00:00",
            "client_roundtrip_ms": 1200,
            "worker_metrics": {
                "execution_time_ms": 1100,
                "model_load_duration_ms": 250,
                "generation_duration_ms": 500,
                "prompt_evaluation_duration_ms": 200,
                "generated_tokens": 64,
                "prompt_tokens": 120,
            },
            "scheduling_decision": {
                "selected_model_id": "summary_model",
                "candidates": [{
                    "node_id": "node-a",
                    "model_id": "summary_model",
                    "runtime": "Ollama",
                    "model_loaded_state": False,
                    "model_warm_state": None,
                }],
            },
        })
        self.assertEqual(sample["model_id"], "summary_model")
        self.assertEqual(sample["runtime"], "Ollama")
        self.assertFalse(sample["model_loaded_state"])
        self.assertNotIn("model_warm_state", sample)
        self.assertEqual(sample["model_load_duration_ms"], 250.0)
        self.assertEqual(sample["generation_duration_ms"], 500.0)
        self.assertEqual(sample["generated_tokens"], 64.0)
        self.assertEqual(sample["finished_at"], "2026-11-24T10:00:00+00:00")

    def test_history_sample_keeps_unknown_model_load_duration_unknown(self):
        sample = history_sample_from_task_record({
            "task_type": "summarize",
            "node_id": "node-a",
            "status": "completed",
            "client_roundtrip_ms": 1000,
            "worker_metrics": {"execution_time_ms": 900},
        })
        self.assertNotIn("model_load_duration_ms", sample)

    def test_history_sample_ignores_records_without_assigned_node(self):
        self.assertIsNone(history_sample_from_task_record({
            "task_type": "ocr", "status": "failed"
        }))

    def test_worker_busy_429_is_not_counted_as_reliability_failure(self):
        self.assertIsNone(history_sample_from_task_record({
            "task_type": "ocr",
            "node_id": "node-a",
            "status": "failed",
            "http_status": 429,
            "error": "Worker returned HTTP 429: WORKER_BUSY",
        }))
        self.assertIsNone(history_sample_from_task_record({
            "task_type": "ocr",
            "node_id": "node-a",
            "status": "failed",
            "error": "WORKER_BUSY",
        }))

    def test_history_loader_enforces_positive_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(SchedulerError):
                load_scheduler_history(directory, limit=0)

    def test_policy_and_placement_loaders_return_hashes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "config/policies").mkdir(parents=True)
            (root / "config/placements").mkdir(parents=True)
            policy_doc = test_policy()
            placement_doc = {
                "schema_version": "1.0",
                "name": "test-placement",
                "pins": {"type:ocr": "node-a"},
                "on_unavailable": "fail",
            }
            (root / "config/policies/balanced.json").write_text(
                json.dumps(policy_doc), encoding="utf-8"
            )
            (root / "config/placements/pinned.json").write_text(
                json.dumps(placement_doc), encoding="utf-8"
            )

            loaded_policy, policy_path, policy_hash = load_policy_document(root)
            loaded_placement, placement_path, placement_hash = load_placement_document(
                root, "config/placements/pinned.json"
            )

        self.assertEqual(loaded_policy["name"], "balanced")
        self.assertTrue(policy_path.is_absolute())
        self.assertEqual(len(policy_hash), 64)
        self.assertEqual(loaded_placement["name"], "test-placement")
        self.assertTrue(placement_path.is_absolute())
        self.assertEqual(len(placement_hash), 64)

    def test_http_payload_meter_counts_bodies_only(self):
        class Request:
            body = b"12345"

        class Response:
            request = Request()
            content = b"abcdefg"

        measured = measure_http_payload_bytes(Response())
        self.assertEqual(measured["request_body_bytes"], 5)
        self.assertEqual(measured["response_body_bytes"], 7)
        self.assertEqual(measured["network_bytes"], 12)
        self.assertIn("excludes headers", measured["scope"])

    def test_http_payload_meter_preserves_unknown_request_size(self):
        class Request:
            body = None

        class Response:
            request = Request()
            content = b"abc"

        measured = measure_http_payload_bytes(Response())
        self.assertIsNone(measured["request_body_bytes"])
        self.assertEqual(measured["response_body_bytes"], 3)
        self.assertIsNone(measured["network_bytes"])


class M4SelectionIntegrationTests(unittest.TestCase):
    def test_capability_aware_selection_uses_normalized_history_and_returns_trace(self):
        now = 1_800_000_000.0
        nodes = [ocr_node("node-a", now), ocr_node("node-b", now)]
        history = [
            {"node_id": "node-a", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "latency_ms": 800},
            {"node_id": "node-b", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "latency_ms": 200},
        ]
        selected, decision = select_m4_worker(
            nodes,
            history,
            {"id": "extract_text", "type": "ocr", "parameters": {}},
            test_policy(required=["latency"]),
            now,
            mode="capability-aware",
            policy_path="config/policies/latency-prioritized.json",
            policy_sha256="a" * 64,
        )
        self.assertEqual(selected["node_id"], "node-b")
        self.assertEqual(decision["selected_worker"], "node-b")
        self.assertEqual(decision["active_components"], ["latency"])
        self.assertEqual(len(decision["candidates"]), 2)
        self.assertFalse(decision["scheduler_state_written"])
        self.assertEqual(decision["policy_sha256"], "a" * 64)

    def test_pinned_selection_uses_feasibility_then_strict_pin(self):
        now = 1_800_000_000.0
        nodes = [ocr_node("node-a", now), ocr_node("node-b", now)]
        placement = {
            "schema_version": "1.0",
            "name": "pinned-test",
            "pins": {"type:ocr": "node-b"},
            "on_unavailable": "fail",
        }
        selected, decision = select_m4_worker(
            nodes,
            [],
            {"id": "extract_text", "type": "ocr", "parameters": {}},
            test_policy(weights={"latency": 0.0, "energy": 0.0, "network_bytes": 0.0,
                                "reliability": 0.0, "memory": 1.0}),
            now,
            mode="pinned",
            placement=placement,
            placement_path="config/placements/pinned.json",
            placement_sha256="b" * 64,
        )
        self.assertEqual(selected["node_id"], "node-b")
        self.assertEqual(decision["policy"], "pinned")
        self.assertEqual(decision["pin_key_used"], "type:ocr")
        self.assertEqual(decision["placement_sha256"], "b" * 64)
        self.assertEqual(decision["feasibility"]["feasible_count"], 2)
        self.assertFalse(decision["scheduler_state_written"])

    def test_pinned_node_that_is_offline_fails_without_fallback(self):
        now = 1_800_000_000.0
        nodes = [ocr_node("node-a", now), ocr_node("node-b", now, status="offline")]
        placement = {
            "schema_version": "1.0",
            "name": "pinned-test",
            "pins": {"type:ocr": "node-b"},
            "on_unavailable": "fail",
        }
        with self.assertRaises(PinnedPlacementError) as context:
            select_m4_worker(
                nodes,
                [],
                {"id": "extract_text", "type": "ocr"},
                test_policy(weights={"latency": 0.0, "energy": 0.0, "network_bytes": 0.0,
                                    "reliability": 0.0, "memory": 1.0}),
                now,
                mode="pinned",
                placement=placement,
            )
        self.assertIn("node-b", str(context.exception))
        self.assertIn("does not fall back", str(context.exception))

    def test_pinned_stage_key_overrides_type_key(self):
        now = 1_800_000_000.0
        nodes = [ocr_node("node-a", now), ocr_node("node-b", now)]
        placement = {
            "schema_version": "1.0",
            "name": "pinned-test",
            "pins": {"type:ocr": "node-a", "stage:extract_text": "node-b"},
            "on_unavailable": "fail",
        }
        selected, decision = select_m4_worker(
            nodes,
            [],
            {"id": "extract_text", "type": "ocr"},
            test_policy(weights={"latency": 0.0, "energy": 0.0, "network_bytes": 0.0,
                                "reliability": 0.0, "memory": 1.0}),
            now,
            mode="pinned",
            placement=placement,
        )
        self.assertEqual(selected["node_id"], "node-b")
        self.assertEqual(decision["pin_key_used"], "stage:extract_text")

    def test_infeasible_cluster_reports_candidate_rejections(self):
        now = 1_800_000_000.0
        nodes = [ocr_node("node-a", now, status="suspect")]
        with self.assertRaises(SchedulerError) as context:
            select_m4_worker(
                nodes,
                [],
                {"id": "extract_text", "type": "ocr"},
                test_policy(),
                now,
                mode="capability-aware",
            )
        self.assertIn("membership_status_suspect", str(context.exception))


class WorkflowEngineM4AdapterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = import_engine_with_test_config()

    def test_pinned_discovery_does_not_read_or_write_scheduler_state(self):
        engine = self.engine
        now = __import__("time").time()
        nodes = [ocr_node("node-a", now), ocr_node("node-b", now), ocr_node("node-c", now)]

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state_path = root / "custom-state.json"
            state_path.write_text('{"ocr": "node-b"}', encoding="utf-8")
            before = state_path.read_bytes()

            context = {
                "policy": test_policy(weights={"latency": 0.0, "energy": 0.0,
                                                "network_bytes": 0.0, "reliability": 0.0,
                                                "memory": 1.0}),
                "policy_path": "balanced.json",
                "policy_sha256": "c" * 64,
                "placement": {
                    "schema_version": "1.0",
                    "name": "test-pinned",
                    "pins": {"type:ocr": "node-c"},
                    "on_unavailable": "fail",
                },
                "placement_path": "placement.json",
                "placement_sha256": "d" * 64,
                "history": [],
            }
            with mock.patch.object(engine, "get_registry_nodes", return_value=nodes), \
                 mock.patch.object(engine, "load_scheduler_state", side_effect=AssertionError("pinned path read scheduler state")), \
                 mock.patch.object(engine, "save_scheduler_state", side_effect=AssertionError("pinned path wrote scheduler state")):
                worker, decision = engine.discover_worker(
                    "ocr",
                    "pinned",
                    task={"id": "extract_text", "type": "ocr", "parameters": {}},
                    scheduler_context=context,
                    scheduler_state_path=state_path,
                )

            self.assertEqual(worker["node_id"], "node-c")
            self.assertEqual(decision["selected_worker"], "node-c")
            self.assertEqual(state_path.read_bytes(), before)

            with mock.patch.object(engine, "project_directory", return_value=root):
                next_worker, _ = engine.select_worker(
                    nodes,
                    "ocr",
                    "round-robin",
                    scheduler_state_path=state_path,
                )

            self.assertEqual(next_worker["node_id"], "node-c")

    def test_legacy_round_robin_default_state_path_is_unchanged(self):
        engine = self.engine
        now = __import__("time").time()
        workers = [ocr_node("node-a", now), ocr_node("node-b", now)]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runs = root / "runs"
            runs.mkdir()
            state_path = runs / "scheduler_state.json"
            state_path.write_text('{"ocr": "node-a"}', encoding="utf-8")
            with mock.patch.object(engine, "project_directory", return_value=root):
                selected, _ = engine.select_worker(workers, "ocr", "round-robin")
            self.assertEqual(selected["node_id"], "node-b")
            updated = json.loads(state_path.read_text(encoding="utf-8"))
            self.assertEqual(updated["ocr"], "node-b")

    def test_run_workflow_integrates_m4_and_reuses_same_run_history(self):
        import copy
        import time

        engine = self.engine
        now = time.time()
        nodes = [
            ocr_node("node-a", now, memory_available=512.0),
            ocr_node("node-b", now, memory_available=1536.0),
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runs = root / "runs"
            runs.mkdir()
            image_path = root / "input.png"
            image_path.write_bytes(b"test-image")
            workflow = {
                "workflow_name": "m4_integration_test",
                "workflow_version": "1.0",
                "inputs": {"image": {"type": "file", "required": True}},
                "tasks": [
                    {
                        "id": "extract_text_1",
                        "type": "ocr",
                        "depends_on": [],
                        "input": {"image": {"$ref": "workflow.inputs.image"}},
                        "parameters": {},
                    },
                    {
                        "id": "extract_text_2",
                        "type": "ocr",
                        "depends_on": ["extract_text_1"],
                        "input": {"image": {"$ref": "workflow.inputs.image"}},
                        "parameters": {},
                    },
                ],
                "output": {"text": {"$ref": "tasks.extract_text_2.output.text"}},
            }
            captured = {}
            seen_history_lengths = []
            original_select = engine.select_m4_worker

            def capture_select(**kwargs):
                seen_history_lengths.append(len(kwargs["history"]))
                return original_select(**kwargs)

            def fake_execute(worker, workflow_id, task, resolved_input, **kwargs):
                return ({
                    "node_id": worker["node_id"],
                    "output": {"text": f"text from {worker['node_id']}"},
                    "metrics": {"execution_time_ms": 25.0},
                    "_transport_metrics": {
                        "network_bytes": 4096,
                        "scope": "HTTP request and response bodies; excludes headers and link-layer overhead",
                    },
                }, 30.0, 200, f"exec-{task['id']}")

            with mock.patch.object(engine, "project_directory", return_value=root),                  mock.patch.object(engine, "load_workflow", return_value=workflow),                  mock.patch.object(engine, "get_registry_nodes", return_value=nodes),                  mock.patch.object(engine, "load_scheduler_history", return_value=[]),                  mock.patch.object(engine, "load_policy_document", return_value=(
                     test_policy(weights={"latency": 0.0, "energy": 0.0,
                                       "network_bytes": 0.0, "reliability": 0.0,
                                       "memory": 1.0}),
                     root / "balanced.json",
                     "e" * 64,
                 )),                  mock.patch.object(engine, "select_m4_worker", side_effect=capture_select),                  mock.patch.object(engine, "execute_remote_task", side_effect=fake_execute),                  mock.patch.object(engine, "save_run_record", side_effect=lambda record: (
                     captured.update(copy.deepcopy(record)) or (root / "captured.json")
                 )):
                output = engine.run_workflow(
                    root / "workflow.json",
                    {"image": str(image_path)},
                    scheduler_policy="capability-aware",
                )

        self.assertEqual(output["text"], "text from node-b")
        self.assertEqual(seen_history_lengths, [0, 1])
        self.assertEqual(captured["status"], "completed")
        self.assertEqual(len(captured["task_records"]), 2)
        for task_record in captured["task_records"]:
            self.assertEqual(task_record["scheduling_decision"]["policy_mode"], "capability-aware")
            self.assertEqual(task_record["network_bytes"], 4096)
            self.assertEqual(task_record["network_measurement_scope"],
                             "HTTP request and response bodies; excludes headers and link-layer overhead")


if __name__ == "__main__":
    unittest.main()
