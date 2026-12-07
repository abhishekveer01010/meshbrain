import json
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# The pure workflow-builder and scheduler tests can run without Flask installed.
# Real dashboard deployments still use Flask normally.
try:
    import flask  # noqa: F401
except ModuleNotFoundError:
    import types
    flask_stub = types.ModuleType("flask")
    class _Response:  # pragma: no cover - only supports source import in lean test envs
        pass
    flask_stub.Response = _Response
    flask_stub.jsonify = lambda *args, **kwargs: None
    flask_stub.request = types.SimpleNamespace()
    flask_stub.send_file = lambda *args, **kwargs: None
    sys.modules["flask"] = flask_stub

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from meshbrain_dag import validate_workflow
from meshbrain_resilience import ResilienceStore, run_resilient_workflow, _synchronized_worker_selector
from meshbrain_dashboard import DASHBOARD_HTML, _workflow_for_operation, _operation_catalog, _infer_operation


class BatchWorkflowDefinitionTests(unittest.TestCase):
    def setUp(self):
        self.nodes = [
            {"node_id": "android-ocr-01", "status": "online", "tasks": ["ocr", "summarize"]},
            {"node_id": "android-ocr-02", "status": "online", "tasks": ["ocr"]},
            {"node_id": "android-ocr-03", "status": "online", "tasks": ["ocr"]},
            {"node_id": "windows-llm-01", "status": "online", "tasks": ["ocr", "summarize", "llm", "vision"]},
            {"node_id": "windows-llm-02", "status": "online", "tasks": ["ocr"]},
        ]

    def test_task_workbench_exposes_multiple_image_batch_mode(self):
        self.assertIn('value="batch_ocr"', DASHBOARD_HTML)
        self.assertIn('id="taskFile" type="file" multiple', DASHBOARD_HTML)
        self.assertIn("files.forEach(file => form.append('file', file, file.name))", DASHBOARD_HTML)

    def test_catalog_exposes_batch_ocr_when_ocr_workers_are_online(self):
        catalog = _operation_catalog(self.nodes, PROJECT_ROOT)
        self.assertTrue(catalog["batch_ocr"]["supported"])
        self.assertEqual(catalog["batch_ocr"]["required"], ["ocr", "llm"])

    def test_batch_catalog_requires_an_online_llm_for_consolidation(self):
        nodes_without_llm = [dict(node, tasks=[task for task in node["tasks"] if task != "llm"]) for node in self.nodes]
        catalog = _operation_catalog(nodes_without_llm, PROJECT_ROOT)
        self.assertFalse(catalog["batch_ocr"]["supported"])
        operation, reason = _infer_operation(
            "Extract and consolidate these documents",
            "batch_ocr",
            ".png",
            False,
            catalog,
        )
        self.assertIsNone(operation)
        self.assertIn("LLM worker", reason)

    def test_explicit_batch_ocr_request_is_interpreted(self):
        catalog = _operation_catalog(self.nodes, PROJECT_ROOT)
        operation, reason = _infer_operation(
            "Extract each document and consolidate the findings",
            "batch_ocr",
            ".png",
            False,
            catalog,
        )
        self.assertEqual(operation, "batch_ocr")
        self.assertIn("independent OCR stages", reason)

    def test_five_images_create_five_parallel_ocr_stages_and_one_aggregate_stage(self):
        names = [f"image_{index:02d}" for index in range(1, 6)]
        workflow = _workflow_for_operation(
            PROJECT_ROOT,
            "batch_ocr",
            "batch-launch",
            "Extract all five documents and produce a consolidated summary.",
            image_input_names=names,
            max_parallel_stages=5,
        )
        validation = validate_workflow(workflow)
        self.assertEqual(validation["task_count"], 6)
        ocr_tasks = [task for task in workflow["tasks"] if task["type"] == "ocr"]
        aggregate = next(task for task in workflow["tasks"] if task["id"] == "consolidate_documents")
        self.assertEqual(len(ocr_tasks), 5)
        self.assertTrue(all(task["depends_on"] == [] for task in ocr_tasks))
        self.assertEqual(aggregate["type"], "llm")
        self.assertEqual(set(aggregate["depends_on"]), {task["id"] for task in ocr_tasks})
        self.assertEqual(workflow["execution"]["max_parallel_stages"], 5)
        self.assertIn("consolidated_result", workflow["output"])
        self.assertEqual(len([key for key in workflow["output"] if key.endswith("_text")]), 5)

    def test_batch_parallelism_is_bounded_by_available_workers(self):
        workflow = _workflow_for_operation(
            PROJECT_ROOT,
            "batch_ocr",
            "batch-launch",
            "Consolidate these documents.",
            image_input_names=["image_01", "image_02", "image_03", "image_04", "image_05"],
            max_parallel_stages=3,
        )
        self.assertEqual(workflow["execution"]["max_parallel_stages"], 3)

    def test_batch_workflow_rejects_invalid_document_counts(self):
        with self.assertRaises(ValueError):
            _workflow_for_operation(
                PROJECT_ROOT, "batch_ocr", "batch-launch", "OCR",
                image_input_names=["image_01"], max_parallel_stages=1,
            )


class ParallelRoundRobinTests(unittest.TestCase):
    def test_selector_serializes_scheduler_state_updates(self):
        workers = [{"node_id": f"worker-{index}"} for index in range(5)]
        state = {"last": None}

        def race_prone_selector(eligible, task_type, policy, **kwargs):
            ids = [item["node_id"] for item in eligible]
            if state["last"] in ids:
                index = (ids.index(state["last"]) + 1) % len(ids)
            else:
                index = 0
            previous = state["last"]
            time.sleep(0.005)
            selected = eligible[index]
            state["last"] = selected["node_id"]
            return selected, {"policy": policy, "previous": previous, "selected_worker": selected["node_id"]}

        selector = _synchronized_worker_selector(race_prone_selector)
        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = [pool.submit(selector, workers, "ocr", "round-robin") for _ in range(5)]
        selected = [future.result()[0]["node_id"] for future in futures]
        self.assertEqual(len(set(selected)), 5)

    def test_five_document_batch_runs_across_five_workers_then_consolidates(self):
        worker_ids = [
            "android-ocr-01",
            "android-ocr-02",
            "android-ocr-03",
            "windows-llm-01",
            "windows-llm-02",
        ]
        registry_nodes = [
            {
                "node_id": node_id,
                "incarnation": f"{node_id}:inc-1",
                "status": "online",
                "tasks": ["ocr", "llm"] if node_id == "windows-llm-01" else ["ocr"],
                "capabilities": {"max_concurrent_tasks": 1},
            }
            for node_id in worker_ids
        ]
        workers_by_type = {
            "ocr": registry_nodes,
            "llm": [registry_nodes[3]],
        }
        state = {"ocr": None, "llm": None}
        active = {"count": 0, "maximum": 0}
        active_guard = threading.Lock()
        observed_llm_context = {"text": ""}

        def select_worker(eligible, task_type, policy, **kwargs):
            ids = [node["node_id"] for node in eligible]
            last = state.get(task_type)
            index = (ids.index(last) + 1) % len(ids) if last in ids else 0
            # Deliberately unsynchronized state mutation: run_resilient_workflow
            # must serialize scheduler selection while keeping executions parallel.
            time.sleep(0.002)
            selected = eligible[index]
            state[task_type] = selected["node_id"]
            return selected, {"policy": policy, "selected_worker": selected["node_id"], "reason": "test round robin"}

        ocr_execution_barrier = threading.Barrier(5)

        def execute_remote(worker, workflow_id, task, resolved_input, **kwargs):
            with active_guard:
                active["count"] += 1
                active["maximum"] = max(active["maximum"], active["count"])
            if task["type"] == "ocr":
                try:
                    # Hold each mocked OCR call until all five branches have
                    # reached remote execution. This tests real fan-out rather
                    # than relying on a timing-sensitive 40 ms overlap window.
                    ocr_execution_barrier.wait(timeout=3.0)
                except threading.BrokenBarrierError as error:
                    with active_guard:
                        active["count"] -= 1
                    raise AssertionError(
                        "Five independent OCR stages did not reach remote execution concurrently."
                    ) from error
                time.sleep(0.04)
            else:
                time.sleep(0.01)
            with active_guard:
                active["count"] -= 1
            if task["type"] == "ocr":
                output = {"text": f"OCR from {worker['node_id']} for {task['id']}"}
            else:
                observed_llm_context["text"] = resolved_input["text"]
                output = {"text": "Consolidated the five document OCR results."}
            return {
                "output": output,
                "metrics": {"execution_time_ms": 20},
                "node_id": worker["node_id"],
            }, 25.0, 200, f"wire-{task['id']}"

        names = [f"image_{index:02d}" for index in range(1, 6)]
        workflow = _workflow_for_operation(
            PROJECT_ROOT,
            "batch_ocr",
            "five-worker-demo",
            "Extract each document and provide a consolidated summary of all five.",
            image_input_names=names,
            max_parallel_stages=5,
        )
        validate_workflow(workflow)

        with tempfile.TemporaryDirectory() as directory:
            project = Path(directory)
            supplied_inputs = {}
            for index, name in enumerate(names, start=1):
                image_path = project / f"image_{index:02d}.png"
                image_path.write_bytes(b"test-image")
                supplied_inputs[name] = str(image_path)

            output = run_resilient_workflow(
                workflow_path=project / "unused-workflow.json",
                supplied_inputs=supplied_inputs,
                scheduler_policy="round-robin",
                project_directory=project,
                resilience_config={
                    "lease_factor": 1.5,
                    "lease_min_seconds": 1,
                    "lease_max_seconds": 10,
                    "max_attempts": 2,
                    "max_busy_deferrals": 2,
                    "busy_backoff_seconds": 0.01,
                    "supervisor_poll_seconds": 0.01,
                    "fallback_execution_seconds": {"ocr": 1, "llm": 1, "default": 1},
                },
                resume_workflow_id=None,
                load_workflow_fn=lambda _path: workflow,
                validate_workflow_inputs_fn=lambda _workflow, _inputs: None,
                discover_workers_fn=lambda task_type: workers_by_type[task_type],
                select_worker_fn=select_worker,
                execute_remote_task_fn=execute_remote,
                sha256_file=lambda _path: "unused",
                save_run_record_fn=lambda _record: str(project / "run.json"),
                get_registry_nodes_fn=lambda: registry_nodes,
            )
            store = ResilienceStore(project / "data" / "state" / "meshbrain.db")
            attempts = store.dump_table("attempts")
            accepted = [attempt for attempt in attempts if attempt["accepted"] == 1]
            ocr_accepted = [attempt for attempt in accepted if attempt["node_id"] != "windows-llm-01" or ":consolidate_documents" not in attempt["logical_task_id"]]
            self.assertEqual(len(accepted), 6)
            self.assertEqual({attempt["node_id"] for attempt in ocr_accepted if "ocr_doc_" in attempt["logical_task_id"]}, set(worker_ids))
            self.assertEqual(output["consolidated_result"], "Consolidated the five document OCR results.")
            self.assertTrue(all(f"OCR from {node_id}" in observed_llm_context["text"] for node_id in worker_ids))
            self.assertGreaterEqual(active["maximum"], 4)
            self.assertEqual(len([key for key in output if key.endswith("_text")]), 5)


if __name__ == "__main__":
    unittest.main()
