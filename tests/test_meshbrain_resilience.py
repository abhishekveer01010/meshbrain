import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from meshbrain_resilience import (
    ResilienceStore,
    calculate_lease_seconds,
    _p95,
)


class ResilienceStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.store = ResilienceStore(Path(self.temp_dir.name) / "meshbrain.db")
        self.workflow_id = "workflow-test"
        self.definition = {
            "workflow_name": "unit-test",
            "tasks": [
                {"id": "stage_one", "type": "ocr"},
                {"id": "stage_two", "type": "summarize"},
            ],
        }
        self.store.create_workflow(self.workflow_id, self.definition, {"image": "test.png"})

    def tearDown(self):
        self.temp_dir.cleanup()

    def create_attempt(self, attempt_id="attempt-1", stage="stage_one", attempt_no=1, node="node-a", decision=None):
        logical_id = f"{self.workflow_id}:{stage}"
        self.store.create_attempt(
            attempt_id,
            logical_id,
            attempt_no,
            node,
            None,
            10,
            decision=decision,
        )
        return logical_id

    def test_schema_creates_three_required_tables(self):
        for table in ("workflows", "stages", "attempts"):
            self.assertIsInstance(self.store.dump_table(table), list)

    def test_workflow_definition_and_inputs_persist(self):
        saved = self.store.get_workflow(self.workflow_id)
        self.assertEqual(saved["definition"]["workflow_name"], "unit-test")
        self.assertEqual(saved["inputs"], {"image": "test.png"})

    def test_one_stage_row_is_created_per_task(self):
        stages = self.store.get_workflow_stages(self.workflow_id)
        self.assertEqual(len(stages), 2)
        self.assertEqual({row["stage_id"] for row in stages}, {"stage_one", "stage_two"})

    def test_attempt_is_persisted_with_wire_id_and_node(self):
        self.create_attempt()
        row = self.store.dump_table("attempts")[0]
        self.assertEqual(row["attempt_id"], "attempt-1")
        self.assertEqual(row["node_id"], "node-a")
        self.assertEqual(row["status"], "dispatched")

    def test_scheduling_decision_is_persisted_with_attempt(self):
        decision = {"policy": "round-robin", "selected_worker": "node-a", "reason": "test"}
        self.create_attempt(decision=decision)
        row = self.store.dump_table("attempts")[0]
        self.assertEqual(json.loads(row["decision_json"]), decision)

    def test_first_valid_result_wins_and_is_checkpointed(self):
        logical_id = self.create_attempt()
        result = self.store.complete_attempt("attempt-1", logical_id, {"text": "hello"}, 100, 120)
        stage = self.store.get_stage(logical_id)
        self.assertTrue(result["accepted"])
        self.assertEqual(stage["status"], "completed")
        self.assertEqual(stage["winning_attempt_id"], "attempt-1")

    def test_duplicate_with_same_hash_is_suppressed_as_consistent(self):
        logical_id = self.create_attempt("attempt-1")
        self.create_attempt("attempt-2", attempt_no=2, node="node-b")
        self.store.complete_attempt("attempt-1", logical_id, {"text": "same"}, 100, 120)
        duplicate = self.store.complete_attempt("attempt-2", logical_id, {"text": "same"}, 110, 130)
        attempt = next(row for row in self.store.dump_table("attempts") if row["attempt_id"] == "attempt-2")
        self.assertFalse(duplicate["accepted"])
        self.assertEqual(duplicate["consistency"], "consistent")
        self.assertEqual(attempt["status"], "superseded")
        self.assertEqual(attempt["accepted"], 0)

    def test_duplicate_with_different_hash_is_suppressed_as_divergent(self):
        logical_id = self.create_attempt("attempt-1")
        self.create_attempt("attempt-2", attempt_no=2, node="node-b")
        self.store.complete_attempt("attempt-1", logical_id, {"text": "winner"}, 100, 120)
        duplicate = self.store.complete_attempt("attempt-2", logical_id, {"text": "late"}, 110, 130)
        self.assertFalse(duplicate["accepted"])
        self.assertEqual(duplicate["consistency"], "divergent")

    def test_failed_stage_rejects_late_result(self):
        logical_id = self.create_attempt()
        self.store.fail_stage(logical_id)
        result = self.store.complete_attempt("attempt-1", logical_id, {"text": "late"}, 100, 120)
        self.assertFalse(result["accepted"])
        self.assertEqual(self.store.get_stage(logical_id)["status"], "failed")

    def test_expired_attempt_status_is_persisted(self):
        self.create_attempt()
        self.store.mark_attempt("attempt-1", "expired", "LEASE_EXPIRED")
        row = self.store.dump_table("attempts")[0]
        self.assertEqual(row["status"], "expired")
        self.assertEqual(row["error_code"], "LEASE_EXPIRED")

    def test_busy_attempt_is_deferred_without_completing_stage(self):
        logical_id = self.create_attempt()
        self.store.mark_attempt("attempt-1", "deferred", "WORKER_BUSY")
        self.assertEqual(self.store.get_stage(logical_id)["status"], "pending")
        self.assertEqual(self.store.dump_table("attempts")[0]["status"], "deferred")

    def test_completed_outputs_are_available_for_resume(self):
        logical_id = self.create_attempt()
        self.store.complete_attempt("attempt-1", logical_id, {"text": "checkpoint"}, 100, 120)
        outputs = self.store.get_completed_outputs(self.workflow_id)
        self.assertEqual(outputs["stage_one"]["output"], {"text": "checkpoint"})

    def test_p95_and_lease_bounds(self):
        self.assertEqual(_p95([10, 20, 30, 40, 50]), 50.0)
        self.assertEqual(calculate_lease_seconds(10, 1, 1.5, 30, 600), 30)
        self.assertEqual(calculate_lease_seconds(10, 1, 1.5, 1, 2), 2)


class ResilientWorkflowIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.workflow = {
            "workflow_name": "image_to_summary_test",
            "workflow_version": "1.0",
            "tasks": [
                {"id": "extract_text", "type": "ocr", "depends_on": [],
                 "input": {"image": {"$ref": "workflow.inputs.image"}}, "parameters": {}},
                {"id": "summarize_text", "type": "summarize", "depends_on": ["extract_text"],
                 "input": {"text": {"$ref": "tasks.extract_text.output.text"}}, "parameters": {}},
            ],
            "output": {"summary": {"$ref": "tasks.summarize_text.output.summary"}},
        }
        self.config = {
            "lease_factor": 1.0,
            "lease_min_seconds": 1.0,
            "lease_max_seconds": 5.0,
            "fallback_execution_seconds": {"ocr": 1.0, "summarize": 1.0},
            "max_attempts": 3,
            "max_busy_deferrals": 3,
            "busy_backoff_seconds": 0.0,
            "supervisor_poll_seconds": 0.01,
        }
        self.nodes = [
            {"node_id": "node-a", "base_url": "http://node-a:5000", "incarnation": 1},
            {"node_id": "node-b", "base_url": "http://node-b:5000", "incarnation": 1},
        ]

    def tearDown(self):
        self.temp_dir.cleanup()

    def _run(self, executor, resume_id=None, config=None, calls=None):
        from meshbrain_resilience import run_resilient_workflow

        def select(eligible, task_type, policy, workload_sha256=None):
            return eligible[0], {
                "policy": policy,
                "effective_policy": policy,
                "selected_worker": eligible[0]["node_id"],
                "reason": "unit test selector",
            }

        return run_resilient_workflow(
            workflow_path=self.root / "workflow.json",
            supplied_inputs={"image": "test-image.png"},
            scheduler_policy="round-robin",
            project_directory=self.root,
            resilience_config=config or self.config,
            resume_workflow_id=resume_id,
            load_workflow_fn=lambda path: self.workflow,
            validate_workflow_inputs_fn=lambda workflow, inputs: None,
            discover_workers_fn=lambda task_type: self.nodes,
            select_worker_fn=select,
            execute_remote_task_fn=executor,
            sha256_file=lambda path: "image-hash",
            save_run_record_fn=lambda record: self.root / "runs" / f"{record['workflow_id']}.json",
        )

    def _successful_executor(self, worker, workflow_id, task, resolved_input, **kwargs):
        if task["type"] == "ocr":
            output = {"text": "recognized text"}
        else:
            output = {"summary": "test summary"}
        return (
            {"output": output, "metrics": {"execution_time_ms": 15}},
            18.0,
            200,
            kwargs["attempt_id"],
        )

    def test_opt_in_workflow_executes_both_stages_and_persists_outputs(self):
        result = self._run(self._successful_executor)
        self.assertEqual(result, {"summary": "test summary"})
        store = ResilienceStore(self.root / "data/state/meshbrain.db")
        workflow_rows = store.dump_table("workflows")
        workflow_id = workflow_rows[0]["workflow_id"]
        stages = store.get_workflow_stages(workflow_id)
        self.assertEqual([stage["status"] for stage in stages], ["completed", "completed"])
        self.assertEqual(json.loads(stages[0]["output_json"]), {"text": "recognized text"})
        self.assertEqual(json.loads(stages[1]["output_json"]), {"summary": "test summary"})

    def test_connection_failure_retries_on_an_alternate_node(self):
        selected = []

        def executor(worker, workflow_id, task, resolved_input, **kwargs):
            selected.append(worker["node_id"])
            if worker["node_id"] == "node-a":
                raise ConnectionError("worker disconnected")
            return self._successful_executor(worker, workflow_id, task, resolved_input, **kwargs)

        self._run(executor)
        self.assertEqual(selected[:2], ["node-a", "node-b"])

    def test_worker_busy_is_deferred_without_consuming_attempt_number(self):
        seen = {"count": 0}

        def executor(worker, workflow_id, task, resolved_input, **kwargs):
            if task["id"] == "extract_text" and seen["count"] == 0:
                seen["count"] += 1
                error = RuntimeError("WORKER_BUSY")
                error.status_code = 429
                raise error
            return self._successful_executor(worker, workflow_id, task, resolved_input, **kwargs)

        self._run(executor)
        store = ResilienceStore(self.root / "data/state/meshbrain.db")
        attempts = store.dump_table("attempts")
        ocr_attempts = [row for row in attempts if row["logical_task_id"].endswith(":extract_text")]
        self.assertEqual([row["status"] for row in ocr_attempts], ["deferred", "completed"])
        self.assertEqual({row["attempt_no"] for row in ocr_attempts}, {1})

    def test_expired_attempt_late_result_is_suppressed_after_retry_wins(self):
        config = dict(self.config)
        config.update({"lease_min_seconds": 0.05, "lease_max_seconds": 0.05})
        config["fallback_execution_seconds"] = {"ocr": 0.01, "summarize": 0.01}

        def executor(worker, workflow_id, task, resolved_input, **kwargs):
            if task["type"] == "ocr" and worker["node_id"] == "node-a":
                time.sleep(0.20)
                output = {"text": "late result"}
            elif task["type"] == "ocr":
                output = {"text": "winning result"}
            else:
                output = {"summary": "done"}
            return (
                {"output": output, "metrics": {"execution_time_ms": 10}},
                12.0,
                200,
                kwargs["attempt_id"],
            )

        self._run(executor, config=config)
        time.sleep(0.25)
        store = ResilienceStore(self.root / "data/state/meshbrain.db")
        workflow_id = store.dump_table("workflows")[0]["workflow_id"]
        stage = store.get_stage(f"{workflow_id}:extract_text")
        attempts = [row for row in store.dump_table("attempts") if row["logical_task_id"].endswith(":extract_text")]
        self.assertEqual(json.loads(stage["output_json"]), {"text": "winning result"})
        self.assertEqual(sum(row["accepted"] for row in attempts), 1)
        self.assertIn("superseded", [row["status"] for row in attempts])

    def test_resume_skips_a_completed_first_stage(self):
        store = ResilienceStore(self.root / "data/state/meshbrain.db")
        workflow_id = "workflow-resume"
        store.create_workflow(workflow_id, self.workflow, {"image": "test-image.png"})
        logical_id = f"{workflow_id}:extract_text"
        store.create_attempt("resume-attempt", logical_id, 1, "node-a", 1, 10)
        store.complete_attempt("resume-attempt", logical_id, {"text": "saved OCR"}, 10, 12)
        store.finish_workflow(workflow_id, "partial", "test interruption")
        executed = []

        def executor(worker, wf_id, task, resolved_input, **kwargs):
            executed.append(task["id"])
            return self._successful_executor(worker, wf_id, task, resolved_input, **kwargs)

        self._run(executor, resume_id=workflow_id)
        self.assertEqual(executed, ["summarize_text"])
        stages = store.get_workflow_stages(workflow_id)
        self.assertEqual([stage["status"] for stage in stages], ["completed", "completed"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
