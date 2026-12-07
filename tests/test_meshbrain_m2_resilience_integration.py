import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from meshbrain_resilience import ResilienceStore, run_resilient_workflow


class MembershipStoreFenceTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.store = ResilienceStore(self.root / "meshbrain.db")
        self.workflow_id = "workflow-membership-test"
        self.workflow = {
            "workflow_name": "membership_test",
            "tasks": [{"id": "extract_text", "type": "ocr"}],
            "output": {"text": {"$ref": "tasks.extract_text.output.text"}},
        }
        self.store.create_workflow(self.workflow_id, self.workflow, {"image": "test.png"})
        self.logical_id = f"{self.workflow_id}:extract_text"

    def tearDown(self):
        self.temp_dir.cleanup()

    def _attempt(self, attempt_id="attempt-a"):
        self.store.create_attempt(
            attempt_id,
            self.logical_id,
            1,
            "node-a",
            "epoch-a:node-a:1",
            10,
        )

    def test_membership_fence_rejects_result_even_when_stage_is_pending(self):
        self._attempt()
        self.assertTrue(self.store.fence_attempt("attempt-a", "INCARNATION_CHANGED"))

        persisted = self.store.complete_attempt(
            "attempt-a", self.logical_id, {"text": "stale"}, 10, 12
        )

        self.assertFalse(persisted["accepted"])
        self.assertEqual(persisted["consistency"], "stale_membership")
        self.assertEqual(self.store.get_stage(self.logical_id)["status"], "pending")
        attempt = self.store.dump_table("attempts")[0]
        self.assertEqual(attempt["status"], "expired")
        self.assertEqual(attempt["error_code"], "INCARNATION_CHANGED")
        self.assertEqual(attempt["accepted"], 0)

    def test_same_incarnation_late_result_after_lease_expiry_remains_allowed(self):
        self._attempt()
        self.store.mark_attempt("attempt-a", "expired", "LEASE_EXPIRED")

        persisted = self.store.complete_attempt(
            "attempt-a", self.logical_id, {"text": "late but same incarnation"}, 10, 12
        )

        self.assertTrue(persisted["accepted"])
        self.assertEqual(self.store.get_stage(self.logical_id)["status"], "completed")

    def test_attempt_schema_has_additive_worker_metrics_column(self):
        with self.store._db() as connection:
            columns = {
                row["name"]
                for row in connection.execute("PRAGMA table_info(attempts)").fetchall()
            }
        self.assertEqual(
            columns,
            {
                "attempt_id", "logical_task_id", "attempt_no", "node_id",
                "node_incarnation", "status", "lease_expires_at", "dispatched_at",
                "finished_at", "error_code", "result_sha256", "accepted",
                "execution_ms", "roundtrip_ms", "consistency", "decision_json",
                "worker_metrics_json",
            },
        )


class MembershipAwareWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.workflow = {
            "workflow_name": "membership_recovery_test",
            "workflow_version": "1.0",
            "tasks": [
                {
                    "id": "extract_text",
                    "type": "ocr",
                    "depends_on": [],
                    "input": {"image": {"$ref": "workflow.inputs.image"}},
                    "parameters": {},
                }
            ],
            "output": {"text": {"$ref": "tasks.extract_text.output.text"}},
        }
        self.config = {
            "lease_factor": 1.0,
            "lease_min_seconds": 2.0,
            "lease_max_seconds": 3.0,
            "fallback_execution_seconds": {"ocr": 2.0},
            "max_attempts": 3,
            "max_busy_deferrals": 1,
            "busy_backoff_seconds": 0.0,
            "supervisor_poll_seconds": 0.005,
            "membership_poll_seconds": 0.01,
        }
        self.lock = threading.RLock()
        self.registry = [
            {
                "node_id": "node-a",
                "base_url": "http://node-a:5000",
                "tasks": ["ocr"],
                "status": "online",
                "incarnation": "epoch-a:node-a:1",
            },
            {
                "node_id": "node-b",
                "base_url": "http://node-b:5000",
                "tasks": ["ocr"],
                "status": "online",
                "incarnation": "epoch-a:node-b:1",
            },
        ]

    def tearDown(self):
        self.temp_dir.cleanup()

    def _snapshot(self):
        with self.lock:
            return [dict(node) for node in self.registry]

    def _discover(self, task_type):
        return [
            node for node in self._snapshot()
            if node["status"] == "online" and task_type in node["tasks"]
        ]

    @staticmethod
    def _select(eligible, task_type, policy, workload_sha256=None):
        selected = eligible[0]
        return selected, {
            "policy": policy,
            "effective_policy": policy,
            "selected_worker": selected["node_id"],
            "reason": "membership integration test",
        }

    def _run(self, executor):
        return run_resilient_workflow(
            workflow_path=self.root / "workflow.json",
            supplied_inputs={"image": "test.png"},
            scheduler_policy="first",
            project_directory=self.root,
            resilience_config=self.config,
            resume_workflow_id=None,
            load_workflow_fn=lambda path: self.workflow,
            validate_workflow_inputs_fn=lambda workflow, inputs: None,
            discover_workers_fn=self._discover,
            select_worker_fn=self._select,
            execute_remote_task_fn=executor,
            sha256_file=lambda path: "image-hash",
            save_run_record_fn=lambda record: self.root / "runs" / f"{record['workflow_id']}.json",
            get_registry_nodes_fn=self._snapshot,
        )

    @staticmethod
    def _result(text):
        return (
            {"output": {"text": text}, "metrics": {"execution_time_ms": 12}},
            15.0,
            200,
            "wire-task-id",
        )

    def _assert_transition_fences_and_reassigns(self, transition, expected_code):
        worker_a_started = threading.Event()
        release_a = threading.Event()
        result_holder = {}
        error_holder = {}

        def executor(worker, workflow_id, task, resolved_input, **kwargs):
            if worker["node_id"] == "node-a":
                worker_a_started.set()
                if not release_a.wait(3):
                    raise TimeoutError("test did not release delayed node-a attempt")
                return self._result("stale node-a result")
            return self._result("node-b winner")

        def run_target():
            try:
                result_holder["value"] = self._run(executor)
            except Exception as error:
                error_holder["error"] = error

        run_thread = threading.Thread(target=run_target, daemon=True)
        run_thread.start()
        self.assertTrue(worker_a_started.wait(2), "node-a attempt was not dispatched")

        with self.lock:
            node_a = next(node for node in self.registry if node["node_id"] == "node-a")
            transition(node_a)

        run_thread.join(3)
        try:
            self.assertFalse(run_thread.is_alive(), "workflow did not reassign and complete")
            self.assertNotIn("error", error_holder)
            self.assertEqual(result_holder.get("value"), {"text": "node-b winner"})
        finally:
            release_a.set()

        time.sleep(0.1)
        store = ResilienceStore(self.root / "data" / "state" / "meshbrain.db")
        workflow_id = store.dump_table("workflows")[0]["workflow_id"]
        stage = store.get_stage(f"{workflow_id}:extract_text")
        attempts = store.dump_table("attempts")
        attempt_a = next(row for row in attempts if row["node_id"] == "node-a")
        attempt_b = next(row for row in attempts if row["node_id"] == "node-b")

        self.assertEqual(stage["status"], "completed")
        self.assertEqual(json.loads(stage["output_json"]), {"text": "node-b winner"})
        self.assertEqual(attempt_a["node_incarnation"], "epoch-a:node-a:1")
        self.assertEqual(attempt_a["status"], "expired")
        self.assertEqual(attempt_a["error_code"], expected_code)
        self.assertEqual(attempt_a["accepted"], 0)
        self.assertEqual(attempt_b["status"], "completed")
        self.assertEqual(attempt_b["accepted"], 1)
        self.assertEqual(sum(row["accepted"] for row in attempts), 1)

    def test_suspect_node_expires_attempt_and_reassigns(self):
        self._assert_transition_fences_and_reassigns(
            lambda node: node.update({"status": "suspect"}),
            "NODE_SUSPECT",
        )

    def test_offline_node_expires_attempt_and_reassigns(self):
        self._assert_transition_fences_and_reassigns(
            lambda node: node.update({"status": "offline"}),
            "NODE_OFFLINE",
        )

    def test_capability_withdrawal_expires_attempt_and_reassigns(self):
        self._assert_transition_fences_and_reassigns(
            lambda node: node.update({"tasks": []}),
            "CAPABILITY_WITHDRAWN",
        )

    def test_new_incarnation_fences_old_attempt_and_suppresses_late_result(self):
        self._assert_transition_fences_and_reassigns(
            lambda node: node.update({"incarnation": "epoch-a:node-a:2", "status": "online"}),
            "INCARNATION_CHANGED",
        )

    def test_busy_response_from_suspect_node_is_fenced_not_deferred(self):
        def executor(worker, workflow_id, task, resolved_input, **kwargs):
            if worker["node_id"] == "node-a":
                with self.lock:
                    node_a = next(node for node in self.registry if node["node_id"] == "node-a")
                    node_a["status"] = "suspect"
                error = RuntimeError("WORKER_BUSY")
                error.status_code = 429
                raise error
            return self._result("node-b winner")

        self.assertEqual(self._run(executor), {"text": "node-b winner"})
        store = ResilienceStore(self.root / "data" / "state" / "meshbrain.db")
        attempts = store.dump_table("attempts")
        attempt_a = next(row for row in attempts if row["node_id"] == "node-a")
        attempt_b = next(row for row in attempts if row["node_id"] == "node-b")
        self.assertEqual(attempt_a["status"], "expired")
        self.assertEqual(attempt_a["error_code"], "NODE_SUSPECT")
        self.assertEqual(attempt_a["attempt_no"], 1)
        self.assertEqual(attempt_b["status"], "completed")
        self.assertEqual(attempt_b["accepted"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
