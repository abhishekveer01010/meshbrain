import inspect
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path

from meshbrain_admission import AdmissionRejected, SQLiteAdmissionController
from meshbrain_resilience import _execute_stage


class FakeStore:
    def __init__(self):
        self.stage = {"status": "pending"}
        self.attempts = {}
        self.failed = False

    def get_excluded_nodes(self, logical_task_id):
        return {
            item["node_id"]
            for item in self.attempts.values()
            if item["status"] in {"completed", "failed", "expired", "superseded"}
        }

    def count_consumed_attempts(self, logical_task_id):
        return sum(
            item["status"] in {"dispatched", "completed", "failed", "expired", "superseded"}
            for item in self.attempts.values()
        )

    def get_stage(self, logical_task_id):
        return dict(self.stage)

    def performance_history(self, task_type, node_id):
        return [], []

    def create_attempt(self, attempt_id, logical_task_id, attempt_no, node_id, incarnation, lease, decision=None):
        self.attempts[attempt_id] = {"node_id": node_id, "status": "dispatched", "lease": lease}

    def mark_attempt(self, attempt_id, status, error_code=None):
        if attempt_id in self.attempts:
            self.attempts[attempt_id]["status"] = status
            self.attempts[attempt_id]["error_code"] = error_code

    def fence_attempt(self, attempt_id, error_code):
        self.mark_attempt(attempt_id, "superseded", error_code)

    def complete_attempt(self, attempt_id, logical_task_id, output, execution_ms, roundtrip_ms, worker_metrics=None):
        attempt = self.attempts[attempt_id]
        if attempt["status"] != "dispatched":
            return {"accepted": False, "consistency": "late_result"}
        attempt["status"] = "completed"
        self.stage = {"status": "completed", "output_json": json.dumps(output)}
        return {"accepted": True, "consistency": "consistent"}

    def fail_stage(self, logical_task_id):
        self.failed = True
        if self.stage["status"] != "completed":
            self.stage["status"] = "failed"


class MeshBrainM5IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database_path = Path(self.temp_dir.name) / "m5-integration.db"
        self.controller = SQLiteAdmissionController(
            self.database_path,
            queue_capacity=4,
            aging_interval_seconds=0.05,
            poll_interval_seconds=0.01,
            default_queue_timeout_seconds=2.0,
            reservation_ttl_seconds=0.2,
        )
        self.resilience_config = {
            "max_attempts": 2,
            "max_busy_deferrals": 2,
            "busy_backoff_seconds": 0.01,
            "supervisor_poll_seconds": 0.01,
            "fallback_execution_seconds": {"default": 2.0},
            "lease_factor": 1.0,
            "lease_min_seconds": 2.0,
            "lease_max_seconds": 2.0,
        }
        self.admission_config = {
            "default_queue_timeout_seconds": 2.0,
            "reservation_ttl_seconds": 0.2,
            "reservation_lease_buffer_seconds": 0.0,
            "reservation_renew_interval_seconds": 0.05,
        }

    def tearDown(self):
        self.temp_dir.cleanup()

    def _run_stage(self, task_id, store, execute, admission_controller=None, limit=1, resilience_config=None, admission_config=None):
        selected = {
            "node_id": "worker-a",
            "incarnation": "inc-1",
            "capabilities": {"max_concurrent_tasks": limit},
        }
        kwargs = {
            "workflow_id": f"wf-{task_id}",
            "task": {"id": task_id, "type": "summarize", "priority": 0},
            "resolved_input": {"text": "hello"},
            "scheduler_policy": "capability-aware",
            "store": store,
            "resilience_config": resilience_config or self.resilience_config,
            "discover_workers_fn": lambda task_type: [selected],
            "select_worker_fn": lambda eligible, task_type, policy, **extra: (selected, {"policy": policy}),
            "execute_remote_task_fn": execute,
            "sha256_file": lambda path: "unused",
            "admission_controller": admission_controller or self.controller,
            "admission_config": admission_config or self.admission_config,
        }
        if "get_registry_nodes_fn" in inspect.signature(_execute_stage).parameters:
            kwargs["get_registry_nodes_fn"] = None
        return _execute_stage(**kwargs)

    def _wait_for_no_reservations(self, controller, timeout=2.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if controller.snapshot()["active_reservations"] == {}:
                return
            time.sleep(0.01)
        self.assertEqual(controller.snapshot()["active_reservations"], {})

    def test_slot_is_held_during_remote_execution_and_released_after_return(self):
        store = FakeStore()
        remote_started = threading.Event()
        allow_remote_finish = threading.Event()
        result_holder = {}

        def execute(*args, **kwargs):
            remote_started.set()
            allow_remote_finish.wait(2)
            return ({"output": {"ok": True}, "metrics": {"execution_time_ms": 10}}, 12.0, 200, "wire-1")

        thread = threading.Thread(
            target=lambda: result_holder.setdefault("result", self._run_stage("slot-hold", store, execute)),
            daemon=True,
        )
        thread.start()
        self.assertTrue(remote_started.wait(1))
        self.assertEqual(self.controller.snapshot()["active_reservations"], {"worker-a": 1})

        with self.assertRaises(AdmissionRejected) as caught:
            self.controller.acquire(
                "worker-a", 1, request_id="blocked-probe", wait_timeout_seconds=0.1
            )
        # The probe is allowed to wait in the bounded queue; it times out, not overbooks.
        self.assertEqual(caught.exception.error_code, "ADMISSION_DEADLINE_EXCEEDED")
        allow_remote_finish.set()
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result_holder["result"], {"ok": True})
        self._wait_for_no_reservations(self.controller)

    def test_nested_manifest_limit_caps_simultaneous_dispatches(self):
        release = [threading.Event() for _ in range(3)]
        started = [threading.Event() for _ in range(3)]
        stores = [FakeStore() for _ in range(3)]
        active_lock = threading.Lock()
        active = 0
        maximum_active = 0
        errors = []

        def make_execute(index):
            def execute(*args, **kwargs):
                nonlocal active, maximum_active
                with active_lock:
                    active += 1
                    maximum_active = max(maximum_active, active)
                started[index].set()
                release[index].wait(3)
                with active_lock:
                    active -= 1
                return ({"output": {"index": index}, "metrics": {"execution_time_ms": 10}}, 12.0, 200, f"wire-{index}")
            return execute

        def run(index):
            try:
                self._run_stage(
                    f"parallel-{index}", stores[index], make_execute(index),
                    admission_controller=self.controller, limit=2,
                )
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=run, args=(index,), daemon=True) for index in range(3)]
        threads[0].start()
        threads[1].start()
        self.assertTrue(started[0].wait(1))
        self.assertTrue(started[1].wait(1))
        threads[2].start()
        time.sleep(0.15)
        self.assertFalse(started[2].is_set(), "third dispatch exceeded manifest concurrency limit")
        self.assertEqual(maximum_active, 2)

        release[0].set()
        self.assertTrue(started[2].wait(1))
        release[1].set()
        release[2].set()
        for thread in threads:
            thread.join(3)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertLessEqual(maximum_active, 2)
        self._wait_for_no_reservations(self.controller)

    def test_queue_full_rejects_before_attempt_is_persisted(self):
        controller = SQLiteAdmissionController(
            self.database_path,
            queue_capacity=0,
            poll_interval_seconds=0.01,
            default_queue_timeout_seconds=1.0,
            reservation_ttl_seconds=2.0,
        )
        blocker = controller.acquire("worker-a", 1)
        store = FakeStore()
        try:
            with self.assertRaises(AdmissionRejected) as caught:
                self._run_stage("overload", store, lambda *args, **kwargs: None, controller, 1)
            self.assertEqual(caught.exception.error_code, "ADMISSION_QUEUE_FULL")
            self.assertEqual(caught.exception.status_code, 429)
            self.assertEqual(store.attempts, {})
        finally:
            blocker.release()

    def test_dispatch_reservation_survives_supervisor_lease_expiry_until_thread_exits(self):
        controller = SQLiteAdmissionController(
            self.database_path,
            queue_capacity=2,
            poll_interval_seconds=0.01,
            default_queue_timeout_seconds=1.0,
            reservation_ttl_seconds=0.15,
        )
        store = FakeStore()
        remote_started = threading.Event()
        allow_remote_finish = threading.Event()
        short_lease_config = dict(self.resilience_config)
        short_lease_config.update({"lease_min_seconds": 0.05, "lease_max_seconds": 0.05})
        short_lease_config["fallback_execution_seconds"] = {"default": 0.01}
        admission_config = dict(self.admission_config)
        admission_config.update({"reservation_ttl_seconds": 0.15, "reservation_lease_buffer_seconds": 0.0, "reservation_renew_interval_seconds": 0.03})

        def execute(*args, **kwargs):
            remote_started.set()
            allow_remote_finish.wait(2)
            return ({"output": {"late": True}, "metrics": {"execution_time_ms": 100}}, 100.0, 200, "wire-late")

        with self.assertRaises(RuntimeError):
            self._run_stage(
                "lease-expiry", store, execute, controller, 1,
                resilience_config=short_lease_config,
                admission_config=admission_config,
            )
        self.assertTrue(remote_started.is_set())
        time.sleep(0.22)
        self.assertEqual(
            controller.snapshot()["active_reservations"],
            {"worker-a": 1},
            "reservation was released/expired while the remote dispatch thread was still active",
        )
        allow_remote_finish.set()
        deadline = time.time() + 2
        while controller.snapshot()["active_reservations"] and time.time() < deadline:
            time.sleep(0.02)
        self.assertEqual(controller.snapshot()["active_reservations"], {})


if __name__ == "__main__":
    unittest.main(verbosity=2)
