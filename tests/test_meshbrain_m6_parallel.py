import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path

from meshbrain_dag import order_ready_tasks_by_upward_rank
from meshbrain_resilience import ResilienceStore, run_resilient_workflow


class MeshBrainM6ParallelTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)

        self.workflow = {
            "workflow_name": "m6_parallel_vision_ocr_test",
            "workflow_version": "1.0",
            "inputs": {
                "image": {"type": "file", "required": True}
            },
            "tasks": [
                {
                    "id": "extract_text",
                    "type": "ocr",
                    "depends_on": [],
                    "input": {
                        "image": {"$ref": "workflow.inputs.image"}
                    },
                    "parameters": {},
                },
                {
                    "id": "classify_image",
                    "type": "vision",
                    "depends_on": [],
                    "input": {
                        "image": {"$ref": "workflow.inputs.image"}
                    },
                    "parameters": {},
                },
                {
                    "id": "summarize_text",
                    "type": "summarize",
                    "depends_on": ["extract_text", "classify_image"],
                    "input": {
                        "text": {
                            "$concat": [
                                "OCR:\n",
                                {
                                    "$truncate": {
                                        "value": {"$ref": "tasks.extract_text.output.text"},
                                        "max_chars": 40,
                                        "suffix": "…",
                                    }
                                },
                                "\nVISION:\n",
                                {"$ref": "tasks.classify_image.output.prediction_text"},
                            ]
                        }
                    },
                    "parameters": {},
                },
            ],
            "output": {
                "summary": {"$ref": "tasks.summarize_text.output.summary"}
            },
        }

        self.config = {
            "lease_factor": 1.0,
            "lease_min_seconds": 2.0,
            "lease_max_seconds": 5.0,
            "fallback_execution_seconds": {
                "ocr": 1.0,
                "vision": 1.0,
                "summarize": 1.0,
            },
            "max_attempts": 1,
            "max_busy_deferrals": 0,
            "busy_backoff_seconds": 0.0,
            "supervisor_poll_seconds": 0.01,
            "max_parallel_stages": 2,
            "admission": {
                "queue_capacity": 16,
                "poll_interval_seconds": 0.01,
                "default_queue_timeout_seconds": 10.0,
                "reservation_ttl_seconds": 5.0,
            },
        }

        self.nodes_by_type = {
            task_type: {
                "node_id": f"node-{task_type}",
                "base_url": f"http://node-{task_type}:5000",
                "incarnation": 1,
                "capabilities": {"max_concurrent_tasks": 1},
            }
            for task_type in ("ocr", "vision", "summarize")
        }

    def tearDown(self):
        self.temp_dir.cleanup()

    def _run(self, executor, config=None):
        def select(eligible, task_type, policy, workload_sha256=None):
            return eligible[0], {
                "policy": policy,
                "effective_policy": policy,
                "selected_worker": eligible[0]["node_id"],
                "reason": "M6 unit test selector",
            }

        return run_resilient_workflow(
            workflow_path=self.root / "workflow.json",
            supplied_inputs={"image": "test-image.png"},
            scheduler_policy="first",
            project_directory=self.root,
            resilience_config=config or self.config,
            resume_workflow_id=None,
            load_workflow_fn=lambda path: self.workflow,
            validate_workflow_inputs_fn=lambda workflow, inputs: None,
            discover_workers_fn=lambda task_type: [
                self.nodes_by_type[task_type]
            ],
            select_worker_fn=select,
            execute_remote_task_fn=executor,
            sha256_file=lambda path: "test-image-hash",
            save_run_record_fn=lambda record: (
                self.root / "runs" / f"{record['workflow_id']}.json"
            ),
        )

    @staticmethod
    def _worker_result(output, kwargs):
        return (
            {
                "output": output,
                "metrics": {"execution_time_ms": 25},
            },
            30.0,
            200,
            kwargs["attempt_id"],
        )

    def test_upward_rank_prioritizes_longer_remaining_path(self):
        workflow = {
            "tasks": [
                {"id": "short", "type": "short", "depends_on": []},
                {"id": "critical", "type": "medium", "depends_on": []},
                {"id": "tail", "type": "long", "depends_on": ["critical"]},
            ]
        }

        ordered = order_ready_tasks_by_upward_rank(
            workflow,
            ["short", "critical"],
            {"short": 1.0, "medium": 2.0, "long": 3.0},
        )

        self.assertEqual(ordered, ["critical", "short"])

    def test_independent_vision_and_ocr_stages_overlap_before_join(self):
        barrier = threading.Barrier(2)
        lock = threading.Lock()
        active = [0]
        peak = [0]
        joined_inputs = []

        def executor(worker, workflow_id, task, resolved_input, **kwargs):
            task_type = task["type"]

            if task_type in ("ocr", "vision"):
                with lock:
                    active[0] += 1
                    peak[0] = max(peak[0], active[0])

                try:
                    barrier.wait(timeout=3.0)
                    time.sleep(0.05)
                finally:
                    with lock:
                        active[0] -= 1

                if task_type == "ocr":
                    output = {"text": "recognized text"}
                else:
                    output = {"prediction_text": "1. cat (70.0%)"}
            else:
                joined_inputs.append(dict(resolved_input))
                output = {"summary": resolved_input["text"]}

            return self._worker_result(output, kwargs)

        result = self._run(executor)

        self.assertEqual(
            result,
            {"summary": "OCR:\nrecognized text\nVISION:\n1. cat (70.0%)"},
        )
        self.assertEqual(peak[0], 2)
        self.assertEqual(
            joined_inputs,
            [{"text": "OCR:\nrecognized text\nVISION:\n1. cat (70.0%)"}],
        )

        store = ResilienceStore(self.root / "data/state/meshbrain.db")
        stages = store.get_workflow_stages(
            store.dump_table("workflows")[0]["workflow_id"]
        )
        self.assertEqual(
            [stage["status"] for stage in stages],
            ["completed", "completed", "completed"],
        )

    def test_failed_branch_waits_for_sibling_and_blocks_join(self):
        calls = []

        def executor(worker, workflow_id, task, resolved_input, **kwargs):
            task_type = task["type"]
            calls.append(task_type)

            if task_type == "vision":
                raise RuntimeError("simulated vision failure")

            if task_type == "ocr":
                time.sleep(0.10)
                output = {"text": "recognized text"}
            else:
                output = {"summary": "must not execute"}

            return self._worker_result(output, kwargs)

        with self.assertRaisesRegex(RuntimeError, "Parallel ready-stage batch failed"):
            self._run(executor)

        self.assertNotIn("summarize", calls)

        store = ResilienceStore(self.root / "data/state/meshbrain.db")
        workflow_row = store.dump_table("workflows")[0]
        stages = store.get_workflow_stages(workflow_row["workflow_id"])
        statuses = {stage["stage_id"]: stage["status"] for stage in stages}

        self.assertEqual(workflow_row["status"], "partial")
        self.assertEqual(statuses["extract_text"], "completed")
        self.assertEqual(statuses["classify_image"], "failed")
        self.assertEqual(statuses["summarize_text"], "pending")

        connection = sqlite3.connect(self.root / "data/state/meshbrain.db")
        try:
            states = [
                row[0]
                for row in connection.execute(
                    "SELECT state FROM meshbrain_admission_requests"
                )
            ]
        finally:
            connection.close()

        self.assertTrue(states)
        self.assertTrue(all(state == "RELEASED" for state in states))


if __name__ == "__main__":
    unittest.main(verbosity=2)
