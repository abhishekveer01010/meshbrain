import json
import sqlite3
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

from meshbrain_resilience import ResilienceStore


@contextmanager
def _closed_sqlite_connection(database_path):
    """Commit successful test operations and always release the Windows file handle."""
    connection = sqlite3.connect(database_path)
    try:
        yield connection
        connection.commit()
    finally:
        connection.close()


class WorkerMetricsPersistenceTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory(prefix="meshbrain-worker-metrics-")
        self.database = Path(self.temp_dir.name) / "meshbrain.db"
        self.store = ResilienceStore(self.database)

    def tearDown(self):
        self.temp_dir.cleanup()

    def _create_dispatched_attempt(self):
        workflow_id = "workflow-metrics-test"
        logical_task_id = workflow_id + ":answer"
        self.store.create_workflow(workflow_id, {
            "workflow_version": "1.0",
            "workflow_name": "test",
            "tasks": [{"id": "answer", "type": "llm", "depends_on": []}],
        }, {})
        self.store.mark_stage_running(logical_task_id)
        self.store.create_attempt(
            "attempt-metrics-test", logical_task_id, 1, "windows-llm-01", "incarnation-1", 120
        )
        return workflow_id, logical_task_id

    def test_worker_metrics_are_persisted_with_accepted_output(self):
        _, logical_task_id = self._create_dispatched_attempt()
        metrics = {
            "execution_time_ms": 1234.5,
            "finish_reason": "length",
            "output_truncated": True,
            "generated_tokens": 512,
        }
        result = self.store.complete_attempt(
            "attempt-metrics-test", logical_task_id, {"text": "partial output"}, 1234.5, 1300.0,
            worker_metrics=metrics,
        )
        self.assertTrue(result["accepted"])
        with _closed_sqlite_connection(self.database) as conn:
            row = conn.execute(
                "SELECT status,accepted,worker_metrics_json FROM attempts WHERE attempt_id=?",
                ("attempt-metrics-test",),
            ).fetchone()
        self.assertEqual(row[0], "completed")
        self.assertEqual(row[1], 1)
        self.assertEqual(json.loads(row[2]), metrics)

    def test_old_call_signature_remains_compatible_without_worker_metrics(self):
        _, logical_task_id = self._create_dispatched_attempt()
        result = self.store.complete_attempt(
            "attempt-metrics-test", logical_task_id, {"text": "complete"}, 100.0, 110.0
        )
        self.assertTrue(result["accepted"])
        with _closed_sqlite_connection(self.database) as conn:
            row = conn.execute(
                "SELECT worker_metrics_json FROM attempts WHERE attempt_id=?",
                ("attempt-metrics-test",),
            ).fetchone()
        self.assertIsNone(row[0])

    def test_schema_upgrade_adds_worker_metrics_to_existing_attempt_table(self):
        old_db = Path(self.temp_dir.name) / "legacy.db"
        with _closed_sqlite_connection(old_db) as conn:
            conn.execute("""CREATE TABLE attempts (
                attempt_id TEXT PRIMARY KEY, logical_task_id TEXT NOT NULL, attempt_no INTEGER NOT NULL,
                node_id TEXT NOT NULL, node_incarnation TEXT, status TEXT NOT NULL,
                lease_expires_at TEXT NOT NULL, dispatched_at TEXT NOT NULL, finished_at TEXT,
                error_code TEXT, result_sha256 TEXT, accepted INTEGER NOT NULL DEFAULT 0,
                execution_ms REAL, roundtrip_ms REAL, consistency TEXT, decision_json TEXT
            )""")
        ResilienceStore(old_db)
        with _closed_sqlite_connection(old_db) as conn:
            columns = {row[1] for row in conn.execute("PRAGMA table_info(attempts)")}
        self.assertIn("worker_metrics_json", columns)


if __name__ == "__main__":
    unittest.main()
