import json
import tempfile
import unittest
from pathlib import Path

from tools.analyze_scheduler_calibration import (
    collect_calibration_rows,
    summarize_calibration,
)


class SchedulerCalibrationTests(unittest.TestCase):
    def test_collects_selected_candidate_and_actual_roundtrip(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            record = {
                "record_type": "workflow",
                "workflow_id": "wf-1",
                "scheduler_policy": "capability-aware",
                "task_records": [{
                    "task_id": "sum",
                    "task_type": "summarize",
                    "status": "completed",
                    "node_id": "node-a",
                    "client_roundtrip_ms": 1200,
                    "worker_metrics": {
                        "execution_time_ms": 1100,
                        "model_load_duration_ms": 250,
                    },
                    "scheduling_decision": {
                        "candidates": [{
                            "node_id": "node-a",
                            "model_id": "summary_model",
                            "runtime": "Ollama",
                            "model_loaded_state": False,
                            "model_warm_state": None,
                            "latency_prediction_ms": 1000,
                            "latency_source": "history_median",
                            "latency_sample_count": 5,
                        }]
                    },
                }],
            }
            (root / "wf.json").write_text(json.dumps(record), encoding="utf-8")
            rows, counts = collect_calibration_rows(root)
        self.assertEqual(counts["paired_predictions"], 1)
        self.assertEqual(rows[0]["model_id"], "summary_model")
        self.assertEqual(rows[0]["runtime"], "Ollama")
        self.assertFalse(rows[0]["model_loaded_state"])
        self.assertEqual(rows[0]["model_load_duration_ms"], 250.0)
        self.assertAlmostEqual(rows[0]["signed_error_percent"], -16.6666667)

    def test_reads_pinned_feasibility_candidate_list(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            record = {
                "record_type": "workflow",
                "task_records": [{
                    "task_type": "ocr", "status": "completed", "node_id": "node-a",
                    "client_roundtrip_ms": 500,
                    "scheduling_decision": {
                        "feasibility": {"candidates": [{
                            "node_id": "node-a", "model_id": None, "runtime": "Tesseract",
                            "latency_prediction_ms": 450,
                        }]}
                    },
                }],
            }
            (root / "wf.json").write_text(json.dumps(record), encoding="utf-8")
            rows, _ = collect_calibration_rows(root)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["runtime"], "Tesseract")

    def test_invalid_or_missing_prediction_is_not_paired(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            record = {
                "record_type": "workflow",
                "task_records": [{
                    "task_type": "ocr", "status": "completed", "node_id": "node-a",
                    "client_roundtrip_ms": 500,
                    "scheduling_decision": {"candidates": [{"node_id": "node-a", "latency_prediction_ms": 0}]},
                }],
            }
            (root / "wf.json").write_text(json.dumps(record), encoding="utf-8")
            rows, counts = collect_calibration_rows(root)
        self.assertEqual(rows, [])
        self.assertEqual(counts["completed_without_prediction"], 1)

    def test_groups_separate_loaded_and_unloaded_conditions(self):
        rows = [
            {"task_type": "summarize", "node_id": "node-a", "model_id": "m", "runtime": "Ollama",
             "model_loaded_state": False, "model_warm_state": None,
             "predicted_rtt_ms": 1000, "observed_rtt_ms": 1200, "signed_error_percent": -16.67},
            {"task_type": "summarize", "node_id": "node-a", "model_id": "m", "runtime": "Ollama",
             "model_loaded_state": True, "model_warm_state": None,
             "predicted_rtt_ms": 800, "observed_rtt_ms": 820, "signed_error_percent": -2.44},
        ]
        report = summarize_calibration(rows)
        self.assertEqual(len(report["groups"]), 2)
        self.assertTrue(all(item["calibration_status"] == "insufficient_samples" for item in report["groups"]))

    def test_reports_iqr_p95_and_deterministic_bootstrap_interval(self):
        rows = []
        for value in (10.0, 20.0, 30.0, 40.0, 50.0):
            rows.append({
                "task_type": "ocr", "node_id": "node-a", "model_id": None,
                "runtime": "Tesseract", "model_loaded_state": None,
                "model_warm_state": None, "predicted_rtt_ms": value,
                "observed_rtt_ms": value, "signed_error_percent": 0.0,
            })
        report_a = summarize_calibration(rows, 5)
        report_b = summarize_calibration(rows, 5)
        group = report_a["groups"][0]
        self.assertEqual(group["observed_rtt"]["median"], 30.0)
        self.assertEqual(group["observed_rtt"]["iqr"], 20.0)
        self.assertEqual(group["observed_rtt"]["p95"], 48.0)
        self.assertIsNotNone(group["observed_rtt"]["bootstrap_median_95ci"])
        self.assertEqual(
            group["observed_rtt"]["bootstrap_median_95ci"],
            report_b["groups"][0]["observed_rtt"]["bootstrap_median_95ci"],
        )

    def test_minimum_sample_count_must_be_positive(self):
        with self.assertRaises(ValueError):
            summarize_calibration([], 0)


if __name__ == "__main__":
    unittest.main()
