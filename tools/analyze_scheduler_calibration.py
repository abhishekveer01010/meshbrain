from __future__ import annotations

import argparse
import json
import math
import random
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any


MINIMUM_CALIBRATION_SAMPLES = 5


def _finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _selected_candidate(task_record: dict[str, Any], node_id: Any) -> dict[str, Any] | None:
    decision = task_record.get("scheduling_decision")
    if not isinstance(decision, dict):
        return None
    candidates = decision.get("candidates")
    if not isinstance(candidates, list):
        feasibility = decision.get("feasibility")
        candidates = feasibility.get("candidates") if isinstance(feasibility, dict) else None
    if not isinstance(candidates, list):
        return None
    return next(
        (item for item in candidates
         if isinstance(item, dict) and item.get("node_id") == node_id),
        None,
    )


def collect_calibration_rows(runs_directory: str | Path) -> tuple[list[dict[str, Any]], dict[str, int]]:
    root = Path(runs_directory)
    counts = {
        "json_files": 0,
        "workflow_records": 0,
        "completed_tasks": 0,
        "paired_predictions": 0,
        "completed_without_prediction": 0,
        "malformed_files": 0,
    }
    rows: list[dict[str, Any]] = []
    if not root.is_dir():
        return rows, counts

    files = sorted(root.glob("*.json"))
    counts["json_files"] = len(files)
    for path in files:
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            counts["malformed_files"] += 1
            continue
        if not isinstance(record, dict) or record.get("record_type") != "workflow":
            continue
        counts["workflow_records"] += 1
        tasks = record.get("task_records")
        if not isinstance(tasks, list):
            continue
        for task in tasks:
            if not isinstance(task, dict) or task.get("status") != "completed":
                continue
            counts["completed_tasks"] += 1
            node_id = task.get("node_id")
            candidate = _selected_candidate(task, node_id)
            predicted = candidate.get("latency_prediction_ms") if candidate else None
            observed = task.get("client_roundtrip_ms")
            if not _finite_number(predicted) or float(predicted) <= 0:
                counts["completed_without_prediction"] += 1
                continue
            if not _finite_number(observed) or float(observed) <= 0:
                counts["completed_without_prediction"] += 1
                continue

            metrics = task.get("worker_metrics")
            if not isinstance(metrics, dict):
                metrics = {}
            loaded = candidate.get("model_loaded_state")
            warm = candidate.get("model_warm_state")
            load_ms = metrics.get("model_load_duration_ms")
            if not _finite_number(load_ms) or float(load_ms) < 0:
                load_ms = None
            rows.append({
                "workflow_id": record.get("workflow_id"),
                "scheduler_policy": record.get("scheduler_policy"),
                "task_id": task.get("task_id"),
                "task_type": task.get("task_type"),
                "node_id": node_id,
                "model_id": candidate.get("model_id"),
                "runtime": candidate.get("runtime"),
                "model_loaded_state": loaded if isinstance(loaded, bool) else None,
                "model_warm_state": warm if isinstance(warm, bool) else None,
                "prediction_source": candidate.get("latency_source"),
                "history_sample_count": candidate.get("latency_sample_count"),
                "predicted_rtt_ms": float(predicted),
                "observed_rtt_ms": float(observed),
                "worker_execution_ms": (
                    float(metrics["execution_time_ms"])
                    if _finite_number(metrics.get("execution_time_ms")) else None
                ),
                "model_load_duration_ms": float(load_ms) if load_ms is not None else None,
                "signed_error_percent": (
                    (float(predicted) - float(observed)) / float(observed) * 100.0
                ),
            })
            counts["paired_predictions"] += 1

    return rows, counts


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(float(value) for value in values)
    position = (len(ordered) - 1) * fraction
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper:
        return ordered[lower]
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def _distribution(values: list[float], min_samples: int, seed: int) -> dict[str, Any]:
    if not values:
        return {
            "n": 0, "median": None, "iqr": None, "p95": None,
            "bootstrap_median_95ci": None,
        }
    median = float(statistics.median(values))
    q1 = _percentile(values, 0.25)
    q3 = _percentile(values, 0.75)
    ci = None
    if len(values) >= min_samples:
        rng = random.Random(seed)
        bootstrap_medians = []
        for _ in range(2000):
            sample = [rng.choice(values) for _ in range(len(values))]
            bootstrap_medians.append(float(statistics.median(sample)))
        ci = [
            round(float(_percentile(bootstrap_medians, 0.025)), 2),
            round(float(_percentile(bootstrap_medians, 0.975)), 2),
        ]
    return {
        "n": len(values),
        "median": round(median, 2),
        "iqr": round(float(q3 - q1), 2),
        "p95": round(float(_percentile(values, 0.95)), 2),
        "bootstrap_median_95ci": ci,
    }


def summarize_calibration(rows: list[dict[str, Any]], min_samples: int = MINIMUM_CALIBRATION_SAMPLES) -> dict[str, Any]:
    if not isinstance(min_samples, int) or isinstance(min_samples, bool) or min_samples < 1:
        raise ValueError("min_samples must be a positive integer")
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        key = (
            row.get("task_type"), row.get("node_id"), row.get("model_id"),
            row.get("runtime"), row.get("model_loaded_state"),
            row.get("model_warm_state"),
        )
        groups[key].append(row)

    summaries = []
    for key, group in sorted(groups.items(), key=lambda item: tuple(str(v) for v in item[0])):
        predicted = [float(row["predicted_rtt_ms"]) for row in group]
        observed = [float(row["observed_rtt_ms"]) for row in group]
        signed = [float(row["signed_error_percent"]) for row in group]
        absolute_errors = [abs(p - o) for p, o in zip(predicted, observed)]
        absolute_percent = [abs(value) for value in signed]
        load_values = [
            float(row["model_load_duration_ms"])
            for row in group if _finite_number(row.get("model_load_duration_ms"))
        ]
        n = len(group)
        worker_values = [
            float(row["worker_execution_ms"])
            for row in group if _finite_number(row.get("worker_execution_ms"))
        ]
        summaries.append({
            "key": {
                "task_type": key[0],
                "node_id": key[1],
                "model_id": key[2],
                "runtime": key[3],
                "model_loaded_state": key[4],
                "model_warm_state": key[5],
            },
            "n": n,
            "predicted_rtt": _distribution(predicted, min_samples, 20261124),
            "observed_rtt": _distribution(observed, min_samples, 20261125),
            "worker_execution": _distribution(worker_values, min_samples, 20261126),
            "mae_ms": round(statistics.mean(absolute_errors), 2),
            "median_absolute_percentage_error": round(statistics.median(absolute_percent), 2),
            "median_signed_error_percent": round(statistics.median(signed), 2),
            "model_load_sample_count": len(load_values),
            "model_load_duration": _distribution(load_values, min_samples, 20261127),
            "calibration_status": "ready_for_review" if n >= min_samples else "insufficient_samples",
        })

    return {
        "schema_version": "1.0",
        "minimum_samples_per_group": min_samples,
        "paired_sample_count": len(rows),
        "groups": summaries,
        "interpretation": (
            "Descriptive audit only. Do not change scheduler parameters from a group "
            "below the minimum sample count; collect controlled repeated trials first."
        ),
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Read-only calibration analysis of MeshBrain workflow run records."
    )
    parser.add_argument("--runs-dir", default="runs", help="Workflow run-record directory (default: runs)")
    parser.add_argument("--min-samples", type=int, default=MINIMUM_CALIBRATION_SAMPLES)
    args = parser.parse_args()
    try:
        rows, counts = collect_calibration_rows(args.runs_dir)
        report = summarize_calibration(rows, args.min_samples)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    report["inventory"] = counts
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
