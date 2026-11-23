"""Runtime adapters for the pure M4 capability-aware scheduler.

This module loads policy/placement documents and historical workflow records,
then delegates all placement decisions to meshbrain_scheduler. It does not
perform network requests or mutate the coordinator registry.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from meshbrain_scheduler import (
    PinnedPlacementError,
    SchedulerError,
    decide,
    resolve_pinned_worker,
    validate_placement,
    validate_policy,
)


M4_SCHEDULERS = ("capability-aware", "pinned")
DEFAULT_POLICY_PATH = Path("config") / "policies" / "balanced.json"


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def resolve_project_path(project_directory: str | Path, value: str | Path) -> Path:
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = Path(project_directory) / path
    return path.resolve()


def load_policy_document(
    project_directory: str | Path,
    policy_path: str | Path | None = None,
) -> tuple[dict[str, Any], Path, str]:
    selected = policy_path if policy_path is not None else DEFAULT_POLICY_PATH
    path = resolve_project_path(project_directory, selected)
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except OSError as error:
        raise SchedulerError(f"Could not read scheduler policy '{path}': {error}") from error
    except json.JSONDecodeError as error:
        raise SchedulerError(f"Scheduler policy '{path}' is not valid JSON: {error}") from error
    return validate_policy(document), path, _sha256(path)


def load_placement_document(
    project_directory: str | Path,
    placement_path: str | Path,
) -> tuple[dict[str, Any], Path, str]:
    path = resolve_project_path(project_directory, placement_path)
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except OSError as error:
        raise SchedulerError(f"Could not read placement file '{path}': {error}") from error
    except json.JSONDecodeError as error:
        raise SchedulerError(f"Placement file '{path}' is not valid JSON: {error}") from error
    return validate_placement(document), path, _sha256(path)


def _finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _parse_timestamp(value: Any) -> float | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def history_sample_from_task_record(task_record: Any) -> dict[str, Any] | None:
    """Convert one completed/failed engine task record into M4 history."""
    if not isinstance(task_record, dict):
        return None
    node_id = task_record.get("node_id")
    task_type = task_record.get("task_type")
    status = task_record.get("status")
    if not isinstance(node_id, str) or not node_id.strip():
        return None
    if not isinstance(task_type, str) or not task_type.strip():
        return None
    if status not in ("completed", "failed"):
        return None
    error_text = task_record.get("error")
    if status == "failed" and (
        task_record.get("http_status") == 429
        or (isinstance(error_text, str) and "WORKER_BUSY" in error_text)
    ):
        # Admission pressure is not evidence that the worker is unreliable.
        return None

    sample: dict[str, Any] = {
        "node_id": node_id,
        "task_type": task_type,
        "status": status,
    }

    if status == "completed":
        latency = task_record.get("client_roundtrip_ms")
        if _finite_number(latency) and float(latency) > 0:
            sample["latency_ms"] = float(latency)

        metrics = task_record.get("worker_metrics")
        if isinstance(metrics, dict):
            busy_time = metrics.get("execution_time_ms")
            if _finite_number(busy_time) and float(busy_time) > 0:
                sample["busy_time_ms"] = float(busy_time)

        network_bytes = task_record.get("network_bytes")
        if _finite_number(network_bytes) and float(network_bytes) >= 0:
            sample["network_bytes"] = float(network_bytes)

    decision = task_record.get("scheduling_decision")
    selected_candidate = None
    if isinstance(decision, dict):
        selected_model = decision.get("selected_model_id")
        if isinstance(selected_model, str) and selected_model:
            sample["model_id"] = selected_model

        candidates = decision.get("candidates")
        if not isinstance(candidates, list):
            feasibility = decision.get("feasibility")
            candidates = feasibility.get("candidates") if isinstance(feasibility, dict) else None
        if isinstance(candidates, list):
            selected_candidate = next(
                (candidate for candidate in candidates
                 if isinstance(candidate, dict) and candidate.get("node_id") == node_id),
                None,
            )
            if isinstance(selected_candidate, dict):
                model_id = selected_candidate.get("model_id")
                runtime = selected_candidate.get("runtime")
                if isinstance(model_id, str) and model_id:
                    sample["model_id"] = model_id
                if isinstance(runtime, str) and runtime:
                    sample["runtime"] = runtime

                loaded = selected_candidate.get("model_loaded_state")
                warm = selected_candidate.get("model_warm_state")
                if isinstance(loaded, bool):
                    sample["model_loaded_state"] = loaded
                if isinstance(warm, bool):
                    sample["model_warm_state"] = warm

    # Preserve runtime-reported model timing as separate observations. These
    # diagnostics are not silently folded into worker execution or HTTP RTT.
    metrics = task_record.get("worker_metrics")
    if isinstance(metrics, dict):
        for field in (
            "model_load_duration_ms",
            "generation_duration_ms",
            "prompt_evaluation_duration_ms",
            "generated_tokens",
            "prompt_tokens",
        ):
            value = metrics.get(field)
            if _finite_number(value) and float(value) >= 0:
                sample[field] = float(value)

    finished_at = task_record.get("finished_at")
    if isinstance(finished_at, str) and _parse_timestamp(finished_at) is not None:
        sample["finished_at"] = finished_at

    return sample


def load_scheduler_history(runs_directory: str | Path, limit: int = 5000) -> list[dict[str, Any]]:
    """Load workflow task samples oldest-to-newest; malformed records are skipped."""
    runs_path = Path(runs_directory)
    if not runs_path.is_dir():
        return []
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise SchedulerError("history limit must be a positive integer")

    collected: list[tuple[float, int, dict[str, Any]]] = []
    ordinal = 0
    for record_path in runs_path.glob("*.json"):
        try:
            record = json.loads(record_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(record, dict) or record.get("record_type") != "workflow":
            continue
        task_records = record.get("task_records")
        if not isinstance(task_records, list):
            continue
        try:
            file_time = record_path.stat().st_mtime
        except OSError:
            file_time = 0.0
        for task_record in task_records:
            sample = history_sample_from_task_record(task_record)
            if sample is None:
                continue
            timestamp = _parse_timestamp(task_record.get("finished_at"))
            if timestamp is None:
                timestamp = file_time
            collected.append((timestamp, ordinal, sample))
            ordinal += 1

    collected.sort(key=lambda item: (item[0], item[1]))
    return [sample for _, _, sample in collected[-limit:]]


def measure_http_payload_bytes(response: Any) -> dict[str, int | None]:
    """Measure HTTP body bytes only; excludes headers and lower-layer overhead."""
    request = getattr(response, "request", None)
    request_body = getattr(request, "body", None)
    if isinstance(request_body, bytes):
        request_bytes: int | None = len(request_body)
    elif isinstance(request_body, str):
        request_bytes = len(request_body.encode("utf-8"))
    else:
        request_bytes = None

    response_body = getattr(response, "content", None)
    response_bytes = len(response_body) if isinstance(response_body, bytes) else None
    total = (
        request_bytes + response_bytes
        if request_bytes is not None and response_bytes is not None
        else None
    )
    return {
        "request_body_bytes": request_bytes,
        "response_body_bytes": response_bytes,
        "network_bytes": total,
        "scope": "HTTP request and response bodies; excludes headers and link-layer overhead",
    }


def select_m4_worker(
    registry_snapshot: Any,
    history: Any,
    task: Any,
    policy: Any,
    now_epoch: float,
    mode: str = "capability-aware",
    placement: Any = None,
    policy_path: str | Path | None = None,
    policy_sha256: str | None = None,
    placement_path: str | Path | None = None,
    placement_sha256: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Evaluate M4 feasibility, then score or resolve a strict static pin."""
    if mode not in M4_SCHEDULERS:
        raise SchedulerError(f"Unsupported M4 scheduler mode: {mode}")

    policy_doc = validate_policy(policy)
    feasibility_decision = decide(
        registry_snapshot,
        history,
        task,
        policy_doc,
        now_epoch,
    )
    nodes = registry_snapshot.get("nodes") if isinstance(registry_snapshot, dict) else registry_snapshot
    nodes_by_id = {
        node.get("node_id"): node
        for node in nodes
        if isinstance(node, dict) and isinstance(node.get("node_id"), str)
    }

    if mode == "capability-aware":
        selected_id = feasibility_decision["selected_worker"]
        selected = nodes_by_id.get(selected_id)
        if selected is None:
            raise SchedulerError("Scheduler selected a node missing from the registry snapshot")
        decision = dict(feasibility_decision)
        decision.update({
            "policy_mode": "capability-aware",
            "policy_file": str(policy_path) if policy_path is not None else None,
            "policy_sha256": policy_sha256,
            "history_sample_count": len(history),
            "scheduler_state_written": False,
        })
        return selected, decision

    feasible_ids = {
        candidate.get("node_id")
        for candidate in feasibility_decision["candidates"]
        if isinstance(candidate, dict) and candidate.get("feasible") is True
    }
    feasible_workers = [node for node in nodes if isinstance(node, dict) and node.get("node_id") in feasible_ids]
    selected, pin_decision = resolve_pinned_worker(
        feasible_workers,
        task.get("id"),
        task.get("type"),
        placement,
    )
    decision = dict(pin_decision)
    decision.update({
        "scheduler_version": feasibility_decision["scheduler_version"],
        "policy_mode": "pinned",
        "feasibility_policy": policy_doc["name"],
        "policy_file": str(policy_path) if policy_path is not None else None,
        "policy_sha256": policy_sha256,
        "placement_file": str(placement_path) if placement_path is not None else None,
        "placement_sha256": placement_sha256,
        "feasibility": {
            "candidate_count": len(feasibility_decision["candidates"]),
            "feasible_count": len(feasible_workers),
            "candidates": feasibility_decision["candidates"],
        },
        "history_sample_count": len(history),
        "scheduler_state_written": False,
    })
    return selected, decision
