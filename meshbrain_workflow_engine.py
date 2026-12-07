import argparse
import hashlib
import json
import math
import mimetypes
import statistics
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

import requests

from meshbrain_discovery import resolve_coordinator_url
from meshbrain_config import load_config
from meshbrain_scheduler_integration import (
    M4_SCHEDULERS,
    history_sample_from_task_record,
    load_placement_document,
    load_policy_document,
    load_scheduler_history,
    measure_http_payload_bytes,
    select_m4_worker,
)
from meshbrain_dag import (
    load_workflow,
    get_ready_tasks,
    resolve_references
)
from meshbrain_llm import SUPPORTED_LLM_OPERATIONS


CONFIG = load_config()

COORDINATOR_URL = None
API_TOKEN = CONFIG["cluster"]["api_token"]

PROTOCOL_VERSION = "1.0"

OCR_TIMEOUT = (10, 120)
VISION_TIMEOUT = (10, 120)
SUMMARIZATION_TIMEOUT = (10, 300)
IMAGE_TASK_TYPES = frozenset({"ocr", "vision"})

OCR_BENCHMARK_PARAMETERS = {
    "language": "eng",
    "page_segmentation_mode": 6
}

LATENCY_PROFILE_MIN_TRIALS = 5
LATENCY_PROFILE_MAX_AGE_DAYS = 7


def create_id(prefix):
    return f"{prefix}-{uuid.uuid4().hex[:16]}"


def utc_timestamp():
    return datetime.now(timezone.utc).isoformat()


def project_directory():
    return Path(__file__).resolve().parent


def save_run_record(record):
    run_directory = project_directory() / "runs"
    run_directory.mkdir(parents=True, exist_ok=True)

    run_path = run_directory / f"{record['workflow_id']}.json"
    temporary_path = run_path.with_suffix(".tmp")

    temporary_path.write_text(
        json.dumps(record, indent=4),
        encoding="utf-8"
    )

    temporary_path.replace(run_path)

    return run_path


def get_registry_nodes():
    response = requests.get(
        f"{COORDINATOR_URL}/nodes",
        timeout=10
    )
    response.raise_for_status()

    registry = response.json()
    nodes = registry.get("nodes", [])

    if not isinstance(nodes, list):
        raise RuntimeError("Coordinator returned an invalid node registry.")

    return nodes


def discover_workers(task_type):
    print(f"\n[SCHEDULER] Discovering workers for: {task_type}")

    nodes = get_registry_nodes()
    eligible_workers = []

    for node in nodes:
        if not isinstance(node, dict):
            continue

        capabilities = node.get("capabilities", {})
        tasks = node.get("tasks", [])

        if not isinstance(capabilities, dict):
            continue

        if not isinstance(tasks, list):
            continue

        node_id = node.get("node_id")
        base_url = node.get("base_url")

        if (
            node.get("status") == "online"
            and task_type in tasks
            and isinstance(base_url, str)
            and base_url.startswith("http://")
            and isinstance(node_id, str)
            and node_id == capabilities.get("node_id")
            and capabilities.get("protocol_version") == PROTOCOL_VERSION
        ):
            eligible_workers.append(node)

    if not eligible_workers:
        raise RuntimeError(
            f"No online Protocol {PROTOCOL_VERSION} workers "
            f"support task type '{task_type}'."
        )

    eligible_workers.sort(key=lambda node: node["node_id"])

    print("[SCHEDULER] Eligible workers:", len(eligible_workers))

    for worker in eligible_workers:
        print(
            f"  - {worker['node_id']} | "
            f"Address: {worker['base_url']} | "
            f"Metrics age: {worker.get('metrics_age_seconds')} seconds"
        )

    return eligible_workers


def load_scheduler_state(state_path=None):
    if state_path is None:
        state_path = project_directory() / "runs" / "scheduler_state.json"
    else:
        state_path = Path(state_path)
        if not state_path.is_absolute():
            state_path = project_directory() / state_path

    if not state_path.is_file():
        return {}, state_path

    try:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        print(
            "[SCHEDULER] Warning: could not read scheduler state; "
            f"starting a fresh round-robin sequence: {error}"
        )
        return {}, state_path

    if not isinstance(state, dict):
        print(
            "[SCHEDULER] Warning: scheduler state has an invalid format; "
            "starting a fresh round-robin sequence."
        )
        return {}, state_path

    return state, state_path


def save_scheduler_state(state, state_path):
    state_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = state_path.with_suffix(".tmp")

    temporary_path.write_text(
        json.dumps(state, indent=4),
        encoding="utf-8"
    )
    temporary_path.replace(state_path)


def sha256_file(file_path):
    digest = hashlib.sha256()
    with Path(file_path).open("rb") as file_handle:
        for chunk in iter(lambda: file_handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_latency_profile(eligible_workers, task_type, workload_sha256):
    if task_type != "ocr" or not workload_sha256:
        return None

    run_directory = project_directory() / "runs"
    if not run_directory.is_dir():
        return None

    eligible_ids = {worker["node_id"] for worker in eligible_workers}
    now = datetime.now(timezone.utc)
    candidates = []

    for report_path in run_directory.glob("benchmark-*.json"):
        try:
            report = json.loads(report_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue

        if (
            not isinstance(report, dict)
            or report.get("record_type") != "ocr_benchmark"
            or report.get("status") != "completed"
            or report.get("image_sha256") != workload_sha256
        ):
            continue

        started_at = report.get("started_at")
        try:
            report_time = datetime.fromisoformat(started_at)
            if report_time.tzinfo is None:
                report_time = report_time.replace(tzinfo=timezone.utc)
        except (TypeError, ValueError):
            continue

        age_days = (now - report_time).total_seconds() / 86400
        if age_days < 0 or age_days > LATENCY_PROFILE_MAX_AGE_DAYS:
            continue

        report_worker_ids = report.get("worker_ids", [])
        if not isinstance(report_worker_ids, list):
            continue
        if not eligible_ids.issubset(set(report_worker_ids)):
            continue

        summaries = report.get("summaries", {})
        if not isinstance(summaries, dict):
            continue

        ranking = {}
        output_hashes = set()
        profile_valid = True

        for node_id in eligible_ids:
            summary = summaries.get(node_id)
            if not isinstance(summary, dict):
                profile_valid = False
                break

            attempted = summary.get("attempted_trials")
            successful = summary.get("successful_trials")
            if (
                not isinstance(attempted, int)
                or not isinstance(successful, int)
                or successful != attempted
                or successful < LATENCY_PROFILE_MIN_TRIALS
            ):
                profile_valid = False
                break

            if summary.get("unique_ocr_output_hashes") != 1:
                profile_valid = False
                break

            hashes = summary.get("ocr_output_hashes", [])
            if not isinstance(hashes, list) or len(hashes) != 1:
                profile_valid = False
                break
            output_hashes.add(hashes[0])

            roundtrip = summary.get("client_roundtrip_ms", {})
            median = roundtrip.get("median") if isinstance(roundtrip, dict) else None
            if (
                not isinstance(median, (int, float))
                or isinstance(median, bool)
                or median <= 0
            ):
                profile_valid = False
                break

            ranking[node_id] = float(median)

        if not profile_valid or len(output_hashes) != 1:
            continue

        candidates.append((report_time, report, ranking))

    if not candidates:
        return None

    _, report, ranking = max(candidates, key=lambda item: item[0])
    return {
        "benchmark_id": report.get("workflow_id"),
        "started_at": report.get("started_at"),
        "image_sha256": workload_sha256,
        "minimum_successful_trials": LATENCY_PROFILE_MIN_TRIALS,
        "median_http_roundtrip_ms": ranking
    }


def select_worker(
    eligible_workers,
    task_type,
    policy,
    workload_sha256=None,
    scheduler_state_path=None
):
    state, state_path = load_scheduler_state(scheduler_state_path)
    last_node_id = state.get(task_type)
    worker_ids = [worker["node_id"] for worker in eligible_workers]

    def choose_round_robin():
        if last_node_id in worker_ids:
            previous_index = worker_ids.index(last_node_id)
            selected_index = (previous_index + 1) % len(eligible_workers)
        else:
            selected_index = 0
        selected = eligible_workers[selected_index]
        reason = (
            "Selected the next eligible worker after the previous "
            f"'{task_type}' assignment ({last_node_id or 'none'})."
        )
        return selected, reason

    profile = None
    decision_details = {}

    if policy == "first":
        selected_worker = eligible_workers[0]
        effective_policy = "first"
        reason = "Selected the first eligible worker in sorted node-ID order."

    elif policy == "round-robin":
        selected_worker, reason = choose_round_robin()
        effective_policy = "round-robin"

    elif policy == "latency-aware":
        profile = load_latency_profile(
            eligible_workers,
            task_type,
            workload_sha256
        )

        if profile:
            selected_worker = min(
                eligible_workers,
                key=lambda worker: (
                    profile["median_http_roundtrip_ms"][worker["node_id"]],
                    worker["node_id"]
                )
            )
            effective_policy = "latency-aware"
            selected_latency = profile["median_http_roundtrip_ms"][selected_worker["node_id"]]
            reason = (
                f"Selected the lowest measured median HTTP round-trip "
                f"({selected_latency:.2f} ms) from benchmark "
                f"{profile['benchmark_id']}."
            )
            decision_details = {
                "benchmark_id": profile["benchmark_id"],
                "benchmark_started_at": profile["started_at"],
                "benchmark_image_sha256": profile["image_sha256"],
                "minimum_successful_trials": profile["minimum_successful_trials"],
                "candidate_median_http_roundtrip_ms": profile["median_http_roundtrip_ms"]
            }
        else:
            selected_worker, round_robin_reason = choose_round_robin()
            effective_policy = "round-robin-fallback"
            reason = (
                "No fresh, matching, complete benchmark profile was available "
                f"for all eligible '{task_type}' workers; "
                f"{round_robin_reason}"
            )

    else:
        raise ValueError(f"Unsupported scheduler policy: {policy}")

    if policy in ("round-robin", "latency-aware"):
        state[task_type] = selected_worker["node_id"]
        try:
            save_scheduler_state(state, state_path)
        except OSError as error:
            print("[SCHEDULER] Warning: could not persist scheduler state:", error)

    print("[SCHEDULER] Policy:", policy)
    if policy == "latency-aware":
        print("[SCHEDULER] Effective policy:", effective_policy)
    print("[SCHEDULER] Selected worker:", selected_worker["node_id"])
    print("[SCHEDULER] Decision:", reason)

    decision = {
        "policy": policy,
        "effective_policy": effective_policy,
        "eligible_workers": worker_ids,
        "selected_worker": selected_worker["node_id"],
        "reason": reason
    }
    decision.update(decision_details)

    return selected_worker, decision


def discover_worker(
    task_type,
    policy,
    resolved_input=None,
    task=None,
    scheduler_context=None,
    scheduler_state_path=None
):
    if policy in M4_SCHEDULERS:
        if not isinstance(scheduler_context, dict):
            raise RuntimeError("M4 scheduler context was not initialized.")
        if not isinstance(task, dict):
            raise RuntimeError("M4 scheduling requires the complete workflow task definition.")
        registry_snapshot = get_registry_nodes()
        selected, decision = select_m4_worker(
            registry_snapshot=registry_snapshot,
            history=scheduler_context["history"],
            task=task,
            policy=scheduler_context["policy"],
            now_epoch=time.time(),
            mode=policy,
            placement=scheduler_context.get("placement"),
            policy_path=scheduler_context.get("policy_path"),
            policy_sha256=scheduler_context.get("policy_sha256"),
            placement_path=scheduler_context.get("placement_path"),
            placement_sha256=scheduler_context.get("placement_sha256"),
        )
        print("\n[SCHEDULER] M4 mode:", policy)
        print("[SCHEDULER] Selected worker:", selected["node_id"])
        print("[SCHEDULER] Decision:", decision["reason"])
        return selected, decision

    eligible_workers = discover_workers(task_type)
    workload_sha256 = None

    if task_type in IMAGE_TASK_TYPES and isinstance(resolved_input, dict):
        image_value = resolved_input.get("image")
        if isinstance(image_value, (str, Path)) and Path(image_value).is_file():
            workload_sha256 = sha256_file(image_value)

    return select_worker(
        eligible_workers,
        task_type,
        policy,
        workload_sha256=workload_sha256,
        scheduler_state_path=scheduler_state_path
    )


class WorkerHTTPError(RuntimeError):
    def __init__(self, status_code, message):
        super().__init__(message)
        self.status_code = status_code


def validate_worker_response(
    response,
    workflow_id,
    task_id,
    task_type,
    expected_node_id,
    expected_operation=None
):
    try:
        result = response.json()
    except ValueError as error:
        raise RuntimeError(
            "Worker returned a non-JSON response."
        ) from error

    if not response.ok:
        error = result.get("error", result) if isinstance(result, dict) else result
        raise WorkerHTTPError(
            response.status_code,
            f"Worker returned HTTP {response.status_code}: {error}"
        )

    if not isinstance(result, dict):
        raise RuntimeError("Worker response must be a JSON object.")

    expected_values = {
        "protocol_version": PROTOCOL_VERSION,
        "workflow_id": workflow_id,
        "task_id": task_id,
        "task_type": task_type,
        "node_id": expected_node_id,
        "status": "completed"
    }

    for field, expected in expected_values.items():
        if result.get(field) != expected:
            raise RuntimeError(
                f"Worker response validation failed for '{field}'. "
                f"Expected {expected!r}, received {result.get(field)!r}."
            )

    if not isinstance(result.get("output"), dict):
        raise RuntimeError("Worker output must be an object.")

    if task_type == "summarize":
        summary = result["output"].get("summary")
        if not isinstance(summary, str) or not summary.strip():
            raise RuntimeError(
                "Worker output summary must be a non-empty string."
            )

    if task_type == "llm":
        generated_text = result["output"].get("text")
        if not isinstance(generated_text, str) or not generated_text.strip():
            raise RuntimeError(
                "Worker output text must be a non-empty string."
            )

    if not isinstance(result.get("metrics"), dict):
        raise RuntimeError("Worker metrics must be an object.")

    if task_type == "llm":
        operation = result["output"].get("operation")
        if operation not in SUPPORTED_LLM_OPERATIONS:
            raise RuntimeError("Worker output operation must be a supported generic LLM operation.")
        if expected_operation is not None and operation != expected_operation:
            raise RuntimeError(
                f"Worker output operation mismatch. Expected {expected_operation!r}, received {operation!r}."
            )

        metrics = result["metrics"]
        if "output_truncated" in metrics and type(metrics["output_truncated"]) is not bool:
            raise RuntimeError("Worker metric 'output_truncated' must be a boolean.")
        finish_reason = metrics.get("finish_reason")
        if finish_reason is not None and not isinstance(finish_reason, str):
            raise RuntimeError("Worker metric 'finish_reason' must be a string or null.")
        for field in ("prompt_tokens", "generated_tokens"):
            value = metrics.get(field)
            if value is not None and (type(value) is not int or value < 0):
                raise RuntimeError(f"Worker metric '{field}' must be a non-negative integer or null.")

        if "output_truncated" in metrics and finish_reason is not None:
            finish_reason_normalized = finish_reason.strip().lower()
            finish_reason_indicates_truncation = finish_reason_normalized in {
                "length", "max_tokens", "token_limit"
            }
            if metrics["output_truncated"] != finish_reason_indicates_truncation:
                raise RuntimeError("Worker truncation flag conflicts with its finish_reason metric.")

    return result


def execute_remote_task(
    worker,
    workflow_id,
    task,
    resolved_input,
    attempt_id=None,
    logical_task_id=None,
    attempt_no=None
):
    task_type = task["type"]
    task_id = attempt_id or create_id(task["id"])

    envelope = {
        "protocol_version": PROTOCOL_VERSION,
        "workflow_id": workflow_id,
        "task_id": task_id,
        "task_type": task_type,
        "input": {},
        "parameters": task.get("parameters", {})
    }
    if logical_task_id is not None:
        envelope["logical_task_id"] = logical_task_id
    if attempt_no is not None:
        envelope["attempt_no"] = attempt_no

    worker_url = worker["base_url"].rstrip("/") + "/execute"

    print("\n[TASK EXECUTION]")
    print("Task:", task["id"])
    print("Type:", task_type)
    print("Task ID:", task_id)
    print("Worker:", worker["node_id"])

    start = time.perf_counter()

    if task_type in IMAGE_TASK_TYPES:
        image_value = resolved_input.get("image")

        if not isinstance(image_value, (str, Path)):
            raise RuntimeError(
                f"{task_type.upper()} task requires an image path as a string."
            )

        image_path = Path(image_value)

        if not image_path.is_file():
            raise FileNotFoundError(
                f"{task_type.upper()} input image not found: {image_path}"
            )

        envelope["input"] = {
            "attachment": "image",
            "filename": image_path.name
        }

        mime_type = (
            mimetypes.guess_type(image_path.name)[0]
            or "application/octet-stream"
        )

        with image_path.open("rb") as image_file:
            response = requests.post(
                worker_url,
                headers={
                    "X-MeshBrain-Token": API_TOKEN
                },
                data={
                    "task": json.dumps(envelope)
                },
                files={
                    "image": (
                        image_path.name,
                        image_file,
                        mime_type
                    )
                },
                timeout=(VISION_TIMEOUT if task_type == "vision" else OCR_TIMEOUT)
            )

    elif task_type in {"summarize", "llm"}:
        text = resolved_input.get("text")

        if not isinstance(text, str) or not text.strip():
            raise RuntimeError(
                f"{task_type.upper()} requires non-empty input text."
            )

        envelope["input"] = {
            "text": text
        }

        response = requests.post(
            worker_url,
            headers={
                "X-MeshBrain-Token": API_TOKEN
            },
            json=envelope,
            timeout=SUMMARIZATION_TIMEOUT
        )

    else:
        raise RuntimeError(
            f"No execution adapter is implemented for task type: {task_type}"
        )

    roundtrip_ms = (
        time.perf_counter() - start
    ) * 1000

    result = validate_worker_response(
        response,
        workflow_id,
        task_id,
        task_type,
        worker["node_id"],
        expected_operation=(envelope.get("parameters") or {}).get("operation") if task_type == "llm" else None,
    )
    result["_transport_metrics"] = measure_http_payload_bytes(response)

    print("Task status:", result["status"])
    print(
        "Worker execution:",
        result["metrics"].get("execution_time_ms"),
        "ms"
    )
    print("HTTP round-trip:", round(roundtrip_ms, 2), "ms")

    return result, roundtrip_ms, response.status_code, task_id


def validate_workflow_inputs(workflow, supplied_inputs):
    definitions = workflow.get("inputs", {})

    for name, definition in definitions.items():
        if definition.get("required") and name not in supplied_inputs:
            raise ValueError(
                f"Required workflow input is missing: {name}"
            )

        if name in supplied_inputs:
            expected_type = definition["type"]
            value = supplied_inputs[name]

            if expected_type == "file":
                if not isinstance(value, (str, Path)):
                    raise ValueError(
                        f"Workflow input '{name}' must be a file path."
                    )

                if not Path(value).is_file():
                    raise FileNotFoundError(
                        f"Workflow input file not found: {value}"
                    )


def run_workflow(
    workflow_path,
    supplied_inputs,
    scheduler_policy,
    scheduler_policy_path=None,
    placement_path=None,
    scheduler_state_path=None
):
    workflow = load_workflow(workflow_path)
    validate_workflow_inputs(workflow, supplied_inputs)

    scheduler_context = None
    if scheduler_policy in M4_SCHEDULERS:
        selected_policy_path = scheduler_policy_path
        if scheduler_policy == "pinned" and selected_policy_path is not None:
            raise ValueError("--policy is not used with pinned placement; the balanced policy is used for feasibility.")
        policy_doc, resolved_policy_path, policy_digest = load_policy_document(
            project_directory(), selected_policy_path
        )
        placement_doc = None
        resolved_placement_path = None
        placement_digest = None
        if scheduler_policy == "pinned":
            if placement_path is None:
                raise ValueError("Pinned scheduling requires --placement.")
            placement_doc, resolved_placement_path, placement_digest = load_placement_document(
                project_directory(), placement_path
            )
        elif placement_path is not None:
            raise ValueError("--placement is only valid with --scheduler pinned.")
        if scheduler_state_path is not None:
            raise ValueError("--scheduler-state applies only to the legacy stateful policies.")
        scheduler_context = {
            "policy": policy_doc,
            "policy_path": str(resolved_policy_path),
            "policy_sha256": policy_digest,
            "placement": placement_doc,
            "placement_path": str(resolved_placement_path) if resolved_placement_path else None,
            "placement_sha256": placement_digest,
            "history": load_scheduler_history(project_directory() / "runs"),
        }
    elif scheduler_policy_path is not None or placement_path is not None:
        raise ValueError("--policy and --placement are only valid with M4 scheduler modes.")

    workflow_id = create_id("workflow")
    workflow_start = time.perf_counter()
    started_at = utc_timestamp()

    tasks_by_id = {
        task["id"]: task
        for task in workflow["tasks"]
    }

    task_states = {
        task["id"]: "pending"
        for task in workflow["tasks"]
    }

    task_results = {}
    task_records = []

    record = {
        "record_type": "workflow",
        "workflow_id": workflow_id,
        "workflow_name": workflow["workflow_name"],
        "workflow_version": workflow["workflow_version"],
        "scheduler_policy": scheduler_policy,
        "status": "running",
        "started_at": started_at,
        "finished_at": None,
        "total_duration_ms": None,
        "task_records": task_records
    }

    print("\n============================================")
    print("       MESHBRAIN WORKFLOW ENGINE")
    print("============================================")
    print("Workflow:", workflow["workflow_name"])
    print("Workflow ID:", workflow_id)
    print("Scheduler policy:", scheduler_policy)
    print("Definition:", workflow_path)

    try:
        while any(state == "pending" for state in task_states.values()):
            ready_tasks = get_ready_tasks(
                workflow,
                task_states
            )

            if not ready_tasks:
                unfinished = {
                    task_id: state
                    for task_id, state in task_states.items()
                    if state != "completed"
                }
                raise RuntimeError(
                    f"No executable tasks remain: {unfinished}"
                )

            print("\n[ENGINE] Ready tasks:", ready_tasks)

            for task_id in ready_tasks:
                task = tasks_by_id[task_id]

                task_record = {
                    "task_id": task_id,
                    "task_type": task["type"],
                    "status": "running",
                    "started_at": utc_timestamp()
                }

                task_records.append(task_record)
                task_states[task_id] = "running"

                try:
                    resolved_input = resolve_references(
                        task.get("input", {}),
                        supplied_inputs,
                        task_results
                    )

                    worker, scheduling_decision = discover_worker(
                        task["type"],
                        scheduler_policy,
                        resolved_input,
                        task=task,
                        scheduler_context=scheduler_context,
                        scheduler_state_path=scheduler_state_path
                    )

                    task_record["scheduling_decision"] = scheduling_decision
                    task_record["node_id"] = worker["node_id"]

                    result, roundtrip_ms, http_status, execution_id = (
                        execute_remote_task(
                            worker,
                            workflow_id,
                            task,
                            resolved_input
                        )
                    )

                    task_results[task_id] = {
                        "output": result["output"]
                    }
                    task_states[task_id] = "completed"

                    transport_metrics = result.get("_transport_metrics", {})
                    task_record.update({
                        "status": "completed",
                        "execution_id": execution_id,
                        "node_id": result["node_id"],
                        "http_status": http_status,
                        "worker_metrics": result["metrics"],
                        "client_roundtrip_ms": round(roundtrip_ms, 2),
                        "network_bytes": transport_metrics.get("network_bytes"),
                        "network_measurement_scope": transport_metrics.get("scope"),
                        "finished_at": utc_timestamp()
                    })
                    if scheduler_context is not None:
                        sample = history_sample_from_task_record(task_record)
                        if sample is not None:
                            scheduler_context["history"].append(sample)

                except Exception as error:
                    task_states[task_id] = "failed"
                    task_record.update({
                        "status": "failed",
                        "error": str(error),
                        "finished_at": utc_timestamp()
                    })
                    if isinstance(error, WorkerHTTPError):
                        task_record["http_status"] = error.status_code
                    if scheduler_context is not None:
                        sample = history_sample_from_task_record(task_record)
                        if sample is not None:
                            scheduler_context["history"].append(sample)
                    raise

        workflow_output = resolve_references(
            workflow["output"],
            supplied_inputs,
            task_results
        )

        total_duration_ms = (
            time.perf_counter() - workflow_start
        ) * 1000

        record.update({
            "status": "completed",
            "finished_at": utc_timestamp(),
            "total_duration_ms": round(total_duration_ms, 2),
            "task_states": task_states,
            "output_fields": list(workflow_output.keys())
        })

        print("\n============================================")
        print("       MESHBRAIN WORKFLOW RESULT")
        print("============================================")
        print("Workflow ID:", workflow_id)
        print("Status: COMPLETED")
        print("Total duration:", round(total_duration_ms, 2), "ms")
        print("\nWorkflow output:")
        print(json.dumps(workflow_output, indent=4))

        return workflow_output

    except Exception as error:
        record.update({
            "status": "failed",
            "error": str(error),
            "task_states": task_states
        })
        raise

    finally:
        if record["finished_at"] is None:
            record["finished_at"] = utc_timestamp()

        record["total_duration_ms"] = round(
            (time.perf_counter() - workflow_start) * 1000,
            2
        )

        try:
            run_path = save_run_record(record)
            print("\n[ENGINE] Execution record saved:", run_path)
        except OSError as error:
            print("\n[ENGINE] Could not save execution record:", error)


def get_resource_snapshots():
    snapshots = {}

    for node in get_registry_nodes():
        if not isinstance(node, dict):
            continue

        node_id = node.get("node_id")
        if not isinstance(node_id, str):
            continue

        metrics = node.get("metrics")
        snapshots[node_id] = {
            "status": node.get("status"),
            "metrics_age_seconds": node.get("metrics_age_seconds"),
            "metrics": metrics if isinstance(metrics, dict) else {}
        }

    return {
        "captured_at": utc_timestamp(),
        "nodes": snapshots
    }


def numeric_metric_values(trials, field):
    values = []

    for trial in trials:
        value = trial.get(field)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            values.append(float(value))

    return values


def percentile_95(values):
    if not values:
        return None

    ordered = sorted(values)
    index = max(0, math.ceil(0.95 * len(ordered)) - 1)
    return round(ordered[index], 2)


def summarize_benchmark_trials(trials):
    successful = [trial for trial in trials if trial.get("status") == "completed"]
    summary = {
        "attempted_trials": len(trials),
        "successful_trials": len(successful),
        "failed_trials": len(trials) - len(successful)
    }

    for field, label in (
        ("worker_execution_time_ms", "worker_execution_time_ms"),
        ("engine_execution_time_ms", "engine_execution_time_ms"),
        ("client_roundtrip_ms", "client_roundtrip_ms")
    ):
        values = numeric_metric_values(successful, field)
        summary[label] = {
            "mean": round(statistics.mean(values), 2) if values else None,
            "median": round(statistics.median(values), 2) if values else None,
            "p95": percentile_95(values),
            "min": round(min(values), 2) if values else None,
            "max": round(max(values), 2) if values else None
        }

    output_hashes = sorted({
        trial["ocr_output_sha256"]
        for trial in successful
        if trial.get("ocr_output_sha256")
    })
    summary["unique_ocr_output_hashes"] = len(output_hashes)
    summary["ocr_output_hashes"] = output_hashes

    cpu_metrics = [
        trial.get("worker_metrics", {})
        for trial in successful
        if isinstance(trial.get("worker_metrics"), dict)
    ]
    valid_cpu_metrics = [
        metrics for metrics in cpu_metrics
        if metrics.get("worker_cpu_measurement_valid") is True
    ]

    def metric_statistics(metrics, field):
        values = [
            float(metrics_item[field])
            for metrics_item in metrics
            if isinstance(metrics_item.get(field), (int, float))
            and not isinstance(metrics_item.get(field), bool)
        ]
        return {
            "mean": round(statistics.mean(values), 4) if values else None,
            "median": round(statistics.median(values), 4) if values else None,
            "p95": percentile_95(values),
            "min": round(min(values), 4) if values else None,
            "max": round(max(values), 4) if values else None
        }

    summary["worker_cpu"] = {
        "valid_trials": len(valid_cpu_metrics),
        "invalid_or_unavailable_trials": len(successful) - len(valid_cpu_metrics),
        "worker_cpu_time_seconds": metric_statistics(
            valid_cpu_metrics, "worker_cpu_time_seconds"
        ),
        "worker_cpu_utilization_percent_one_core": metric_statistics(
            valid_cpu_metrics, "worker_cpu_utilization_percent_one_core"
        ),
        "worker_cpu_utilization_percent_device_capacity": metric_statistics(
            valid_cpu_metrics, "worker_cpu_utilization_percent_device_capacity"
        ),
        "measurement_sources": sorted({
            metrics_item["worker_cpu_measurement_source"]
            for metrics_item in valid_cpu_metrics
            if isinstance(metrics_item.get("worker_cpu_measurement_source"), str)
        }),
        "measurement_scopes": sorted({
            metrics_item["worker_cpu_measurement_scope"]
            for metrics_item in valid_cpu_metrics
            if isinstance(metrics_item.get("worker_cpu_measurement_scope"), str)
        })
    }

    return summary


def run_ocr_benchmark(image_path, trials_per_worker, warmup_per_worker):
    image_path = Path(image_path)

    if not image_path.is_file():
        raise FileNotFoundError(f"Benchmark image not found: {image_path}")

    if trials_per_worker < 1:
        raise ValueError("--trials must be at least 1.")

    if warmup_per_worker < 0:
        raise ValueError("--warmup cannot be negative.")

    eligible_workers = discover_workers("ocr")
    benchmark_id = create_id("benchmark")
    benchmark_start = time.perf_counter()
    started_at = utc_timestamp()

    task = {
        "id": "ocr_benchmark",
        "type": "ocr",
        "parameters": OCR_BENCHMARK_PARAMETERS
    }
    resolved_input = {"image": str(image_path.resolve())}

    worker_trials = {
        worker["node_id"]: []
        for worker in eligible_workers
    }
    warmup_records = []

    record = {
        "record_type": "ocr_benchmark",
        "workflow_id": benchmark_id,
        "status": "running",
        "started_at": started_at,
        "finished_at": None,
        "image_name": image_path.name,
        "image_size_bytes": image_path.stat().st_size,
        "image_sha256": sha256_file(image_path),
        "ocr_parameters": OCR_BENCHMARK_PARAMETERS,
        "warmup_per_worker": warmup_per_worker,
        "measured_trials_per_worker": trials_per_worker,
        "worker_ids": [worker["node_id"] for worker in eligible_workers],
        "warmup_records": warmup_records,
        "worker_trials": worker_trials,
        "summaries": {}
    }

    def worker_order(rotation):
        offset = rotation % len(eligible_workers)
        return eligible_workers[offset:] + eligible_workers[:offset]

    def execute_benchmark_attempt(worker, phase, trial_number, before_snapshot=None):
        attempt_started_at = utc_timestamp()

        try:
            result, roundtrip_ms, http_status, execution_id = execute_remote_task(
                worker,
                benchmark_id,
                task,
                resolved_input
            )

            output_text = result["output"].get("text")
            if not isinstance(output_text, str):
                raise RuntimeError("OCR worker output does not contain a text string.")

            metrics = result["metrics"]
            attempt = {
                "phase": phase,
                "trial_number": trial_number,
                "status": "completed",
                "node_id": worker["node_id"],
                "execution_id": execution_id,
                "http_status": http_status,
                "worker_execution_time_ms": metrics.get("execution_time_ms"),
                "engine_execution_time_ms": metrics.get("engine_execution_time_ms"),
                "client_roundtrip_ms": round(roundtrip_ms, 2),
                "input_size_bytes": metrics.get("input_size_bytes", image_path.stat().st_size),
                "ocr_output_characters": len(output_text),
                "ocr_output_sha256": hashlib.sha256(
                    output_text.encode("utf-8")
                ).hexdigest(),
                "worker_metrics": metrics,
                "resource_snapshot_before_round": (
                    before_snapshot.get("nodes", {}).get(worker["node_id"])
                    if before_snapshot else None
                ),
                "started_at": attempt_started_at,
                "finished_at": utc_timestamp()
            }
            return attempt

        except Exception as error:
            return {
                "phase": phase,
                "trial_number": trial_number,
                "status": "failed",
                "node_id": worker["node_id"],
                "error": str(error),
                "started_at": attempt_started_at,
                "finished_at": utc_timestamp()
            }

    print("\n============================================")
    print("       MESHBRAIN OCR BENCHMARK")
    print("============================================")
    print("Benchmark ID:", benchmark_id)
    print("Image:", image_path)
    print("Image size:", image_path.stat().st_size, "bytes")
    print("Workers:", ", ".join(record["worker_ids"]))
    print("Warm-up trials per worker:", warmup_per_worker)
    print("Measured trials per worker:", trials_per_worker)

    try:
        for warmup_number in range(1, warmup_per_worker + 1):
            print(f"\n[BENCHMARK] Warm-up round {warmup_number}")
            for worker in worker_order(warmup_number - 1):
                attempt = execute_benchmark_attempt(
                    worker,
                    "warmup",
                    warmup_number
                )
                warmup_records.append(attempt)
                print(
                    f"  {worker['node_id']}: {attempt['status']}"
                    + (
                        f" | {attempt.get('client_roundtrip_ms')} ms"
                        if attempt.get("client_roundtrip_ms") is not None else ""
                    )
                )

        for trial_number in range(1, trials_per_worker + 1):
            print(f"\n[BENCHMARK] Measured round {trial_number}")
            before_snapshot = get_resource_snapshots()

            for worker in worker_order(trial_number - 1):
                attempt = execute_benchmark_attempt(
                    worker,
                    "measured",
                    trial_number,
                    before_snapshot
                )
                worker_trials[worker["node_id"]].append(attempt)
                print(
                    f"  {worker['node_id']}: {attempt['status']}"
                    + (
                        f" | {attempt.get('client_roundtrip_ms')} ms"
                        if attempt.get("client_roundtrip_ms") is not None else ""
                    )
                )

            after_snapshot = get_resource_snapshots()
            for worker in eligible_workers:
                current_trials = worker_trials[worker["node_id"]]
                if current_trials and current_trials[-1].get("trial_number") == trial_number:
                    current_trials[-1]["resource_snapshot_after_round"] = (
                        after_snapshot.get("nodes", {}).get(worker["node_id"])
                    )

        summaries = {
            node_id: summarize_benchmark_trials(node_trials)
            for node_id, node_trials in worker_trials.items()
        }

        successful_count = sum(
            summary["successful_trials"]
            for summary in summaries.values()
        )
        attempted_count = sum(
            summary["attempted_trials"]
            for summary in summaries.values()
        )

        record.update({
            "summaries": summaries,
            "status": "completed" if successful_count == attempted_count else "completed_with_errors",
            "finished_at": utc_timestamp(),
            "total_duration_ms": round(
                (time.perf_counter() - benchmark_start) * 1000,
                2
            ),
            "resource_measurement_note": (
                "CPU, memory and battery values are periodic coordinator telemetry snapshots "
                "around each measured round; they are not task-attributable energy measurements."
            )
        })

        print("\n============================================")
        print("       MESHBRAIN BENCHMARK SUMMARY")
        print("============================================")
        for node_id, summary in summaries.items():
            roundtrip = summary["client_roundtrip_ms"]
            execution = summary["worker_execution_time_ms"]
            print(f"\nWorker: {node_id}")
            print(
                f"  Successful: {summary['successful_trials']}/"
                f"{summary['attempted_trials']}"
            )
            print(
                "  Worker execution median:",
                execution["median"],
                "ms"
            )
            print(
                "  HTTP round-trip median:",
                roundtrip["median"],
                "ms"
            )
            print("  HTTP round-trip P95:", roundtrip["p95"], "ms")
            cpu_summary = summary["worker_cpu"]
            print(
                "  Valid task CPU measurements:",
                f"{cpu_summary['valid_trials']}/{summary['successful_trials']}"
            )
            print(
                "  Task CPU time median:",
                cpu_summary["worker_cpu_time_seconds"]["median"],
                "seconds"
            )
            print(
                "  Task CPU usage median (one core):",
                cpu_summary["worker_cpu_utilization_percent_one_core"]["median"],
                "%"
            )
            print(
                "  Task CPU usage median (device capacity):",
                cpu_summary["worker_cpu_utilization_percent_device_capacity"]["median"],
                "%"
            )
            print(
                "  Distinct OCR output hashes:",
                summary["unique_ocr_output_hashes"]
            )

        return record

    except Exception as error:
        record.update({
            "status": "failed",
            "error": str(error),
            "finished_at": utc_timestamp()
        })
        raise

    finally:
        if record["finished_at"] is None:
            record["finished_at"] = utc_timestamp()

        record["total_duration_ms"] = round(
            (time.perf_counter() - benchmark_start) * 1000,
            2
        )

        try:
            run_path = save_run_record(record)
            print("\n[BENCHMARK] Report saved:", run_path)
        except OSError as error:
            print("\n[BENCHMARK] Could not save report:", error)


def main():
    global COORDINATOR_URL

    COORDINATOR_URL = resolve_coordinator_url(
        CONFIG,
        timeout=15
    )

    print("[ENGINE] Coordinator discovered:", COORDINATOR_URL)

    parser = argparse.ArgumentParser(
        description="MeshBrain DAG workflow engine and worker benchmark runner."
    )

    parser.add_argument(
        "--workflow",
        default="workflows/image_to_summary.json"
    )

    parser.add_argument(
        "--image",
        default=CONFIG["workflow"]["image_path"]
    )

    parser.add_argument(
        "--scheduler",
        choices=("round-robin", "first", "latency-aware", "capability-aware", "pinned"),
        default="round-robin",
        help="Worker placement policy for normal workflow execution."
    )

    parser.add_argument(
        "--policy",
        help="M4 scheduler policy JSON path (defaults to config/policies/balanced.json)."
    )

    parser.add_argument(
        "--placement",
        help="Required placement JSON path when --scheduler pinned is selected."
    )

    parser.add_argument(
        "--scheduler-state",
        help="Optional independent state JSON path for round-robin and latency-aware policies."
    )

    parser.add_argument(
        "--resilient",
        action="store_true",
        help="Use the opt-in SQLite-backed resilient workflow path."
    )

    parser.add_argument(
        "--resume",
        help="Resume an existing resilient workflow by workflow ID."
    )

    parser.add_argument(
        "--benchmark-ocr",
        action="store_true",
        help="Run the same OCR image on every online OCR-capable worker."
    )

    parser.add_argument(
        "--trials",
        type=int,
        default=10,
        help="Measured OCR trials per worker in benchmark mode."
    )

    parser.add_argument(
        "--warmup",
        type=int,
        default=2,
        help="Warm-up OCR trials per worker in benchmark mode."
    )

    args = parser.parse_args()

    if args.scheduler == "pinned":
        if not args.placement:
            parser.error("--scheduler pinned requires --placement PATH.")
        if args.policy:
            parser.error("--policy is not supported with pinned placement; balanced policy is used for feasibility.")
        if args.scheduler_state:
            parser.error("--scheduler-state cannot be combined with M4 scheduler modes.")
    elif args.scheduler == "capability-aware":
        if args.placement:
            parser.error("--placement is only supported with --scheduler pinned.")
        if args.scheduler_state:
            parser.error("--scheduler-state cannot be combined with M4 scheduler modes.")
    else:
        if args.policy or args.placement:
            parser.error("--policy and --placement require an M4 scheduler mode.")

    if args.scheduler_state and args.scheduler not in ("round-robin", "latency-aware"):
        parser.error("--scheduler-state is only supported with round-robin or latency-aware.")

    if args.resilient and args.scheduler in M4_SCHEDULERS:
        parser.error("M4 scheduler modes are currently available on the standard workflow path, not --resilient.")
    if args.resilient and args.scheduler_state:
        parser.error("--scheduler-state is not yet supported by the --resilient path.")

    project_path = project_directory()
    image_path = Path(args.image)
    if not image_path.is_absolute():
        image_path = project_path / image_path

    if args.benchmark_ocr:
        if args.resilient or args.resume:
            parser.error("--benchmark-ocr cannot be combined with --resilient or --resume.")
        run_ocr_benchmark(
            image_path,
            trials_per_worker=args.trials,
            warmup_per_worker=args.warmup
        )
        return

    if args.resume and not args.resilient:
        parser.error("--resume requires --resilient.")

    workflow_path = Path(args.workflow)
    if not workflow_path.is_absolute():
        workflow_path = project_path / workflow_path

    supplied_inputs = {
        "image": str(image_path.resolve())
    }

    if args.resilient:
        from meshbrain_resilience import run_resilient_workflow

        run_resilient_workflow(
            workflow_path=workflow_path,
            supplied_inputs=supplied_inputs,
            scheduler_policy=args.scheduler,
            project_directory=project_path,
            resilience_config=CONFIG.get("resilience", {}),
            resume_workflow_id=args.resume,
            load_workflow_fn=load_workflow,
            validate_workflow_inputs_fn=validate_workflow_inputs,
            discover_workers_fn=discover_workers,
            select_worker_fn=select_worker,
            execute_remote_task_fn=execute_remote_task,
            sha256_file=sha256_file,
            save_run_record_fn=save_run_record,
            get_registry_nodes_fn=get_registry_nodes,
        )
    else:
        run_workflow(
            workflow_path,
            supplied_inputs,
            scheduler_policy=args.scheduler,
            scheduler_policy_path=args.policy,
            placement_path=args.placement,
            scheduler_state_path=args.scheduler_state
        )


if __name__ == "__main__":
    try:
        main()

    except requests.RequestException as error:
        print("\nNETWORK ERROR:", error)
        sys.exit(1)

    except Exception as error:
        print("\nMESHBRAIN FAILED:", error)
        sys.exit(1)
