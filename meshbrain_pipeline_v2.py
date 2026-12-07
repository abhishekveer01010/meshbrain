
import json
import mimetypes
import sys
import time
import uuid

from pathlib import Path

import requests

from meshbrain_config import load_config


CONFIG = load_config()

COORDINATOR_URL = CONFIG["cluster"]["coordinator_url"].rstrip("/")
API_TOKEN = CONFIG["cluster"]["api_token"]

IMAGE_PATH = Path(CONFIG["workflow"]["image_path"])

PROTOCOL_VERSION = "1.0"

OCR_TIMEOUT = (10, 120)
SUMMARIZATION_TIMEOUT = (10, 300)


def create_id(prefix):
    return f"{prefix}-{uuid.uuid4().hex[:16]}"


def discover_worker(task_type):
    print(f"\n[SCHEDULER] Discovering workers for: {task_type}")

    response = requests.get(
        f"{COORDINATOR_URL}/nodes",
        timeout=10
    )

    response.raise_for_status()

    registry = response.json()
    nodes = registry.get("nodes", [])

    if not isinstance(nodes, list):
        raise RuntimeError("Invalid worker registry response.")

    eligible_workers = []

    for node in nodes:
        if not isinstance(node, dict):
            continue

        capabilities = node.get("capabilities", {})
        tasks = node.get("tasks", [])

        if (
            node.get("status") == "online"
            and task_type in tasks
            and node.get("base_url")
            and capabilities.get("protocol_version") == PROTOCOL_VERSION
        ):
            eligible_workers.append(node)

    if not eligible_workers:
        raise RuntimeError(
            f"No online workers support task: {task_type}"
        )

    eligible_workers.sort(
        key=lambda node: node["node_id"]
    )

    print("[SCHEDULER] Eligible workers:", len(eligible_workers))

    for node in eligible_workers:
        metrics_age = node.get("metrics_age_seconds")
        print(
            f"  - {node['node_id']} | "
            f"Address: {node['base_url']} | "
            f"Metrics age: {metrics_age} seconds"
        )

    selected_worker = eligible_workers[0]

    print(
        "[SCHEDULER] Selected worker:",
        selected_worker["node_id"]
    )

    return selected_worker


def validate_task_response(response, workflow_id, task_id, expected_type):
    try:
        result = response.json()
    except ValueError as error:
        raise RuntimeError(
            "Worker returned a non-JSON response."
        ) from error

    if not response.ok:
        error = result.get("error", result)

        raise RuntimeError(
            f"Worker returned HTTP {response.status_code}: {error}"
        )

    if not isinstance(result, dict):
        raise RuntimeError("Worker returned an invalid response.")

    expected_values = {
        "protocol_version": PROTOCOL_VERSION,
        "workflow_id": workflow_id,
        "task_id": task_id,
        "task_type": expected_type,
        "status": "completed"
    }

    for field, expected in expected_values.items():
        if result.get(field) != expected:
            raise RuntimeError(
                f"Worker response validation failed for {field}."
            )

    if not result.get("node_id"):
        raise RuntimeError("Worker response has no node identity.")

    if not isinstance(result.get("output"), dict):
        raise RuntimeError("Worker output must be a JSON object.")

    if not isinstance(result.get("metrics"), dict):
        raise RuntimeError("Worker metrics must be a JSON object.")

    return result


def execute_ocr(worker, workflow_id):
    task_id = create_id("ocr")

    task = {
        "protocol_version": PROTOCOL_VERSION,
        "workflow_id": workflow_id,
        "task_id": task_id,
        "task_type": "ocr",
        "input": {
            "attachment": "image",
            "filename": IMAGE_PATH.name
        },
        "parameters": {}
    }

    worker_url = worker["base_url"].rstrip("/") + "/execute"

    mime_type = (
        mimetypes.guess_type(IMAGE_PATH.name)[0]
        or "application/octet-stream"
    )

    print("\n========== WORKFLOW STAGE 1: OCR ==========")
    print("Worker:", worker["node_id"])
    print("Task ID:", task_id)
    print("Image:", IMAGE_PATH.name)

    start = time.perf_counter()

    with IMAGE_PATH.open("rb") as image_file:
        response = requests.post(
            worker_url,
            headers={
                "X-MeshBrain-Token": API_TOKEN
            },
            data={
                "task": json.dumps(task)
            },
            files={
                "image": (
                    IMAGE_PATH.name,
                    image_file,
                    mime_type
                )
            },
            timeout=OCR_TIMEOUT
        )

    roundtrip_ms = (
        time.perf_counter() - start
    ) * 1000

    result = validate_task_response(
        response,
        workflow_id,
        task_id,
        "ocr"
    )

    extracted_text = result["output"].get("text")

    if not isinstance(extracted_text, str) or not extracted_text.strip():
        raise RuntimeError("OCR worker returned empty text.")

    metrics = result["metrics"]

    print("Status:", result["status"])
    print("Executed by:", result["node_id"])
    print(
        "Engine execution:",
        metrics.get("engine_execution_time_ms"),
        "ms"
    )
    print(
        "Worker execution:",
        metrics.get("execution_time_ms"),
        "ms"
    )
    print("HTTP round-trip:", round(roundtrip_ms, 2), "ms")

    print("\nExtracted text:")
    print(extracted_text)

    return extracted_text, result, roundtrip_ms


def execute_summarization(worker, workflow_id, extracted_text):
    task_id = create_id("summarize")

    task = {
        "protocol_version": PROTOCOL_VERSION,
        "workflow_id": workflow_id,
        "task_id": task_id,
        "task_type": "summarize",
        "input": {
            "text": extracted_text
        },
        "parameters": {
            "max_bullets": 3
        }
    }

    worker_url = worker["base_url"].rstrip("/") + "/execute"

    print("\n========== WORKFLOW STAGE 2: SUMMARIZATION ==========")
    print("Worker:", worker["node_id"])
    print("Task ID:", task_id)

    start = time.perf_counter()

    response = requests.post(
        worker_url,
        headers={
            "X-MeshBrain-Token": API_TOKEN
        },
        json=task,
        timeout=SUMMARIZATION_TIMEOUT
    )

    roundtrip_ms = (
        time.perf_counter() - start
    ) * 1000

    result = validate_task_response(
        response,
        workflow_id,
        task_id,
        "summarize"
    )

    summary = result["output"].get("summary")

    if not isinstance(summary, str) or not summary.strip():
        raise RuntimeError(
            "Summarization worker returned an empty summary."
        )

    metrics = result["metrics"]

    print("Status:", result["status"])
    print("Executed by:", result["node_id"])
    print(
        "Worker execution:",
        metrics.get("execution_time_ms"),
        "ms"
    )
    print(
        "Model generation:",
        metrics.get("generation_duration_ms"),
        "ms"
    )
    print(
        "HTTP round-trip:",
        round(roundtrip_ms, 2),
        "ms"
    )

    print("\nGenerated summary:")
    print(summary)

    return summary, result, roundtrip_ms


def run_workflow():
    if not IMAGE_PATH.is_file():
        raise FileNotFoundError(
            f"Workflow image not found: {IMAGE_PATH}"
        )

    workflow_id = create_id("workflow")

    workflow_start = time.perf_counter()

    print("\n============================================")
    print("       MESHBRAIN DISTRIBUTED WORKFLOW")
    print("============================================")
    print("Workflow ID:", workflow_id)
    print("Input:", IMAGE_PATH)

    ocr_worker = discover_worker("ocr")

    extracted_text, ocr_result, ocr_roundtrip = execute_ocr(
        ocr_worker,
        workflow_id
    )

    summarization_worker = discover_worker("summarize")

    summary, summary_result, summary_roundtrip = (
        execute_summarization(
            summarization_worker,
            workflow_id,
            extracted_text
        )
    )

    total_ms = (
        time.perf_counter() - workflow_start
    ) * 1000

    print("\n============================================")
    print("       MESHBRAIN EXECUTION REPORT")
    print("============================================")

    print("Workflow ID:", workflow_id)

    print(
        "OCR worker:",
        ocr_result["node_id"]
    )

    print(
        "Summarization worker:",
        summary_result["node_id"]
    )

    print(
        "OCR engine time:",
        ocr_result["metrics"].get("engine_execution_time_ms"),
        "ms"
    )

    print(
        "OCR round-trip:",
        round(ocr_roundtrip, 2),
        "ms"
    )

    print(
        "LLM execution time:",
        summary_result["metrics"].get("execution_time_ms"),
        "ms"
    )

    print(
        "LLM round-trip:",
        round(summary_roundtrip, 2),
        "ms"
    )

    print("Total workflow time:", round(total_ms, 2), "ms")

    print("\nFinal workflow status: COMPLETED")

    return {
        "workflow_id": workflow_id,
        "status": "completed",
        "ocr_worker": ocr_result["node_id"],
        "summarization_worker": summary_result["node_id"],
        "extracted_text": extracted_text,
        "summary": summary,
        "total_execution_time_ms": round(total_ms, 2)
    }


if __name__ == "__main__":
    try:
        run_workflow()

    except requests.RequestException as error:
        print("\nNETWORK ERROR:", error)
        sys.exit(1)

    except Exception as error:
        print("\nWORKFLOW FAILED:", error)
        sys.exit(1)
