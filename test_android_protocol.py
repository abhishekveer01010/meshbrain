
import json
import uuid
from pathlib import Path

import requests

from meshbrain_config import load_config


CONFIG = load_config()

WORKER_URL = "http://10.138.209.225:5001"
API_TOKEN = CONFIG["cluster"]["api_token"]

IMAGE_PATH = Path(r"C:\MeshBrain\meshbrain_ocr_test.jpg")

workflow_id = "wf-android-test-" + uuid.uuid4().hex[:12]
task_id = "task-ocr-" + uuid.uuid4().hex[:12]

task = {
    "protocol_version": "1.0",
    "workflow_id": workflow_id,
    "task_id": task_id,
    "task_type": "ocr",
    "input": {
        "attachment": "image"
    },
    "parameters": {
        "language": "eng",
        "page_segmentation_mode": 6
    }
}


def main():
    if not IMAGE_PATH.is_file():
        raise FileNotFoundError(
            f"Test image not found: {IMAGE_PATH}"
        )

    print("\n========== ANDROID WORKER PROTOCOL TEST ==========")
    print("Worker:", WORKER_URL)
    print("Workflow ID:", workflow_id)
    print("Task ID:", task_id)
    print("Task type: ocr")

    with IMAGE_PATH.open("rb") as image_file:
        response = requests.post(
            f"{WORKER_URL}/execute",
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
                    "image/jpeg"
                )
            },
            timeout=120
        )

    print("\nHTTP status:", response.status_code)

    try:
        result = response.json()
    except ValueError:
        raise RuntimeError(
            "Worker returned a non-JSON response: "
            + response.text[:1000]
        )

    print("\nWorker response:")
    print(json.dumps(result, indent=4))

    response.raise_for_status()

    required_fields = [
        "protocol_version",
        "workflow_id",
        "task_id",
        "node_id",
        "task_type",
        "status",
        "output",
        "metrics"
    ]

    missing = [
        field for field in required_fields
        if field not in result
    ]

    if missing:
        raise RuntimeError(
            f"Missing response fields: {missing}"
        )

    if result["status"] != "completed":
        raise RuntimeError("OCR task did not complete.")

    if result["workflow_id"] != workflow_id:
        raise RuntimeError("Workflow ID mismatch.")

    if result["task_id"] != task_id:
        raise RuntimeError("Task ID mismatch.")

    if result["node_id"] != "android-ocr-01":
        raise RuntimeError("Unexpected worker identity.")

    if not result["output"].get("text", "").strip():
        raise RuntimeError("OCR output is empty.")

    print("\nProtocol validation: PASSED")
    print("OCR execution:", result["metrics"]["engine_execution_time_ms"], "ms")
    print("Worker execution:", result["metrics"]["execution_time_ms"], "ms")
    print("Image size:", result["metrics"]["input_size_bytes"], "bytes")
    print("\nAndroid worker protocol test completed successfully.")


if __name__ == "__main__":
    try:
        main()
    except requests.RequestException as error:
        print("\nHTTP ERROR:", error)
    except Exception as error:
        print("\nTEST FAILED:", error)
