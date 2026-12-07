
from pathlib import Path
import time
import requests

from meshbrain_config import load_config

CONFIG = load_config()

COORDINATOR_URL = CONFIG["cluster"]["coordinator_url"].rstrip("/")
API_TOKEN = CONFIG["cluster"]["api_token"]

MODEL_NAME = CONFIG["llm"]["model"]

OLLAMA_URL = (
    CONFIG["llm"]["base_url"].rstrip("/")
    + "/api/generate"
)

IMAGE_PATH = Path(CONFIG["workflow"]["image_path"])


def discover_ocr_worker():
    print("\n[SCHEDULER] Discovering available OCR workers...")

    response = requests.get(
        f"{COORDINATOR_URL}/nodes",
        timeout=10
    )

    response.raise_for_status()

    registry = response.json()
    available_nodes = registry.get("nodes", [])

    eligible_nodes = []

    for node in available_nodes:
        if (
            node.get("status") == "online"
            and "ocr" in node.get("tasks", [])
            and node.get("base_url")
        ):
            eligible_nodes.append(node)

    if not eligible_nodes:
        raise RuntimeError(
            "No online workers supporting OCR were found."
        )

    selected_node = eligible_nodes[0]

    print("[SCHEDULER] Available OCR workers:", len(eligible_nodes))
    print("[SCHEDULER] Selected worker:", selected_node["node_id"])

    return selected_node


def execute_ocr(worker, image_path):
    worker_url = worker["base_url"].rstrip("/") + "/execute"

    print("\n[STAGE 1] Sending image to selected worker...")

    start = time.perf_counter()

    with image_path.open("rb") as image_file:
        response = requests.post(
            worker_url,
            headers={
                "X-MeshBrain-Token": API_TOKEN
            },
            files={
                "image": (
                    image_path.name,
                    image_file,
                    "image/jpeg"
                )
            },
            timeout=120
        )

    response.raise_for_status()

    result = response.json()

    roundtrip_ms = (
        time.perf_counter() - start
    ) * 1000

    if result.get("status") != "completed":
        raise RuntimeError("OCR execution failed.")

    extracted_text = result.get("text", "")

    if not extracted_text.strip():
        raise RuntimeError("OCR returned empty text.")

    print("Selected worker:", result["node_id"])
    print("OCR status:", result["status"])
    print("Phone OCR execution:", result["execution_time_ms"], "ms")
    print("OCR request round-trip:", round(roundtrip_ms, 2), "ms")
    print("Tesseract CPU time:", result.get("task_cpu_time_ms"), "ms")

    print("\nExtracted text:")
    print(extracted_text)

    return extracted_text, result, roundtrip_ms


def summarize_text(extracted_text):
    print("\n[STAGE 2] Sending extracted text to Qwen...")

    prompt = (
        "Summarize the following extracted text in "
        "three concise bullet points. "
        "Do not add information that is not present "
        "in the text.\n\n"
        "Extracted text:\n"
        + extracted_text
    )

    start = time.perf_counter()

    response = requests.post(
        OLLAMA_URL,
        json={
            "model": MODEL_NAME,
            "prompt": prompt,
            "stream": False
        },
        timeout=300
    )

    response.raise_for_status()

    result = response.json()

    duration_ms = (
        time.perf_counter() - start
    ) * 1000

    summary = result.get("response", "").strip()

    if not summary:
        raise RuntimeError("Qwen returned an empty summary.")

    print("\nGenerated summary:")
    print(summary)

    return summary, duration_ms


def run_pipeline():
    pipeline_start = time.perf_counter()

    print("\n========== MESHBRAIN WORKFLOW ==========")

    if not IMAGE_PATH.exists():
        raise FileNotFoundError(
            f"Image not found: {IMAGE_PATH}"
        )

    worker = discover_ocr_worker()

    extracted_text, ocr_result, roundtrip_ms = execute_ocr(
        worker,
        IMAGE_PATH
    )

    summary, llm_duration_ms = summarize_text(
        extracted_text
    )

    total_duration_ms = (
        time.perf_counter() - pipeline_start
    ) * 1000

    print("\n========== EXECUTION METRICS ==========")
    print("Selected OCR worker:", worker["node_id"])
    print("OCR execution:", ocr_result["execution_time_ms"], "ms")
    print("OCR request round-trip:", round(roundtrip_ms, 2), "ms")
    print("LLM model:", MODEL_NAME)
    print("LLM request time:", round(llm_duration_ms, 2), "ms")
    print("Total pipeline time:", round(total_duration_ms, 2), "ms")

    print("\nMeshBrain workflow completed successfully.")


if __name__ == "__main__":
    try:
        run_pipeline()

    except requests.exceptions.RequestException as error:
        print("\nNETWORK OR SERVICE ERROR:", error)

    except Exception as error:
        print("\nPIPELINE ERROR:", error)
