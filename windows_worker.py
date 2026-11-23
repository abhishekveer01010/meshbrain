
import os
import re
import json
import time
import shutil
import threading
import subprocess
import tempfile
import requests
import psutil

from flask import Flask, request, jsonify

from meshbrain_config import load_config
from meshbrain_membership import WorkerMembership


app = Flask(__name__)

CONFIG = load_config()

NODE_ID = CONFIG["worker"]["node_id"]
API_TOKEN = CONFIG["cluster"]["api_token"]
WORKER_PORT = CONFIG["worker"]["port"]

OLLAMA_BASE_URL = CONFIG["llm"]["base_url"].rstrip("/")
MODEL_NAME = CONFIG["llm"]["model"]

OCR_CONFIG = CONFIG["ocr"]

TESSERACT_PATH = shutil.which(
    OCR_CONFIG.get("executable", "tesseract")
)

if not TESSERACT_PATH:
    raise RuntimeError(
        "Tesseract executable was not found on the Windows PATH."
    )

OCR_LANGUAGE = OCR_CONFIG.get("language", "eng")
DEFAULT_PSM = OCR_CONFIG.get("page_segmentation_mode", 6)
MAX_IMAGE_SIZE = (
    OCR_CONFIG.get("max_image_size_mb", 8) * 1024 * 1024
)
OCR_TIMEOUT = OCR_CONFIG.get("timeout_seconds", 60)

ALLOWED_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".tif", ".tiff", ".bmp"
}

MAX_CONCURRENT_TASKS = 1
MAX_INPUT_CHARACTERS = 100000

HEARTBEAT_INTERVAL = 5
METRICS_REFRESH_INTERVAL = 5
BATTERY_REFRESH_INTERVAL = 60

app.config["MAX_CONTENT_LENGTH"] = MAX_IMAGE_SIZE + 65536

task_lock = threading.BoundedSemaphore(MAX_CONCURRENT_TASKS)


_BATTERY_CACHE = {
    "sampled_at_monotonic": 0.0,
    "sampled_at_epoch": None,
    "metrics": None
}
_BATTERY_LOCK = threading.Lock()


def read_battery_metrics():
    now_monotonic = time.monotonic()

    with _BATTERY_LOCK:
        cache_age = now_monotonic - _BATTERY_CACHE["sampled_at_monotonic"]

        if (
            _BATTERY_CACHE["metrics"] is not None
            and cache_age < BATTERY_REFRESH_INTERVAL
        ):
            cached = dict(_BATTERY_CACHE["metrics"])
            sampled_at = _BATTERY_CACHE["sampled_at_epoch"]
            cached["battery_age_seconds"] = round(
                max(0.0, time.time() - sampled_at), 2
            )
            return cached

        battery = None
        try:
            battery = psutil.sensors_battery()
        except (AttributeError, NotImplementedError, OSError, psutil.Error):
            battery = None

        sampled_at_epoch = time.time()
        metrics = {
            "battery_api_available": battery is not None,
            "battery_measurement_valid": battery is not None and battery.percent is not None,
            "battery_present": battery is not None,
            "battery_percent": battery.percent if battery else None,
            "battery_status": None,
            "battery_health": None,
            "battery_plugged": battery.power_plugged if battery else None,
            "battery_temperature_c": None,
            "battery_voltage_mv": None,
            "battery_current_ua": None,
            "battery_cycle_count": None,
            "battery_sampled_at": sampled_at_epoch,
            "battery_age_seconds": 0.0
        }

        _BATTERY_CACHE["sampled_at_monotonic"] = now_monotonic
        _BATTERY_CACHE["sampled_at_epoch"] = sampled_at_epoch
        _BATTERY_CACHE["metrics"] = dict(metrics)

        return metrics


def read_system_metrics():
    sampled_at = time.time()

    try:
        cpu_utilization = psutil.cpu_percent(interval=0.2)
        cpu_count = psutil.cpu_count(logical=True)
        cpu_valid = cpu_utilization is not None and cpu_count is not None
    except (OSError, psutil.Error):
        cpu_utilization = None
        cpu_count = None
        cpu_valid = False

    try:
        memory = psutil.virtual_memory()
        memory_total_mb = round(memory.total / (1024 ** 2), 2)
        memory_available_mb = round(memory.available / (1024 ** 2), 2)
        memory_used_percent = memory.percent
        memory_valid = True
    except (OSError, psutil.Error):
        memory_total_mb = None
        memory_available_mb = None
        memory_used_percent = None
        memory_valid = False

    metrics = {
        "telemetry_schema_version": 2,
        "cpu_utilization_percent": round(cpu_utilization, 2) if cpu_utilization is not None else None,
        "cpu_logical_cores": cpu_count,
        "cpu_measurement_source": "psutil_interval" if cpu_valid else None,
        "cpu_measurement_valid": cpu_valid,
        "cpu_sample_interval_seconds": 0.2 if cpu_valid else None,
        "cpu_sampled_at": sampled_at,
        "memory_total_mb": memory_total_mb,
        "memory_available_mb": memory_available_mb,
        "memory_used_percent": memory_used_percent,
        "memory_measurement_source": "psutil_virtual_memory",
        "memory_measurement_valid": memory_valid,
        "memory_sampled_at": sampled_at,
        "metrics_sampled_at": sampled_at
    }

    metrics.update(read_battery_metrics())
    return metrics


def read_process_cpu_seconds(process):
    try:
        cpu_times = process.cpu_times()
        return float(cpu_times.user + cpu_times.system)
    except (psutil.Error, OSError, AttributeError):
        return None


def read_logical_cpu_count():
    try:
        return psutil.cpu_count(logical=True)
    except (psutil.Error, OSError):
        return None


def run_process_with_cpu_tracking(command, timeout, sample_interval=0.005):
    try:
        child = psutil.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True
        )
    except (psutil.Error, OSError):
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=timeout
        )
        return result, None, 0, sample_interval

    stop_event = threading.Event()
    child_state = {
        "cpu_seconds": 0.0,
        "sample_count": 0
    }

    def sample_child_cpu():
        while not stop_event.is_set():
            cpu_seconds = read_process_cpu_seconds(child)
            if cpu_seconds is not None:
                child_state["cpu_seconds"] = max(
                    child_state["cpu_seconds"],
                    cpu_seconds
                )
                child_state["sample_count"] += 1

            try:
                if child.poll() is not None:
                    break
            except (psutil.Error, OSError):
                break

            stop_event.wait(sample_interval)

    sampler = threading.Thread(
        target=sample_child_cpu,
        name="meshbrain-child-cpu-sampler",
        daemon=True
    )
    sampler.start()

    try:
        stdout, stderr = child.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        child.kill()
        child.communicate()
        raise
    finally:
        stop_event.set()
        sampler.join(timeout=1.0)

    completed = subprocess.CompletedProcess(
        command,
        child.returncode,
        stdout,
        stderr
    )

    return (
        completed,
        child_state["cpu_seconds"],
        child_state["sample_count"],
        sample_interval
    )


def is_authorized():
    return (
        request.headers.get("X-MeshBrain-Token")
        == API_TOKEN
    )


def error_response(task, code, message, http_status):
    if not isinstance(task, dict):
        task = {}

    return jsonify({
        "protocol_version": "1.0",
        "workflow_id": task.get("workflow_id"),
        "task_id": task.get("task_id"),
        "node_id": NODE_ID,
        "task_type": task.get("task_type"),
        "status": "failed",
        "error": {
            "code": code,
            "message": message
        }
    }), http_status


def validate_task_envelope(task):
    if not isinstance(task, dict):
        return "INVALID_TASK", "Task must be a JSON object."

    if task.get("protocol_version") != "1.0":
        return "UNSUPPORTED_PROTOCOL", "Expected protocol version 1.0."

    for field in ("workflow_id", "task_id"):
        value = task.get(field)

        if not isinstance(value, str) or not value.strip():
            return "INVALID_IDENTIFIER", f"Valid {field} is required."

        if len(value) > 128:
            return "INVALID_IDENTIFIER", f"{field} exceeds 128 characters."

    if not isinstance(task.get("input", {}), dict):
        return "INVALID_INPUT", "Task input must be an object."

    if not isinstance(task.get("parameters", {}), dict):
        return "INVALID_PARAMETERS", "Task parameters must be an object."

    return None


def execute_ocr(task):
    if request.mimetype != "multipart/form-data":
        return error_response(
            task,
            "INVALID_CONTENT_TYPE",
            "OCR requires multipart/form-data.",
            415
        )

    image = request.files.get("image")

    if image is None or not image.filename:
        return error_response(
            task,
            "MISSING_IMAGE",
            "An image attachment is required.",
            400
        )

    extension = os.path.splitext(image.filename)[1].lower()

    if extension not in ALLOWED_EXTENSIONS:
        return error_response(
            task,
            "UNSUPPORTED_IMAGE_FORMAT",
            "Unsupported image format.",
            415
        )

    parameters = task.get("parameters", {})

    language = parameters.get("language", OCR_LANGUAGE)
    psm = parameters.get(
        "page_segmentation_mode",
        DEFAULT_PSM
    )

    if (
        not isinstance(language, str)
        or not re.fullmatch(r"[A-Za-z0-9_]+", language)
    ):
        return error_response(
            task,
            "INVALID_LANGUAGE",
            "Invalid OCR language.",
            400
        )

    if (
        not isinstance(psm, int)
        or isinstance(psm, bool)
        or not 0 <= psm <= 13
    ):
        return error_response(
            task,
            "INVALID_PSM",
            "Page segmentation mode must be between 0 and 13.",
            400
        )

    temp_path = None
    task_start = time.perf_counter()
    worker_process = psutil.Process(os.getpid())

    try:
        with tempfile.NamedTemporaryFile(
            suffix=extension,
            delete=False
        ) as temp:
            temp_path = temp.name

        image_save_start = time.perf_counter()

        image.save(temp_path)

        image_save_time_ms = (
            time.perf_counter() - image_save_start
        ) * 1000

        input_size_bytes = os.path.getsize(temp_path)

        if input_size_bytes > MAX_IMAGE_SIZE:
            return error_response(
                task,
                "IMAGE_TOO_LARGE",
                "Image exceeds configured size limit.",
                413
            )

        worker_cpu_before = read_process_cpu_seconds(worker_process)
        engine_start = time.perf_counter()

        tesseract_command = [
            TESSERACT_PATH,
            temp_path,
            "stdout",
            "-l",
            language,
            "--psm",
            str(psm)
        ]

        (
            result,
            child_cpu_seconds,
            child_cpu_sample_count,
            child_cpu_sample_interval
        ) = run_process_with_cpu_tracking(
            tesseract_command,
            timeout=OCR_TIMEOUT
        )

        engine_execution_time_ms = (
            time.perf_counter() - engine_start
        ) * 1000
        worker_cpu_after = read_process_cpu_seconds(worker_process)

        if result.returncode != 0:
            return error_response(
                task,
                "OCR_EXECUTION_FAILED",
                result.stderr[-1000:] or "Tesseract failed.",
                500
            )

        extracted_text = result.stdout.strip()

        execution_time_ms = (
            time.perf_counter() - task_start
        ) * 1000

        worker_cpu_process_seconds = None
        if worker_cpu_before is not None and worker_cpu_after is not None:
            worker_cpu_process_seconds = max(
                0.0,
                worker_cpu_after - worker_cpu_before
            )

        worker_cpu_logical_cores = read_logical_cpu_count()
        child_cpu_valid = child_cpu_sample_count > 0
        worker_cpu_valid = (
            worker_cpu_process_seconds is not None
            and child_cpu_valid
            and worker_cpu_logical_cores is not None
            and worker_cpu_logical_cores > 0
        )

        worker_cpu_total_seconds = None
        worker_cpu_one_core_percent = None
        worker_cpu_device_percent = None
        worker_cpu_child_seconds = (
            child_cpu_seconds if child_cpu_valid else None
        )

        if worker_cpu_valid:
            worker_cpu_total_seconds = (
                worker_cpu_process_seconds + worker_cpu_child_seconds
            )
            elapsed_seconds = engine_execution_time_ms / 1000.0
            if elapsed_seconds > 0:
                worker_cpu_one_core_percent = (
                    worker_cpu_total_seconds / elapsed_seconds * 100.0
                )
                worker_cpu_device_percent = (
                    worker_cpu_one_core_percent / worker_cpu_logical_cores
                )
            else:
                worker_cpu_valid = False
                worker_cpu_total_seconds = None

        return jsonify({
            "protocol_version": "1.0",
            "workflow_id": task["workflow_id"],
            "task_id": task["task_id"],
            "node_id": NODE_ID,
            "task_type": "ocr",
            "status": "completed",
            "output": {
                "text": extracted_text
            },
            "metrics": {
                "execution_time_ms": round(execution_time_ms, 2),
                "engine_execution_time_ms": round(
                    engine_execution_time_ms, 2
                ),
                "image_save_time_ms": round(
                    image_save_time_ms, 2
                ),
                "input_size_bytes": input_size_bytes,
                "worker_cpu_time_seconds": (
                    round(worker_cpu_total_seconds, 4)
                    if worker_cpu_total_seconds is not None else None
                ),
                "worker_cpu_process_time_seconds": (
                    round(worker_cpu_process_seconds, 4)
                    if worker_cpu_process_seconds is not None else None
                ),
                "worker_cpu_child_process_time_seconds": (
                    round(worker_cpu_child_seconds, 4)
                    if worker_cpu_child_seconds is not None else None
                ),
                "worker_cpu_utilization_percent_one_core": (
                    round(worker_cpu_one_core_percent, 2)
                    if worker_cpu_one_core_percent is not None else None
                ),
                "worker_cpu_utilization_percent_device_capacity": (
                    round(worker_cpu_device_percent, 2)
                    if worker_cpu_device_percent is not None else None
                ),
                "worker_cpu_logical_cores": worker_cpu_logical_cores,
                "worker_cpu_measurement_source": (
                    "psutil_worker_process_plus_sampled_tesseract_child"
                ),
                "worker_cpu_measurement_scope": (
                    "worker_process_and_tesseract_child_during_engine_execution_window"
                ),
                "worker_cpu_measurement_window": "engine_execution",
                "worker_cpu_measurement_valid": worker_cpu_valid,
                "worker_cpu_child_sample_count": child_cpu_sample_count,
                "worker_cpu_child_sample_interval_seconds": child_cpu_sample_interval
            }
        })

    except subprocess.TimeoutExpired:
        return error_response(
            task,
            "OCR_TIMEOUT",
            "Tesseract execution timed out.",
            504
        )

    except OSError as error:
        return error_response(
            task,
            "OCR_EXECUTION_ERROR",
            str(error),
            500
        )

    finally:
        if temp_path and os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass


def execute_summarization(task):
    if not request.is_json:
        return error_response(
            task,
            "INVALID_CONTENT_TYPE",
            "Summarization requires application/json.",
            415
        )

    task_input = task.get("input", {})
    parameters = task.get("parameters", {})

    text = task_input.get("text")

    if not isinstance(text, str) or not text.strip():
        return error_response(
            task,
            "MISSING_TEXT",
            "Non-empty input text is required.",
            400
        )

    if len(text) > MAX_INPUT_CHARACTERS:
        return error_response(
            task,
            "INPUT_TOO_LARGE",
            "Input exceeds the configured character limit.",
            413
        )

    max_bullets = parameters.get("max_bullets", 3)

    if (
        not isinstance(max_bullets, int)
        or isinstance(max_bullets, bool)
        or not 1 <= max_bullets <= 10
    ):
        return error_response(
            task,
            "INVALID_PARAMETERS",
            "max_bullets must be between 1 and 10.",
            400
        )

    prompt = (
        f"Summarize the extracted text below in no more than "
        f"{max_bullets} concise bullet points.\n"
        "Identify the main information and preserve its meaning.\n"
        "Use only information contained in the extracted text.\n"
        "Do not include these instructions in the summary.\n\n"
        "EXTRACTED TEXT:\n"
        + text
        + "\n\nSUMMARY:\n"
    )

    start = time.perf_counter()

    try:
        response = requests.post(
            f"{OLLAMA_BASE_URL}/api/generate",
            json={
                "model": MODEL_NAME,
                "prompt": prompt,
                "stream": False,
                "options": {
                    "temperature": 0.2
                }
            },
            timeout=(10, 300)
        )

        response.raise_for_status()
        ollama_result = response.json()

    except requests.Timeout:
        return error_response(
            task,
            "MODEL_TIMEOUT",
            "Model execution timed out.",
            504
        )

    except requests.RequestException as error:
        return error_response(
            task,
            "MODEL_UNAVAILABLE",
            str(error),
            502
        )

    except ValueError:
        return error_response(
            task,
            "INVALID_MODEL_RESPONSE",
            "Ollama returned invalid JSON.",
            502
        )

    summary = ollama_result.get("response", "").strip()

    if not summary:
        return error_response(
            task,
            "EMPTY_MODEL_RESPONSE",
            "Ollama returned an empty summary.",
            502
        )

    execution_time_ms = (
        time.perf_counter() - start
    ) * 1000

    def nanoseconds_to_ms(key):
        value = ollama_result.get(key)

        if isinstance(value, (int, float)):
            return round(value / 1_000_000, 2)

        return None

    return jsonify({
        "protocol_version": "1.0",
        "workflow_id": task["workflow_id"],
        "task_id": task["task_id"],
        "node_id": NODE_ID,
        "task_type": "summarize",
        "status": "completed",
        "output": {
            "summary": summary
        },
        "metrics": {
            "execution_time_ms": round(execution_time_ms, 2),
            "ollama_total_duration_ms": nanoseconds_to_ms("total_duration"),
            "model_load_duration_ms": nanoseconds_to_ms("load_duration"),
            "prompt_evaluation_duration_ms": nanoseconds_to_ms("prompt_eval_duration"),
            "generation_duration_ms": nanoseconds_to_ms("eval_duration"),
            "prompt_tokens": ollama_result.get("prompt_eval_count"),
            "generated_tokens": ollama_result.get("eval_count")
        }
    })


EXECUTORS = {
    "ocr": execute_ocr,
    "summarize": execute_summarization
}


@app.get("/health")
def health():
    return jsonify({
        "node_id": NODE_ID,
        "status": "online"
    })


def build_capabilities():
    return {
        "protocol_version": "1.0",
        "node_id": NODE_ID,
        "tasks": list(EXECUTORS.keys()),
        "engines": {
            "ocr": {
                "runtime": "Tesseract",
                "executable": TESSERACT_PATH,
                "languages": [OCR_LANGUAGE],
                "input_type": "image",
                "output_type": "text"
            },
            "summarize": {
                "runtime": "Ollama",
                "model": MODEL_NAME,
                "input_type": "text",
                "output_type": "summary"
            }
        },
        "max_concurrent_tasks": MAX_CONCURRENT_TASKS
    }


@app.get("/capabilities")
def capabilities():
    return jsonify(build_capabilities())


@app.post("/execute")
def execute():
    if not is_authorized():
        return jsonify({
            "error": "Unauthorized"
        }), 401

    task = None

    if request.mimetype == "multipart/form-data":
        task_data = request.form.get("task")

        if not task_data:
            return error_response(
                {},
                "MISSING_TASK_ENVELOPE",
                "Multipart field 'task' is required.",
                400
            )

        try:
            task = json.loads(task_data)
        except ValueError:
            return error_response(
                {},
                "INVALID_TASK_JSON",
                "Task envelope contains invalid JSON.",
                400
            )

    elif request.is_json:
        task = request.get_json(silent=True)

    else:
        return error_response(
            {},
            "INVALID_CONTENT_TYPE",
            "Use JSON for summarization or multipart for OCR.",
            415
        )

    validation_error = validate_task_envelope(task)

    if validation_error:
        code, message = validation_error

        return error_response(
            task if isinstance(task, dict) else {},
            code,
            message,
            400
        )

    task_type = task.get("task_type")

    if task_type not in EXECUTORS:
        return error_response(
            task,
            "UNSUPPORTED_TASK",
            f"Supported tasks: {list(EXECUTORS.keys())}",
            400
        )

    if not task_lock.acquire(blocking=False):
        return error_response(
            task,
            "WORKER_BUSY",
            "Worker has reached its concurrency limit.",
            429
        )

    try:
        return EXECUTORS[task_type](task)

    finally:
        task_lock.release()


@app.errorhandler(413)
def file_too_large(error):
    return jsonify({
        "protocol_version": "1.0",
        "node_id": NODE_ID,
        "status": "failed",
        "error": {
            "code": "REQUEST_TOO_LARGE",
            "message": "Request exceeds the configured size limit."
        }
    }), 413


if __name__ == "__main__":
    membership = WorkerMembership(
        config=CONFIG,
        metrics_provider=read_system_metrics,
        heartbeat_interval=HEARTBEAT_INTERVAL,
        metrics_refresh_interval=METRICS_REFRESH_INTERVAL,
        capabilities_provider=build_capabilities
    )

    membership.start()

    try:
        app.run(
            host="0.0.0.0",
            port=WORKER_PORT,
            debug=False,
            threaded=True
        )

    finally:
        membership.stop()
