
import os
import re
import json
import math
import time
import shutil
import platform
import threading
import subprocess
import tempfile
import copy
from pathlib import Path
import requests
import psutil

from flask import Flask, request, jsonify

from meshbrain_config import load_config
from meshbrain_membership import WorkerMembership
from meshbrain_capabilities import (
    CAPABILITY_CONTRACT_VERSION,
    RUNTIME_PROFILE_SCHEMA_VERSION,
    derive_available_tasks,
    make_measurement,
    validate_capability_document,
)
from meshbrain_executor_registry import ExecutorRegistry, ExecutorSpec
from meshbrain_llm import (
    LLMTaskValidationError,
    MAX_LLM_INPUT_CHARACTERS,
    build_llm_prompt,
)
from meshbrain_vision import (
    MODEL_ID as VISION_MODEL_ID,
    MODEL_NAME as VISION_MODEL_NAME,
    MODEL_SHA256 as VISION_MODEL_SHA256,
    MODEL_SIZE_BYTES as VISION_MODEL_SIZE_BYTES,
    MobileNetV2Classifier,
    VisionInputError,
    VisionRuntimeError,
)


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
MAX_SUMMARY_OUTPUT_TOKENS = 256
MAX_LLM_OUTPUT_TOKENS = 512

HEARTBEAT_INTERVAL = 5
METRICS_REFRESH_INTERVAL = 5
BATTERY_REFRESH_INTERVAL = 60

app.config["MAX_CONTENT_LENGTH"] = MAX_IMAGE_SIZE + 65536

task_lock = threading.BoundedSemaphore(MAX_CONCURRENT_TASKS)

SUMMARY_MODEL_ID = "summary_model"
VISION_CAPABILITY_REFRESH_INTERVAL = 30.0
VISION_MODEL_PATH = Path(__file__).resolve().parent / "data" / "models" / "vision" / "mobilenetv2-12.onnx"
VISION_LABELS_PATH = Path(__file__).resolve().parent / "data" / "models" / "vision" / "synset.txt"
OLLAMA_CAPABILITY_REFRESH_INTERVAL = 10.0
OLLAMA_PROBE_TIMEOUT = (1.0, 2.0)

VISION_CLASSIFIER = MobileNetV2Classifier(
    model_path=VISION_MODEL_PATH,
    labels_path=VISION_LABELS_PATH,
    expected_size=VISION_MODEL_SIZE_BYTES,
    expected_sha256=VISION_MODEL_SHA256,
)

_VISION_RUNTIME_CACHE = {
    "sampled_at_monotonic": 0.0,
    "state": None,
}
_VISION_RUNTIME_LOCK = threading.Lock()

_OLLAMA_RUNTIME_CACHE = {
    "sampled_at_monotonic": 0.0,
    "state": None,
}
_OLLAMA_RUNTIME_LOCK = threading.Lock()

_RESOURCE_METRICS_CACHE = {}
_RESOURCE_METRICS_LOCK = threading.Lock()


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

    with _RESOURCE_METRICS_LOCK:
        _RESOURCE_METRICS_CACHE.clear()
        _RESOURCE_METRICS_CACHE.update(copy.deepcopy(metrics))

    return metrics


def _ollama_model_name_matches(candidate):
    if not isinstance(candidate, str) or not candidate.strip():
        return False

    configured_names = {MODEL_NAME}
    if ":" not in MODEL_NAME:
        configured_names.add(f"{MODEL_NAME}:latest")

    return candidate.strip() in configured_names


def _ollama_response_contains_model(payload):
    if not isinstance(payload, dict):
        return None

    models = payload.get("models")
    if not isinstance(models, list):
        return None

    for entry in models:
        if not isinstance(entry, dict):
            continue
        if any(
            _ollama_model_name_matches(entry.get(key))
            for key in ("name", "model")
        ):
            return True

    return False


def _probe_vision_runtime(force_refresh=False):
    now_monotonic = time.monotonic()

    with _VISION_RUNTIME_LOCK:
        cache_age = now_monotonic - _VISION_RUNTIME_CACHE["sampled_at_monotonic"]
        cached = _VISION_RUNTIME_CACHE["state"]

        if (
            not force_refresh
            and cached is not None
            and cache_age < VISION_CAPABILITY_REFRESH_INTERVAL
        ):
            return copy.deepcopy(cached)

        try:
            classifier_state = VISION_CLASSIFIER.ensure_ready()
            state = {
                "available": True,
                "loaded": bool(classifier_state.get("loaded")),
                "reason": None,
            }
        except VisionRuntimeError as error:
            state = {
                "available": False,
                "loaded": False,
                "reason": error.code,
            }
        except Exception:
            state = {
                "available": False,
                "loaded": False,
                "reason": "vision_runtime_initialization_failed",
            }

        state["sampled_at"] = time.time()
        _VISION_RUNTIME_CACHE["sampled_at_monotonic"] = now_monotonic
        _VISION_RUNTIME_CACHE["state"] = copy.deepcopy(state)
        return copy.deepcopy(state)


def _probe_ollama_runtime(force_refresh=False):
    now_monotonic = time.monotonic()

    with _OLLAMA_RUNTIME_LOCK:
        cached_state = _OLLAMA_RUNTIME_CACHE.get("state")
        cache_age = now_monotonic - _OLLAMA_RUNTIME_CACHE["sampled_at_monotonic"]

        if (
            not force_refresh
            and isinstance(cached_state, dict)
            and cache_age < OLLAMA_CAPABILITY_REFRESH_INTERVAL
        ):
            return copy.deepcopy(cached_state)

        sampled_at = time.time()
        state = {
            "server_available": False,
            "model_available": False,
            "loaded": None,
            "warm": None,
            "sampled_at": sampled_at,
            "reason": "ollama_unreachable",
        }

        try:
            response = requests.get(
                f"{OLLAMA_BASE_URL}/api/tags",
                timeout=OLLAMA_PROBE_TIMEOUT,
            )
            response.raise_for_status()
            state["server_available"] = True
            tags_payload = response.json()
            model_present = _ollama_response_contains_model(tags_payload)

            if model_present is None:
                state["reason"] = "invalid_model_catalog_response"
            elif not model_present:
                state["reason"] = "configured_model_not_installed"
            else:
                state["model_available"] = True
                state["reason"] = None

                try:
                    loaded_response = requests.get(
                        f"{OLLAMA_BASE_URL}/api/ps",
                        timeout=OLLAMA_PROBE_TIMEOUT,
                    )
                    loaded_response.raise_for_status()
                    loaded_payload = loaded_response.json()
                    loaded_present = _ollama_response_contains_model(
                        loaded_payload
                    )
                    if loaded_present is not None:
                        state["loaded"] = loaded_present
                except (requests.RequestException, ValueError, TypeError, AttributeError):
                    state["loaded"] = None

        except requests.RequestException:
            state["reason"] = "ollama_unreachable"
        except (ValueError, TypeError, AttributeError):
            state["server_available"] = True
            state["reason"] = "invalid_model_catalog_response"

        state["sampled_at"] = time.time()
        _OLLAMA_RUNTIME_CACHE["sampled_at_monotonic"] = time.monotonic()
        _OLLAMA_RUNTIME_CACHE["state"] = copy.deepcopy(state)
        return copy.deepcopy(state)


def _read_hardware_manifest():
    try:
        architecture = platform.machine() or None
    except (OSError, RuntimeError):
        architecture = None

    try:
        logical_cores = psutil.cpu_count(logical=True)
        if (
            isinstance(logical_cores, bool)
            or not isinstance(logical_cores, int)
            or logical_cores <= 0
        ):
            logical_cores = None
    except (OSError, psutil.Error, AttributeError):
        logical_cores = None

    try:
        total_memory = psutil.virtual_memory().total
        if (
            isinstance(total_memory, bool)
            or not isinstance(total_memory, (int, float))
            or total_memory <= 0
        ):
            memory_total_mb = None
        else:
            memory_total_mb = round(total_memory / (1024 ** 2), 2)
    except (OSError, psutil.Error, AttributeError, TypeError):
        memory_total_mb = None

    return {
        "architecture": architecture,
        "logical_cores": logical_cores,
        "memory_total_mb": memory_total_mb,
        "gpu": {"status": "unknown"},
    }


def _build_runtime_resource_measurements():
    with _RESOURCE_METRICS_LOCK:
        metrics = copy.deepcopy(_RESOURCE_METRICS_CACHE)

    if not metrics:
        return {}

    measurements = {}

    cpu_sampled_at = metrics.get("cpu_sampled_at")
    if isinstance(cpu_sampled_at, (int, float)) and cpu_sampled_at > 0:
        cpu_value = metrics.get("cpu_utilization_percent")
        cpu_valid = (
            metrics.get("cpu_measurement_valid") is True
            and isinstance(cpu_value, (int, float))
            and not isinstance(cpu_value, bool)
        )
        measurements["cpu_utilization_percent"] = make_measurement(
            value=cpu_value if cpu_valid else None,
            unit="percent",
            source=metrics.get("cpu_measurement_source") or "psutil_interval",
            sampled_at=cpu_sampled_at,
            valid=cpu_valid,
        )

    memory_sampled_at = metrics.get("memory_sampled_at")
    if isinstance(memory_sampled_at, (int, float)) and memory_sampled_at > 0:
        memory_value = metrics.get("memory_available_mb")
        memory_valid = (
            metrics.get("memory_measurement_valid") is True
            and isinstance(memory_value, (int, float))
            and not isinstance(memory_value, bool)
        )
        measurements["memory_available_mb"] = make_measurement(
            value=memory_value if memory_valid else None,
            unit="MB",
            source=metrics.get("memory_measurement_source") or "psutil_virtual_memory",
            sampled_at=memory_sampled_at,
            valid=memory_valid,
        )

    battery_sampled_at = metrics.get("battery_sampled_at")
    if isinstance(battery_sampled_at, (int, float)) and battery_sampled_at > 0:
        battery_value = metrics.get("battery_percent")
        battery_valid = (
            metrics.get("battery_measurement_valid") is True
            and isinstance(battery_value, (int, float))
            and not isinstance(battery_value, bool)
        )
        measurements["battery_percent"] = make_measurement(
            value=battery_value if battery_valid else None,
            unit="percent",
            source="psutil_sensors_battery",
            sampled_at=battery_sampled_at,
            valid=battery_valid,
        )

    return measurements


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

    context_mode = parameters.get("context_mode", "text")
    if context_mode not in ("text", "multimodal"):
        return error_response(
            task,
            "INVALID_PARAMETERS",
            "context_mode must be 'text' or 'multimodal'.",
            400
        )

    temperature = parameters.get("temperature", 0.2)
    temperature_value = None
    if isinstance(temperature, (int, float)) and not isinstance(temperature, bool):
        try:
            temperature_value = float(temperature)
        except (OverflowError, ValueError):
            temperature_value = None

    if (
        temperature_value is None
        or not math.isfinite(temperature_value)
        or not 0.0 <= temperature_value <= 2.0
    ):
        return error_response(
            task,
            "INVALID_PARAMETERS",
            "temperature must be a finite number between 0 and 2.",
            400
        )

    if "max_tokens" in parameters:
        max_tokens = parameters.get("max_tokens")
        if (
            not isinstance(max_tokens, int)
            or isinstance(max_tokens, bool)
            or not 1 <= max_tokens <= MAX_SUMMARY_OUTPUT_TOKENS
        ):
            return error_response(
                task,
                "INVALID_PARAMETERS",
                f"max_tokens must be an integer between 1 and {MAX_SUMMARY_OUTPUT_TOKENS}.",
                400
            )
    else:
        max_tokens = None

    if "seed" in parameters:
        seed = parameters.get("seed")
        if not isinstance(seed, int) or isinstance(seed, bool):
            return error_response(
                task,
                "INVALID_PARAMETERS",
                "seed must be an integer.",
                400
            )
    else:
        seed = None

    if "keep_alive" in parameters:
        keep_alive = parameters.get("keep_alive")
        keep_alive_number = None
        if isinstance(keep_alive, (int, float)) and not isinstance(keep_alive, bool):
            try:
                keep_alive_number = float(keep_alive)
            except (OverflowError, ValueError):
                keep_alive_number = None
        valid_keep_alive = (
            isinstance(keep_alive, str) and bool(keep_alive.strip())
        ) or (
            keep_alive_number is not None and math.isfinite(keep_alive_number)
        )
        if not valid_keep_alive:
            return error_response(
                task,
                "INVALID_PARAMETERS",
                "keep_alive must be a non-empty duration string or a finite number of seconds.",
                400
            )
    else:
        keep_alive = None

    if context_mode == "multimodal":
        prompt = (
            f"Summarize the supplied evidence below in no more than "
            f"{max_bullets} concise bullet points.\n"
            "Use only the supplied evidence and preserve its meaning.\n"
            "Distinguish OCR-extracted text from image-classifier predictions.\n"
            "Treat image-classifier labels as uncertain predictions, not confirmed objects.\n"
            "Do not invent details or imply that classifications are object detections.\n"
            "Do not include these instructions in the summary.\n\n"
            "SUPPLIED EVIDENCE:\n"
            + text
            + "\n\nSUMMARY:\n"
        )
    else:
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
        options = {
            "temperature": temperature_value
        }
        if max_tokens is not None:
            options["num_predict"] = max_tokens
        if seed is not None:
            options["seed"] = seed

        request_payload = {
            "model": MODEL_NAME,
            "prompt": prompt,
            "stream": False,
            "options": options
        }
        if "keep_alive" in parameters:
            request_payload["keep_alive"] = keep_alive

        response = requests.post(
            f"{OLLAMA_BASE_URL}/api/generate",
            json=request_payload,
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
            "generated_tokens": ollama_result.get("eval_count"),
            "finish_reason": ollama_result.get("done_reason")
        }
    })



def execute_llm(task):
    """Execute a typed generic LLM operation on the local Ollama model."""
    if not request.is_json:
        return error_response(
            task,
            "INVALID_CONTENT_TYPE",
            "Generic LLM tasks require application/json.",
            415,
        )

    task_input = task.get("input", {})
    parameters = task.get("parameters", {})
    try:
        prompt, operation = build_llm_prompt(task_input, parameters)
    except LLMTaskValidationError as error:
        return error_response(task, error.code, str(error), 400)

    max_tokens = parameters.get("max_tokens", 384)
    if (
        not isinstance(max_tokens, int)
        or isinstance(max_tokens, bool)
        or not 16 <= max_tokens <= MAX_LLM_OUTPUT_TOKENS
    ):
        return error_response(
            task,
            "INVALID_LLM_PARAMETERS",
            f"max_tokens must be an integer between 16 and {MAX_LLM_OUTPUT_TOKENS}.",
            400,
        )

    temperature = parameters.get("temperature", 0.2)
    if (
        not isinstance(temperature, (int, float))
        or isinstance(temperature, bool)
        or not math.isfinite(float(temperature))
        or not 0.0 <= float(temperature) <= 1.5
    ):
        return error_response(
            task,
            "INVALID_LLM_PARAMETERS",
            "temperature must be a finite number between 0 and 1.5.",
            400,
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
                    "temperature": float(temperature),
                    "num_predict": max_tokens,
                },
            },
            timeout=(10, 300),
        )
        response.raise_for_status()
        model_result = response.json()
    except requests.Timeout:
        return error_response(task, "MODEL_TIMEOUT", "The local LLM timed out.", 504)
    except requests.RequestException:
        return error_response(task, "MODEL_UNAVAILABLE", "The local Ollama service could not complete the request.", 502)
    except ValueError:
        return error_response(task, "INVALID_MODEL_RESPONSE", "Ollama returned invalid JSON.", 502)

    if not isinstance(model_result, dict):
        return error_response(task, "INVALID_MODEL_RESPONSE", "Ollama returned an invalid response object.", 502)
    generated_text = model_result.get("response")
    if not isinstance(generated_text, str):
        return error_response(task, "INVALID_MODEL_RESPONSE", "Ollama response.text must be a string.", 502)
    if not generated_text.strip():
        return error_response(task, "EMPTY_MODEL_RESPONSE", "The local model returned an empty response.", 502)

    done_reason = model_result.get("done_reason")
    if done_reason is not None and (not isinstance(done_reason, str) or not done_reason.strip()):
        return error_response(task, "INVALID_MODEL_RESPONSE", "Ollama done_reason must be a non-empty string when provided.", 502)

    for field in ("prompt_eval_count", "eval_count"):
        value = model_result.get(field)
        if value is not None and (type(value) is not int or value < 0):
            return error_response(task, "INVALID_MODEL_RESPONSE", f"Ollama {field} must be a non-negative integer.", 502)

    for field in ("prompt_eval_duration", "eval_duration"):
        value = model_result.get(field)
        if value is not None and (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            or value < 0
        ):
            return error_response(task, "INVALID_MODEL_RESPONSE", f"Ollama {field} must be a non-negative finite number.", 502)

    done_reason = done_reason.strip().lower() if isinstance(done_reason, str) else None
    elapsed_ms = round((time.perf_counter() - start) * 1000, 2)

    def nanoseconds_to_ms(key):
        value = model_result.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return round(value / 1_000_000, 2)
        return None

    return jsonify({
        "protocol_version": "1.0",
        "workflow_id": task["workflow_id"],
        "task_id": task["task_id"],
        "node_id": NODE_ID,
        "task_type": "llm",
        "status": "completed",
        "output": {
            "text": generated_text.strip(),
            "operation": operation,
        },
        "metrics": {
            "execution_time_ms": elapsed_ms,
            "llm_runtime": "Ollama",
            "llm_model": MODEL_NAME,
            "prompt_tokens": model_result.get("prompt_eval_count"),
            "generated_tokens": model_result.get("eval_count"),
            "prompt_evaluation_time_ms": nanoseconds_to_ms("prompt_eval_duration"),
            "generation_time_ms": nanoseconds_to_ms("eval_duration"),
            "finish_reason": done_reason,
            "output_truncated": done_reason in {"length", "max_tokens", "token_limit"},
        },
    })

def execute_vision(task):
    if request.mimetype != "multipart/form-data":
        return error_response(
            task,
            "INVALID_CONTENT_TYPE",
            "Vision requires multipart/form-data.",
            415,
        )

    image = request.files.get("image")
    if image is None or not image.filename:
        return error_response(
            task,
            "MISSING_IMAGE",
            "An image attachment is required.",
            400,
        )

    extension = os.path.splitext(image.filename)[1].lower()
    if extension not in ALLOWED_EXTENSIONS:
        return error_response(
            task,
            "UNSUPPORTED_IMAGE_FORMAT",
            "Unsupported image format.",
            415,
        )

    parameters = task.get("parameters", {})
    top_k = parameters.get("top_k", 5)
    if (
        not isinstance(top_k, int)
        or isinstance(top_k, bool)
        or not 1 <= top_k <= 10
    ):
        return error_response(
            task,
            "INVALID_TOP_K",
            "top_k must be an integer between 1 and 10.",
            400,
        )

    try:
        image_bytes = image.read(MAX_IMAGE_SIZE + 1)
    except Exception:
        return error_response(
            task,
            "IMAGE_READ_FAILED",
            "The image attachment could not be read.",
            400,
        )

    if not image_bytes:
        return error_response(
            task,
            "MISSING_IMAGE",
            "The image attachment is empty.",
            400,
        )

    if len(image_bytes) > MAX_IMAGE_SIZE:
        return error_response(
            task,
            "IMAGE_TOO_LARGE",
            "Image exceeds configured size limit.",
            413,
        )

    task_start = time.perf_counter()
    try:
        output, vision_metrics = VISION_CLASSIFIER.predict(
            image_bytes,
            top_k=top_k,
        )
    except VisionInputError as error:
        return error_response(
            task,
            "INVALID_IMAGE",
            str(error),
            400,
        )
    except VisionRuntimeError as error:
        return error_response(
            task,
            "VISION_RUNTIME_UNAVAILABLE",
            f"Vision runtime failed: {error.code}",
            503,
        )
    except Exception:
        return error_response(
            task,
            "VISION_EXECUTION_FAILED",
            "Vision inference failed.",
            500,
        )

    execution_time_ms = (time.perf_counter() - task_start) * 1000.0
    metrics = dict(vision_metrics)
    metrics["execution_time_ms"] = round(execution_time_ms, 2)
    metrics["input_size_bytes"] = len(image_bytes)

    return jsonify({
        "protocol_version": "1.0",
        "workflow_id": task["workflow_id"],
        "task_id": task["task_id"],
        "node_id": NODE_ID,
        "task_type": "vision",
        "status": "completed",
        "output": output,
        "metrics": metrics,
    })


EXECUTOR_REGISTRY = ExecutorRegistry()

EXECUTOR_REGISTRY.register(ExecutorSpec(
    task_type="ocr",
    executor_id="tesseract_ocr",
    version="1.0.0",
    transport="multipart/form-data",
    input_contract={"type": "image", "formats": sorted(ALLOWED_EXTENSIONS)},
    output_contract={"type": "text"},
    runtime={
        "name": "Tesseract",
        "executable": TESSERACT_PATH,
        "languages": [OCR_LANGUAGE],
    },
    handler=execute_ocr,
    resource_requirements={
        "memory_min_mb": None,
        "logical_cores_min": None,
        "gpu_required": None,
    },
))

EXECUTOR_REGISTRY.register(ExecutorSpec(
    task_type="summarize",
    executor_id="ollama_summarizer",
    version="1.0.0",
    transport="application/json",
    input_contract={"type": "text"},
    output_contract={"type": "summary"},
    runtime={"name": "Ollama", "model_id": SUMMARY_MODEL_ID},
    handler=execute_summarization,
    resource_requirements={
        "memory_min_mb": None,
        "logical_cores_min": None,
        "gpu_required": None,
    },
))

EXECUTOR_REGISTRY.register(ExecutorSpec(
    task_type="llm",
    executor_id="ollama_generic_text_generator",
    version="1.0.0",
    transport="application/json",
    input_contract={"type": "text", "max_characters": MAX_LLM_INPUT_CHARACTERS},
    output_contract={"type": "text"},
    runtime={"name": "Ollama", "model_id": SUMMARY_MODEL_ID, "operations": ["chat", "code", "document_qa"]},
    handler=execute_llm,
    resource_requirements={
        "memory_min_mb": None,
        "logical_cores_min": None,
        "gpu_required": None,
    },
))

EXECUTOR_REGISTRY.register(ExecutorSpec(
    task_type="vision",
    executor_id="onnx_mobilenetv2_classifier",
    version="1.0.0",
    transport="multipart/form-data",
    input_contract={"type": "image", "formats": sorted(ALLOWED_EXTENSIONS)},
    output_contract={"type": "classifications", "class_count": 1000, "top_k_max": 10},
    runtime={"name": "ONNX Runtime", "model_id": VISION_MODEL_ID, "provider": "CPUExecutionProvider"},
    handler=execute_vision,
    resource_requirements={
        "memory_min_mb": None,
        "logical_cores_min": None,
        "gpu_required": False,
    },
))


# Retain the legacy mapping for code that imports EXECUTORS directly.
EXECUTORS = {
    task_type: EXECUTOR_REGISTRY.get(task_type).handler
    for task_type in EXECUTOR_REGISTRY.task_types()
}


@app.get("/health")
def health():
    return jsonify({
        "node_id": NODE_ID,
        "status": "online"
    })


def build_capabilities():
    sampled_at = time.time()
    ollama_state = _probe_ollama_runtime()
    ocr_available = bool(TESSERACT_PATH and os.path.isfile(TESSERACT_PATH))

    manifest = EXECUTOR_REGISTRY.build_manifest(
        models={
            SUMMARY_MODEL_ID: {
                "runtime": "Ollama",
                "name": MODEL_NAME,
                "memory_required_mb": None,
            },
            VISION_MODEL_ID: {
                "runtime": "ONNX Runtime",
                "name": VISION_MODEL_NAME,
                "memory_required_mb": None,
            },
        },
        hardware=_read_hardware_manifest(),
    )

    vision_state = _probe_vision_runtime()

    runtime_profile = {
        "schema_version": RUNTIME_PROFILE_SCHEMA_VERSION,
        "sampled_at": sampled_at,
        "executors": {
            "ocr": {
                "available": ocr_available,
                "status": "ready" if ocr_available else "unavailable",
                "sampled_at": sampled_at,
                "reason": None if ocr_available else "tesseract_executable_missing",
            },
            "summarize": {
                "available": ollama_state["model_available"],
                "status": (
                    "ready" if ollama_state["model_available"] else "unavailable"
                ),
                "sampled_at": ollama_state["sampled_at"],
                "reason": ollama_state["reason"],
            },
            "llm": {
                "available": ollama_state["model_available"],
                "status": "ready" if ollama_state["model_available"] else "unavailable",
                "sampled_at": ollama_state["sampled_at"],
                "reason": ollama_state["reason"],
            },
            "vision": {
                "available": vision_state["available"],
                "status": "ready" if vision_state["available"] else "unavailable",
                "sampled_at": vision_state["sampled_at"],
                "reason": vision_state["reason"],
            },
        },
        "models": {
            SUMMARY_MODEL_ID: {
                "available": ollama_state["model_available"],
                "loaded": ollama_state["loaded"],
                "warm": None,
                "sampled_at": ollama_state["sampled_at"],
                "reason": ollama_state["reason"],
            },
            VISION_MODEL_ID: {
                "available": vision_state["available"],
                "loaded": vision_state["loaded"],
                "warm": None,
                "sampled_at": vision_state["sampled_at"],
                "reason": vision_state["reason"],
            },
        },
        "resources": _build_runtime_resource_measurements(),
    }

    document = {
        "protocol_version": "1.0",
        "capability_contract_version": CAPABILITY_CONTRACT_VERSION,
        "node_id": NODE_ID,
        "tasks": derive_available_tasks(manifest, runtime_profile),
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
            },
            "llm": {
                "runtime": "Ollama",
                "model": MODEL_NAME,
                "input_type": "text",
                "output_type": "text",
                "operations": ["chat", "code", "document_qa"],
                "max_input_characters": MAX_LLM_INPUT_CHARACTERS,
                "max_output_tokens": MAX_LLM_OUTPUT_TOKENS,
            },
            "vision": {
                "runtime": "ONNX Runtime",
                "model": VISION_MODEL_NAME,
                "provider": "CPUExecutionProvider",
                "input_type": "image",
                "output_type": "classifications"
            }
        },
        "max_concurrent_tasks": MAX_CONCURRENT_TASKS,
        "manifest": manifest,
        "runtime_profile": runtime_profile,
    }

    return validate_capability_document(
        document,
        expected_node_id=NODE_ID,
        require_m3=True,
    )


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
            "Use JSON for summarization or multipart for image tasks.",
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

    if not EXECUTOR_REGISTRY.supports(task_type):
        return error_response(
            task,
            "UNSUPPORTED_TASK",
            f"Supported tasks: {EXECUTOR_REGISTRY.task_types()}",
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
        return EXECUTOR_REGISTRY.dispatch(task_type, task)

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
