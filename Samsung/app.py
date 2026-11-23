
import os
import re
import json
import time
import threading
import subprocess
import tempfile
import requests
import copy
import platform
import shutil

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


app = Flask(__name__)

CONFIG = load_config()

NODE_ID = CONFIG["worker"]["node_id"]
API_TOKEN = CONFIG["cluster"]["api_token"]

WORKER_PORT = CONFIG["worker"]["port"]

HEARTBEAT_INTERVAL = 5
METRICS_REFRESH_INTERVAL = 5
BATTERY_REFRESH_INTERVAL = 60
MAX_CONCURRENT_TASKS = 1

OCR_CONFIG = CONFIG["ocr"]

OCR_LANGUAGE = OCR_CONFIG["language"]
DEFAULT_PSM = OCR_CONFIG["page_segmentation_mode"]
MAX_IMAGE_SIZE = OCR_CONFIG["max_image_size_mb"] * 1024 * 1024

ALLOWED_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".tif", ".tiff", ".bmp"
}

app.config["MAX_CONTENT_LENGTH"] = MAX_IMAGE_SIZE + 65536

task_slots = threading.BoundedSemaphore(MAX_CONCURRENT_TASKS)


_WORKER_CPU_PREVIOUS = None
_WORKER_CPU_LOCK = threading.Lock()

_RESOURCE_METRICS_CACHE = {}
_RESOURCE_METRICS_LOCK = threading.Lock()


def read_worker_cpu_time_seconds():
    try:
        cpu_times = os.times()
        return (
            cpu_times.user
            + cpu_times.system
            + cpu_times.children_user
            + cpu_times.children_system
        )
    except (AttributeError, OSError):
        return None


def read_cpu_metrics():
    global _WORKER_CPU_PREVIOUS

    logical_cores = os.cpu_count()
    current_cpu_seconds = read_worker_cpu_time_seconds()
    sampled_monotonic = time.monotonic()

    result = {
        "worker_cpu_time_seconds": None,
        "worker_cpu_utilization_percent_one_core": None,
        "worker_cpu_utilization_percent_device_capacity": None,
        "worker_cpu_logical_cores": logical_cores,
        "worker_cpu_measurement_source": "os_times_process_plus_terminated_children",
        "worker_cpu_measurement_scope": "worker_process_and_terminated_child_processes",
        "worker_cpu_measurement_valid": False,
        "worker_cpu_sample_interval_seconds": None
    }

    if current_cpu_seconds is None:
        return result

    with _WORKER_CPU_LOCK:
        previous = _WORKER_CPU_PREVIOUS
        _WORKER_CPU_PREVIOUS = (current_cpu_seconds, sampled_monotonic)

    if previous is None:
        return result

    previous_cpu_seconds, previous_sampled_monotonic = previous
    cpu_delta = current_cpu_seconds - previous_cpu_seconds
    interval_seconds = sampled_monotonic - previous_sampled_monotonic

    if cpu_delta < 0 or interval_seconds <= 0:
        return result

    one_core_percent = (cpu_delta / interval_seconds) * 100
    device_capacity_percent = (
        one_core_percent / logical_cores
        if isinstance(logical_cores, int) and logical_cores > 0
        else None
    )

    result.update({
        "worker_cpu_time_seconds": round(cpu_delta, 4),
        "worker_cpu_utilization_percent_one_core": round(one_core_percent, 2),
        "worker_cpu_utilization_percent_device_capacity": (
            round(device_capacity_percent, 2)
            if device_capacity_percent is not None
            else None
        ),
        "worker_cpu_measurement_valid": True,
        "worker_cpu_sample_interval_seconds": round(interval_seconds, 3)
    })

    return result

def read_memory_metrics():
    memory_info = {}

    try:
        with open("/proc/meminfo", "r") as file:
            for line in file:
                parts = line.split()

                if len(parts) >= 2:
                    memory_info[parts[0].rstrip(":")] = int(
                        parts[1]
                    )

    except (OSError, ValueError):
        return {
            "memory_total_mb": None,
            "memory_available_mb": None,
            "memory_used_percent": None
        }

    total_kb = memory_info.get("MemTotal")
    available_kb = memory_info.get("MemAvailable")

    if available_kb is None:
        available_kb = memory_info.get("MemFree")

    if not total_kb or available_kb is None:
        return {
            "memory_total_mb": None,
            "memory_available_mb": None,
            "memory_used_percent": None
        }

    total_mb = round(total_kb / 1024, 2)
    available_mb = round(available_kb / 1024, 2)

    used_percent = round(
        (total_kb - available_kb) / total_kb * 100,
        2
    )

    return {
        "memory_total_mb": total_mb,
        "memory_available_mb": available_mb,
        "memory_used_percent": used_percent
    }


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

        metrics = {
            "battery_api_available": False,
            "battery_measurement_valid": False,
            "battery_present": None,
            "battery_percent": None,
            "battery_status": None,
            "battery_health": None,
            "battery_plugged": None,
            "battery_temperature_c": None,
            "battery_voltage_mv": None,
            "battery_current_ua": None,
            "battery_cycle_count": None
        }

        sampled_at_epoch = time.time()

        try:
            result = subprocess.run(
                ["termux-battery-status"],
                capture_output=True,
                text=True,
                timeout=4,
                check=False
            )

            if result.returncode == 0:
                battery = json.loads(result.stdout)

                plugged_value = battery.get("plugged")
                if isinstance(plugged_value, str):
                    plugged = plugged_value.upper() not in (
                        "", "UNPLUGGED", "NONE", "UNKNOWN"
                    )
                elif isinstance(plugged_value, bool):
                    plugged = plugged_value
                else:
                    plugged = None

                percent = battery.get("percentage")
                metrics.update({
                    "battery_api_available": True,
                    "battery_measurement_valid": isinstance(percent, (int, float)),
                    "battery_present": battery.get("present"),
                    "battery_percent": percent,
                    "battery_status": battery.get("status"),
                    "battery_health": battery.get("health"),
                    "battery_plugged": plugged,
                    "battery_temperature_c": battery.get("temperature"),
                    "battery_voltage_mv": battery.get("voltage"),
                    "battery_current_ua": battery.get("current"),
                    "battery_cycle_count": battery.get("cycle")
                })

        except (OSError, ValueError, subprocess.SubprocessError):
            pass

        metrics["battery_sampled_at"] = sampled_at_epoch
        metrics["battery_age_seconds"] = 0.0

        _BATTERY_CACHE["sampled_at_monotonic"] = now_monotonic
        _BATTERY_CACHE["sampled_at_epoch"] = sampled_at_epoch
        _BATTERY_CACHE["metrics"] = dict(metrics)

        return metrics


def get_system_metrics():
    sampled_at = time.time()

    worker_cpu_metrics = read_cpu_metrics()
    worker_cpu_metrics["worker_cpu_sampled_at"] = sampled_at

    memory_metrics = read_memory_metrics()
    memory_valid = all(
        memory_metrics.get(field) is not None
        for field in (
            "memory_total_mb",
            "memory_available_mb",
            "memory_used_percent"
        )
    )

    metrics = {
        "telemetry_schema_version": 2,
        "cpu_utilization_percent": None,
        "cpu_logical_cores": os.cpu_count(),
        "cpu_measurement_source": None,
        "cpu_measurement_valid": False,
        "cpu_measurement_unavailable_reason": "Android restricts system-wide /proc/stat access to this Termux process",
        "cpu_sample_interval_seconds": None,
        "cpu_sampled_at": None,
        "memory_total_mb": memory_metrics["memory_total_mb"],
        "memory_available_mb": memory_metrics["memory_available_mb"],
        "memory_used_percent": memory_metrics["memory_used_percent"],
        "memory_measurement_source": "proc_meminfo",
        "memory_measurement_valid": memory_valid,
        "memory_sampled_at": sampled_at,
        "metrics_sampled_at": sampled_at
    }

    metrics.update(worker_cpu_metrics)
    metrics.update(read_battery_metrics())
    with _RESOURCE_METRICS_LOCK:
        _RESOURCE_METRICS_CACHE.clear()
        _RESOURCE_METRICS_CACHE.update(copy.deepcopy(metrics))
    return metrics


def error_response(task, code, message, http_status):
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


@app.get("/health")
def health():
    return jsonify({
        "node_id": NODE_ID,
        "status": "online"
    })


def _read_hardware_manifest():
    try:
        architecture = platform.machine() or None
    except (OSError, RuntimeError):
        architecture = None

    logical_cores = os.cpu_count()
    if not isinstance(logical_cores, int) or isinstance(logical_cores, bool) or logical_cores <= 0:
        logical_cores = None

    memory_total_mb = read_memory_metrics().get("memory_total_mb")
    if not isinstance(memory_total_mb, (int, float)) or isinstance(memory_total_mb, bool) or memory_total_mb <= 0:
        memory_total_mb = None

    return {
        "architecture": architecture,
        "logical_cores": logical_cores,
        "memory_total_mb": memory_total_mb,
        "gpu": {"status": "unused"},
    }


def _build_runtime_resource_measurements():
    with _RESOURCE_METRICS_LOCK:
        metrics = copy.deepcopy(_RESOURCE_METRICS_CACHE)

    measurements = {}
    definitions = (
        (
            "worker_cpu_utilization_percent_device_capacity",
            "worker_cpu_utilization_percent_device_capacity",
            "percent",
            "worker_cpu_measurement_source",
            "worker_cpu_sampled_at",
            "worker_cpu_measurement_valid",
            "os_times_process_plus_terminated_children",
        ),
        (
            "memory_available_mb",
            "memory_available_mb",
            "MB",
            "memory_measurement_source",
            "memory_sampled_at",
            "memory_measurement_valid",
            "proc_meminfo",
        ),
        (
            "battery_percent",
            "battery_percent",
            "percent",
            None,
            "battery_sampled_at",
            "battery_measurement_valid",
            "termux-battery-status",
        ),
    )

    for name, value_key, unit, source_key, timestamp_key, valid_key, fallback_source in definitions:
        sampled_at = metrics.get(timestamp_key)
        if not isinstance(sampled_at, (int, float)) or isinstance(sampled_at, bool) or sampled_at <= 0:
            continue
        value = metrics.get(value_key)
        valid = (
            metrics.get(valid_key) is True
            and isinstance(value, (int, float))
            and not isinstance(value, bool)
        )
        source = metrics.get(source_key) if source_key else fallback_source
        measurements[name] = make_measurement(
            value=value if valid else None,
            unit=unit,
            source=source or fallback_source,
            sampled_at=sampled_at,
            valid=valid,
        )

    return measurements


def build_capabilities():
    sampled_at = time.time()
    tesseract_available = shutil.which("tesseract") is not None

    manifest = EXECUTOR_REGISTRY.build_manifest(
        models={},
        hardware=_read_hardware_manifest(),
    )
    runtime_profile = {
        "schema_version": RUNTIME_PROFILE_SCHEMA_VERSION,
        "sampled_at": sampled_at,
        "executors": {
            "ocr": {
                "available": tesseract_available,
                "status": "ready" if tesseract_available else "unavailable",
                "sampled_at": sampled_at,
                "reason": None if tesseract_available else "tesseract_not_found",
            }
        },
        "models": {},
        "resources": _build_runtime_resource_measurements(),
    }
    tasks = derive_available_tasks(manifest, runtime_profile)
    document = {
        "protocol_version": "1.0",
        "capability_contract_version": CAPABILITY_CONTRACT_VERSION,
        "node_id": NODE_ID,
        "tasks": tasks,
        "engines": {
            "ocr": {
                "runtime": "Tesseract",
                "languages": [OCR_LANGUAGE],
                "input_type": "image",
                "output_type": "text",
            }
        },
        "manifest": manifest,
        "runtime_profile": runtime_profile,
        "max_concurrent_tasks": MAX_CONCURRENT_TASKS,
        "max_image_size_bytes": MAX_IMAGE_SIZE,
    }
    return validate_capability_document(
        document,
        expected_node_id=NODE_ID,
        require_m3=True,
    )


@app.get("/capabilities")
def capabilities():
    return jsonify(build_capabilities())


def execute_ocr_task(task):
    workflow_id = task.get("workflow_id")
    task_id = task.get("task_id")
    task_type = task.get("task_type")
    task_input = task.get("input", {})
    parameters = task.get("parameters", {})

    psm = parameters.get("page_segmentation_mode", DEFAULT_PSM)

    if (
        not isinstance(psm, int)
        or isinstance(psm, bool)
        or not 0 <= psm <= 13
    ):
        return error_response(
            task,
            "INVALID_PARAMETERS",
            "Page segmentation mode must be an integer from 0 to 13.",
            400
        )

    language = parameters.get("language", OCR_LANGUAGE)

    if (
        not isinstance(language, str)
        or not re.fullmatch(r"[A-Za-z0-9_]+", language)
    ):
        return error_response(
            task,
            "INVALID_PARAMETERS",
            "Invalid OCR language identifier.",
            400
        )

    image = request.files.get("image")

    if image is None or not image.filename:
        return error_response(
            task,
            "MISSING_IMAGE",
            "An image attachment is required.",
            400
        )

    original_extension = os.path.splitext(image.filename)[1].lower()

    mime_extensions = {
        "image/jpeg": ".jpg",
        "image/png": ".png",
        "image/tiff": ".tif",
        "image/bmp": ".bmp"
    }

    suffix = original_extension

    if suffix not in ALLOWED_EXTENSIONS:
        suffix = mime_extensions.get(image.mimetype)

    if suffix not in ALLOWED_EXTENSIONS:
        return error_response(
            task,
            "UNSUPPORTED_IMAGE_FORMAT",
            "Supported formats: JPEG, PNG, TIFF and BMP.",
            415
        )

    if not task_slots.acquire(blocking=False):
        return error_response(
            task,
            "WORKER_BUSY",
            "Worker has reached its concurrent task limit.",
            429
        )

    task_start = time.perf_counter()
    temp_path = None

    try:
        with tempfile.NamedTemporaryFile(
            suffix=suffix,
            dir=os.path.expanduser("~"),
            delete=False
        ) as temp:
            temp_path = temp.name

        image_save_start = time.perf_counter()
        image.save(temp_path)

        image_save_time_ms = round(
            (time.perf_counter() - image_save_start) * 1000,
            2
        )

        input_size_bytes = os.path.getsize(temp_path)

        if input_size_bytes > MAX_IMAGE_SIZE:
            return error_response(
                task,
                "IMAGE_TOO_LARGE",
                "Image exceeds the configured size limit.",
                413
            )

        engine_cpu_before = read_worker_cpu_time_seconds()
        engine_start = time.perf_counter()

        result = subprocess.run(
            [
                "tesseract",
                temp_path,
                "stdout",
                "-l",
                language,
                "--psm",
                str(psm)
            ],
            capture_output=True,
            text=True,
            timeout=60
        )

        engine_elapsed_seconds = time.perf_counter() - engine_start
        engine_execution_time_ms = round(
            engine_elapsed_seconds * 1000,
            2
        )
        engine_cpu_after = read_worker_cpu_time_seconds()

        engine_cpu_delta = None
        engine_cpu_one_core_percent = None
        engine_cpu_device_capacity_percent = None

        if (
            engine_cpu_before is not None
            and engine_cpu_after is not None
            and engine_cpu_after >= engine_cpu_before
            and engine_elapsed_seconds > 0
        ):
            engine_cpu_delta = engine_cpu_after - engine_cpu_before
            engine_cpu_one_core_percent = round(
                (engine_cpu_delta / engine_elapsed_seconds) * 100,
                2
            )
            logical_cores = os.cpu_count()
            if isinstance(logical_cores, int) and logical_cores > 0:
                engine_cpu_device_capacity_percent = round(
                    engine_cpu_one_core_percent / logical_cores,
                    2
                )

        if result.returncode != 0:
            return error_response(
                task,
                "OCR_EXECUTION_FAILED",
                result.stderr[-1000:] or "Tesseract returned an error.",
                500
            )

        extracted_text = result.stdout.strip()

        total_execution_time_ms = round(
            (time.perf_counter() - task_start) * 1000,
            2
        )

        return jsonify({
            "protocol_version": "1.0",
            "workflow_id": workflow_id,
            "task_id": task_id,
            "node_id": NODE_ID,
            "task_type": "ocr",
            "status": "completed",
            "output": {
                "text": extracted_text
            },
            "metrics": {
                "execution_time_ms": total_execution_time_ms,
                "engine_execution_time_ms": engine_execution_time_ms,
                "worker_cpu_time_seconds": (
                    round(engine_cpu_delta, 4)
                    if engine_cpu_delta is not None
                    else None
                ),
                "worker_cpu_utilization_percent_one_core": engine_cpu_one_core_percent,
                "worker_cpu_utilization_percent_device_capacity": engine_cpu_device_capacity_percent,
                "worker_cpu_logical_cores": os.cpu_count(),
                "worker_cpu_measurement_source": "os_times_process_plus_terminated_children",
                "worker_cpu_measurement_scope": "worker_process_and_terminated_child_processes_during_ocr_window",
                "worker_cpu_measurement_valid": engine_cpu_delta is not None,
                "image_save_time_ms": image_save_time_ms,
                "input_size_bytes": input_size_bytes
            }
        })

    except subprocess.TimeoutExpired:
        return error_response(
            task,
            "OCR_TIMEOUT",
            "Tesseract did not complete within 60 seconds.",
            504
        )

    except OSError as error:
        return error_response(
            task,
            "WORKER_EXECUTION_ERROR",
            str(error),
            500
        )

    finally:
        task_slots.release()

        if temp_path and os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass


EXECUTOR_REGISTRY = ExecutorRegistry()
EXECUTOR_REGISTRY.register(ExecutorSpec(
    task_type="ocr",
    executor_id="tesseract_ocr",
    version="1.0.0",
    transport="multipart/form-data",
    input_contract={"type": "image", "formats": sorted(ALLOWED_EXTENSIONS)},
    output_contract={"type": "text"},
    runtime={"name": "Tesseract", "executable": "tesseract", "languages": [OCR_LANGUAGE]},
    handler=execute_ocr_task,
    resource_requirements={"memory_min_mb": None, "logical_cores_min": None, "gpu_required": False},
))


@app.post("/execute")
def execute():
    if request.headers.get("X-MeshBrain-Token") != API_TOKEN:
        return jsonify({
            "error": "Unauthorized"
        }), 401

    if request.mimetype != "multipart/form-data":
        return error_response(
            {},
            "INVALID_CONTENT_TYPE",
            "OCR tasks require multipart/form-data.",
            415
        )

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

    if not isinstance(task, dict):
        return error_response(
            {},
            "INVALID_TASK_ENVELOPE",
            "Task envelope must be a JSON object.",
            400
        )

    if task.get("protocol_version") != "1.0":
        return error_response(
            task,
            "UNSUPPORTED_PROTOCOL",
            "Expected protocol version 1.0.",
            400
        )

    workflow_id = task.get("workflow_id")
    task_id = task.get("task_id")

    if not isinstance(workflow_id, str) or not workflow_id.strip():
        return error_response(
            task,
            "INVALID_WORKFLOW_ID",
            "A valid workflow_id is required.",
            400
        )

    if not isinstance(task_id, str) or not task_id.strip():
        return error_response(
            task,
            "INVALID_TASK_ID",
            "A valid task_id is required.",
            400
        )

    if len(workflow_id) > 128 or len(task_id) > 128:
        return error_response(
            task,
            "INVALID_IDENTIFIER_LENGTH",
            "Workflow and task IDs cannot exceed 128 characters.",
            400
        )

    if task.get("task_type") != "ocr":
        return error_response(
            task,
            "UNSUPPORTED_TASK",
            "This worker supports only ocr.",
            400
        )

    if not isinstance(task.get("input", {}), dict):
        return error_response(
            task,
            "INVALID_INPUT",
            "Task input must be a JSON object.",
            400
        )

    if not isinstance(task.get("parameters", {}), dict):
        return error_response(
            task,
            "INVALID_PARAMETERS",
            "Task parameters must be a JSON object.",
            400
        )

    return EXECUTOR_REGISTRY.dispatch("ocr", task)


@app.errorhandler(413)
def file_too_large(error):
    return jsonify({
        "protocol_version": "1.0",
        "node_id": NODE_ID,
        "status": "failed",
        "error": {
            "code": "IMAGE_TOO_LARGE",
            "message": "Request exceeds the configured upload limit."
        }
    }), 413


if __name__ == "__main__":
    membership = WorkerMembership(
        config=CONFIG,
        metrics_provider=get_system_metrics,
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