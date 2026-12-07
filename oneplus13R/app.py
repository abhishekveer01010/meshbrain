
import os
import re
import json
import math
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
from meshbrain_llm import build_llm_prompt, LLMTaskValidationError


app = Flask(__name__)

CONFIG = load_config()

NODE_ID = CONFIG["worker"]["node_id"]
API_TOKEN = CONFIG["cluster"]["api_token"]

WORKER_PORT = CONFIG["worker"]["port"]

HEARTBEAT_INTERVAL = 5
METRICS_REFRESH_INTERVAL = 5
BATTERY_REFRESH_INTERVAL = 60
MAX_CONCURRENT_TASKS = 1

LLM_SERVER_URL = os.environ.get(
    "MESHBRAIN_LLM_SERVER_URL",
    "http://127.0.0.1:8080"
).rstrip("/")
LLM_MODEL_NAME = os.environ.get("MESHBRAIN_LLM_MODEL", "qwen2.5-1.5b")
LLM_BACKEND = os.environ.get("MESHBRAIN_LLM_BACKEND", "CPU")
LLM_CONTEXT_TOKENS = 1024
LLM_MAX_INPUT_CHARACTERS = 2200
LLM_DEFAULT_MAX_TOKENS = 128
LLM_MAX_OUTPUT_TOKENS = 256
GENERIC_LLM_MAX_INPUT_CHARACTERS = 1800
GENERIC_LLM_MAX_OUTPUT_TOKENS = 256
GENERIC_LLM_DEFAULT_OUTPUT_TOKENS = 128
LLM_CONNECT_TIMEOUT_SECONDS = 3
LLM_READ_TIMEOUT_SECONDS = 180
LLM_HEALTH_CACHE_SECONDS = 3

OCR_CONFIG = CONFIG["ocr"]

OCR_LANGUAGE = OCR_CONFIG["language"]
DEFAULT_PSM = OCR_CONFIG["page_segmentation_mode"]
MAX_IMAGE_SIZE = OCR_CONFIG["max_image_size_mb"] * 1024 * 1024

ALLOWED_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".tif", ".tiff", ".bmp"
}

app.config["MAX_CONTENT_LENGTH"] = MAX_IMAGE_SIZE + 65536

task_slots = threading.BoundedSemaphore(MAX_CONCURRENT_TASKS)

_LLM_HEALTH_CACHE = {"checked_at": 0.0, "healthy": False, "sampled_at": None}
_RESOURCE_METRICS_CACHE = {}
_RESOURCE_METRICS_LOCK = threading.Lock()
_LLM_HEALTH_LOCK = threading.Lock()


_WORKER_CPU_PREVIOUS = None
_WORKER_CPU_LOCK = threading.Lock()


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


def is_llm_server_healthy(force_refresh=False):
    now = time.monotonic()

    with _LLM_HEALTH_LOCK:
        cache_age = now - _LLM_HEALTH_CACHE["checked_at"]
        if (
            not force_refresh
            and _LLM_HEALTH_CACHE["checked_at"] > 0
            and cache_age < LLM_HEALTH_CACHE_SECONDS
        ):
            return _LLM_HEALTH_CACHE["healthy"]

    healthy = False
    try:
        response = requests.get(
            f"{LLM_SERVER_URL}/health",
            timeout=(1, LLM_CONNECT_TIMEOUT_SECONDS)
        )
        healthy = response.status_code == 200
    except requests.RequestException:
        healthy = False

    sampled_at = time.time()
    with _LLM_HEALTH_LOCK:
        _LLM_HEALTH_CACHE["checked_at"] = time.monotonic()
        _LLM_HEALTH_CACHE["healthy"] = healthy
        _LLM_HEALTH_CACHE["sampled_at"] = sampled_at

    return healthy


def _llm_runtime_snapshot(force_refresh=False):
    available = is_llm_server_healthy(force_refresh=force_refresh)
    with _LLM_HEALTH_LOCK:
        sampled_at = _LLM_HEALTH_CACHE.get("sampled_at")
    if not isinstance(sampled_at, (int, float)) or sampled_at <= 0:
        sampled_at = time.time()
    return {
        "available": available,
        "loaded": None,
        "warm": None,
        "sampled_at": sampled_at,
        "reason": None if available else "llm_server_unhealthy",
    }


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

    gpu_status = "unused" if str(LLM_BACKEND).strip().upper() == "CPU" else "unknown"
    return {
        "architecture": architecture,
        "logical_cores": logical_cores,
        "memory_total_mb": memory_total_mb,
        "gpu": {"status": gpu_status},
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


def build_capabilities(force_llm_refresh=False):
    llm_state = _llm_runtime_snapshot(force_refresh=force_llm_refresh)
    sampled_at = time.time()
    tesseract_available = shutil.which("tesseract") is not None

    manifest = EXECUTOR_REGISTRY.build_manifest(
        models={
            "summary_model": {
                "runtime": "llama.cpp",
                "name": LLM_MODEL_NAME,
                "memory_required_mb": None,
            }
        },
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
            },
            "summarize": {
                "available": llm_state["available"],
                "status": "ready" if llm_state["available"] else "unavailable",
                "sampled_at": llm_state["sampled_at"],
                "reason": llm_state["reason"],
            },
            "llm": {
                "available": llm_state["available"],
                "status": "ready" if llm_state["available"] else "unavailable",
                "sampled_at": llm_state["sampled_at"],
                "reason": llm_state["reason"],
            },
        },
        "models": {
            "summary_model": {
                "available": llm_state["available"],
                "loaded": None,
                "warm": None,
                "sampled_at": llm_state["sampled_at"],
                "reason": llm_state["reason"],
            }
        },
        "resources": _build_runtime_resource_measurements(),
    }

    tasks = derive_available_tasks(manifest, runtime_profile)
    engines = {
        "ocr": {
            "runtime": "Tesseract",
            "languages": [OCR_LANGUAGE],
            "input_type": "image",
            "output_type": "text",
        }
    }
    if llm_state["available"]:
        engines["summarize"] = {
            "runtime": "llama.cpp",
            "model": LLM_MODEL_NAME,
            "backend": LLM_BACKEND,
            "context_tokens": LLM_CONTEXT_TOKENS,
            "input_type": "text",
            "output_type": "summary",
        }
        engines["llm"] = {
            "runtime": "llama.cpp",
            "model": LLM_MODEL_NAME,
            "backend": LLM_BACKEND,
            "context_tokens": LLM_CONTEXT_TOKENS,
            "operations": ["chat", "code", "document_qa"],
            "max_input_characters": GENERIC_LLM_MAX_INPUT_CHARACTERS,
            "max_output_tokens": GENERIC_LLM_MAX_OUTPUT_TOKENS,
            "input_type": "text",
            "output_type": "text",
        }

    document = {
        "protocol_version": "1.0",
        "capability_contract_version": CAPABILITY_CONTRACT_VERSION,
        "node_id": NODE_ID,
        "tasks": tasks,
        "engines": engines,
        "manifest": manifest,
        "runtime_profile": runtime_profile,
        "max_concurrent_tasks": MAX_CONCURRENT_TASKS,
        "max_image_size_bytes": MAX_IMAGE_SIZE,
        "llm_available": llm_state["available"],
    }
    return validate_capability_document(
        document,
        expected_node_id=NODE_ID,
        require_m3=True,
    )


@app.get("/capabilities")
def capabilities():
    return jsonify(build_capabilities())


def membership_capabilities():
    return build_capabilities(force_llm_refresh=True)


def execute_summarization_task(task):
    task_input = task.get("input", {})
    parameters = task.get("parameters", {})
    text = task_input.get("text")

    if not isinstance(text, str) or not text.strip():
        return error_response(
            task,
            "MISSING_TEXT",
            "Non-empty input text is required for summarization.",
            400
        )

    if len(text) > LLM_MAX_INPUT_CHARACTERS:
        return error_response(
            task,
            "INPUT_TOO_LARGE_FOR_LOCAL_MODEL",
            f"Input exceeds the OnePlus local-model limit of {LLM_MAX_INPUT_CHARACTERS} characters. Shorten or preprocess it first.",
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
            "max_bullets must be an integer between 1 and 10.",
            400
        )

    max_tokens = parameters.get("max_tokens", LLM_DEFAULT_MAX_TOKENS)
    if (
        not isinstance(max_tokens, int)
        or isinstance(max_tokens, bool)
        or not 1 <= max_tokens <= LLM_MAX_OUTPUT_TOKENS
    ):
        return error_response(
            task,
            "INVALID_PARAMETERS",
            f"max_tokens must be an integer between 1 and {LLM_MAX_OUTPUT_TOKENS}.",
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

    if "cache_prompt" in parameters:
        cache_prompt = parameters.get("cache_prompt")
        if not isinstance(cache_prompt, bool):
            return error_response(
                task,
                "INVALID_PARAMETERS",
                "cache_prompt must be a boolean.",
                400
            )
    else:
        cache_prompt = None

    if not is_llm_server_healthy(force_refresh=True):
        return error_response(
            task,
            "MODEL_UNAVAILABLE",
            "The local llama.cpp server is not healthy.",
            503
        )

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
            + text.strip()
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
            + text.strip()
            + "\n\nSUMMARY:\n"
        )

    start = time.perf_counter()

    try:
        request_payload = {
            "model": LLM_MODEL_NAME,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": temperature_value,
            "max_tokens": max_tokens,
            "stream": False
        }
        if seed is not None:
            request_payload["seed"] = seed
        if cache_prompt is not None:
            request_payload["cache_prompt"] = cache_prompt

        response = requests.post(
            f"{LLM_SERVER_URL}/v1/chat/completions",
            json=request_payload,
            timeout=(LLM_CONNECT_TIMEOUT_SECONDS, LLM_READ_TIMEOUT_SECONDS)
        )
        response.raise_for_status()
        model_result = response.json()

    except requests.Timeout:
        return error_response(
            task,
            "MODEL_TIMEOUT",
            "The local llama.cpp server did not complete the request in time.",
            504
        )
    except requests.RequestException:
        return error_response(
            task,
            "MODEL_UNAVAILABLE",
            "The local llama.cpp server request failed.",
            502
        )
    except ValueError:
        return error_response(
            task,
            "INVALID_MODEL_RESPONSE",
            "The local llama.cpp server returned invalid JSON.",
            502
        )

    if not isinstance(model_result, dict):
        return error_response(
            task,
            "INVALID_MODEL_RESPONSE",
            "The local llama.cpp server returned an invalid response object.",
            502
        )

    choices = model_result.get("choices")
    if (
        not isinstance(choices, list)
        or not choices
        or not isinstance(choices[0], dict)
    ):
        return error_response(
            task,
            "INVALID_MODEL_RESPONSE",
            "The local llama.cpp server returned no completion choices.",
            502
        )

    message = choices[0].get("message", {})
    summary = message.get("content", "") if isinstance(message, dict) else ""
    if not isinstance(summary, str) or not summary.strip():
        return error_response(
            task,
            "EMPTY_MODEL_RESPONSE",
            "The local model returned an empty summary.",
            502
        )

    timings = model_result.get("timings", {})
    usage = model_result.get("usage", {})
    if not isinstance(timings, dict):
        timings = {}
    if not isinstance(usage, dict):
        usage = {}

    prompt_tokens_total = usage.get("prompt_tokens")
    generated_tokens = usage.get("completion_tokens", timings.get("predicted_n"))
    cached_prompt_tokens = timings.get("cache_n")
    evaluated_prompt_tokens = timings.get("prompt_n")
    prompt_ms = timings.get("prompt_ms")
    generation_ms = timings.get("predicted_ms")

    def valid_count(value):
        return (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and value >= 0
        )

    if not valid_count(evaluated_prompt_tokens):
        if valid_count(prompt_tokens_total) and valid_count(cached_prompt_tokens):
            evaluated_prompt_tokens = max(
                0,
                prompt_tokens_total - cached_prompt_tokens
            )
        elif valid_count(prompt_tokens_total) and cached_prompt_tokens is None:
            evaluated_prompt_tokens = prompt_tokens_total
        else:
            evaluated_prompt_tokens = None

    if not valid_count(cached_prompt_tokens):
        cached_prompt_tokens = None

    if not valid_count(prompt_tokens_total):
        prompt_tokens_total = None

    prompt_cache_hit_ratio = None
    if (
        prompt_tokens_total is not None
        and cached_prompt_tokens is not None
        and prompt_tokens_total > 0
    ):
        prompt_cache_hit_ratio = round(
            min(1.0, cached_prompt_tokens / prompt_tokens_total),
            4
        )

    def tokens_per_second(token_count, duration_ms):
        if (
            valid_count(token_count)
            and isinstance(duration_ms, (int, float))
            and not isinstance(duration_ms, bool)
            and duration_ms > 0
        ):
            return round(token_count * 1000 / duration_ms, 2)
        return None

    return jsonify({
        "protocol_version": "1.0",
        "workflow_id": task["workflow_id"],
        "task_id": task["task_id"],
        "node_id": NODE_ID,
        "task_type": "summarize",
        "status": "completed",
        "output": {"summary": summary.strip()},
        "metrics": {
            "execution_time_ms": round((time.perf_counter() - start) * 1000, 2),
            "llm_runtime": "llama.cpp",
            "llm_model": LLM_MODEL_NAME,
            "llm_backend": LLM_BACKEND,
            "prompt_tokens": prompt_tokens_total,
            "prompt_tokens_total": prompt_tokens_total,
            "prompt_tokens_cached": cached_prompt_tokens,
            "prompt_tokens_evaluated": evaluated_prompt_tokens,
            "prompt_cache_hit_ratio": prompt_cache_hit_ratio,
            "generated_tokens": generated_tokens,
            "prompt_evaluation_time_ms": prompt_ms,
            "generation_time_ms": generation_ms,
            "prompt_evaluation_tokens_per_second": tokens_per_second(
                evaluated_prompt_tokens,
                prompt_ms
            ),
            "generation_tokens_per_second": tokens_per_second(generated_tokens, generation_ms),
            "finish_reason": choices[0].get("finish_reason"),
            "worker_cpu_time_seconds": None,
            "worker_cpu_measurement_valid": False,
            "worker_cpu_measurement_source": "not_measured",
            "worker_cpu_measurement_scope": "llama-server is a separate process; worker os.times() does not account for it"
        }
    })



def execute_generic_llm_task(task):
    """Run a bounded generic chat/code/document-Q&A request on the local llama.cpp model."""
    task_input = task.get("input", {})
    parameters = task.get("parameters", {})

    if not isinstance(task_input, dict) or not isinstance(parameters, dict):
        return error_response(
            task,
            "INVALID_LLM_INPUT",
            "Generic LLM input and parameters must be JSON objects.",
            400,
        )

    text = task_input.get("text")
    if not isinstance(text, str) or not text.strip():
        return error_response(
            task,
            "INVALID_LLM_INPUT",
            "A non-empty input.text value is required.",
            400,
        )
    if len(text) > GENERIC_LLM_MAX_INPUT_CHARACTERS:
        return error_response(
            task,
            "LLM_INPUT_TOO_LARGE_FOR_ANDROID",
            f"OnePlus generic LLM input is limited to {GENERIC_LLM_MAX_INPUT_CHARACTERS} characters.",
            413,
        )

    try:
        prompt, operation = build_llm_prompt(task_input, parameters)
    except LLMTaskValidationError as error:
        return error_response(task, error.code, str(error), 400)

    requested_max_tokens = parameters.get(
        "max_tokens", GENERIC_LLM_DEFAULT_OUTPUT_TOKENS
    )
    if (
        not isinstance(requested_max_tokens, int)
        or isinstance(requested_max_tokens, bool)
        or not 16 <= requested_max_tokens <= 512
    ):
        return error_response(
            task,
            "INVALID_LLM_PARAMETERS",
            "max_tokens must be an integer between 16 and 512.",
            400,
        )

    # The Android model uses a 1024-token context. Respect the dashboard's
    # common 384/512-token request contract while bounding this worker to 256.
    effective_max_tokens = min(
        requested_max_tokens, GENERIC_LLM_MAX_OUTPUT_TOKENS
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

    seed = parameters.get("seed")
    if seed is not None and (
        not isinstance(seed, int) or isinstance(seed, bool)
    ):
        return error_response(
            task,
            "INVALID_LLM_PARAMETERS",
            "seed must be an integer when provided.",
            400,
        )

    if not is_llm_server_healthy(force_refresh=True):
        return error_response(
            task,
            "MODEL_UNAVAILABLE",
            "The local llama.cpp server is not healthy.",
            503,
        )

    start = time.perf_counter()
    payload = {
        "model": LLM_MODEL_NAME,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": float(temperature),
        "max_tokens": effective_max_tokens,
        "stream": False,
    }
    if seed is not None:
        payload["seed"] = seed

    try:
        response = requests.post(
            f"{LLM_SERVER_URL}/v1/chat/completions",
            json=payload,
            timeout=(LLM_CONNECT_TIMEOUT_SECONDS, LLM_READ_TIMEOUT_SECONDS),
        )
        response.raise_for_status()
        model_result = response.json()
    except requests.Timeout:
        return error_response(
            task,
            "MODEL_TIMEOUT",
            "The local llama.cpp server did not complete the request in time.",
            504,
        )
    except requests.RequestException:
        return error_response(
            task,
            "MODEL_UNAVAILABLE",
            "The local llama.cpp server request failed.",
            502,
        )
    except ValueError:
        return error_response(
            task,
            "INVALID_MODEL_RESPONSE",
            "The local llama.cpp server returned invalid JSON.",
            502,
        )

    if not isinstance(model_result, dict):
        return error_response(
            task,
            "INVALID_MODEL_RESPONSE",
            "The local llama.cpp server returned an invalid response object.",
            502,
        )

    choices = model_result.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        return error_response(
            task,
            "INVALID_MODEL_RESPONSE",
            "The local llama.cpp server returned no completion choices.",
            502,
        )

    message = choices[0].get("message", {})
    generated_text = message.get("content", "") if isinstance(message, dict) else ""
    if not isinstance(generated_text, str) or not generated_text.strip():
        return error_response(
            task,
            "EMPTY_MODEL_RESPONSE",
            "The local model returned an empty response.",
            502,
        )

    timings = model_result.get("timings", {})
    usage = model_result.get("usage", {})
    if not isinstance(timings, dict):
        timings = {}
    if not isinstance(usage, dict):
        usage = {}

    finish_reason = choices[0].get("finish_reason")
    generated_tokens = usage.get("completion_tokens", timings.get("predicted_n"))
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
            "execution_time_ms": round((time.perf_counter() - start) * 1000, 2),
            "llm_runtime": "llama.cpp",
            "llm_model": LLM_MODEL_NAME,
            "llm_backend": LLM_BACKEND,
            "prompt_tokens": usage.get("prompt_tokens"),
            "generated_tokens": generated_tokens,
            "generation_time_ms": timings.get("predicted_ms"),
            "finish_reason": finish_reason,
            "requested_max_tokens": requested_max_tokens,
            "effective_max_tokens": effective_max_tokens,
            "output_truncated": finish_reason in {"length", "max_tokens", "token_limit"},
            "worker_cpu_time_seconds": None,
            "worker_cpu_measurement_valid": False,
            "worker_cpu_measurement_source": "not_measured",
            "worker_cpu_measurement_scope": "llama-server is a separate process; worker os.times() does not account for it",
        },
    })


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
EXECUTOR_REGISTRY.register(ExecutorSpec(
    task_type="summarize",
    executor_id="llama_cpp_summarizer",
    version="1.0.0",
    transport="application/json",
    input_contract={"type": "text"},
    output_contract={"type": "summary"},
    runtime={"name": "llama.cpp", "model_id": "summary_model", "backend": LLM_BACKEND},
    handler=execute_summarization_task,
    resource_requirements={"memory_min_mb": None, "logical_cores_min": None, "gpu_required": False if str(LLM_BACKEND).strip().upper() == "CPU" else None},
))
EXECUTOR_REGISTRY.register(ExecutorSpec(
    task_type="llm",
    executor_id="llama_cpp_generic_llm",
    version="1.0.0",
    transport="application/json",
    input_contract={"type": "text", "max_characters": GENERIC_LLM_MAX_INPUT_CHARACTERS},
    output_contract={"type": "text"},
    runtime={
        "name": "llama.cpp",
        "model_id": "summary_model",
        "backend": LLM_BACKEND,
        "operations": ["chat", "code", "document_qa"],
        "max_output_tokens": GENERIC_LLM_MAX_OUTPUT_TOKENS,
    },
    handler=execute_generic_llm_task,
    resource_requirements={"memory_min_mb": None, "logical_cores_min": None, "gpu_required": False if str(LLM_BACKEND).strip().upper() == "CPU" else None},
))


@app.post("/execute")
def execute():
    if request.headers.get("X-MeshBrain-Token") != API_TOKEN:
        return jsonify({
            "error": "Unauthorized"
        }), 401

    if request.is_json:
        task = request.get_json(silent=True)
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

        for field in ("workflow_id", "task_id"):
            value = task.get(field)
            if not isinstance(value, str) or not value.strip() or len(value) > 128:
                return error_response(
                    task,
                    "INVALID_IDENTIFIER",
                    f"A valid {field} of at most 128 characters is required.",
                    400
                )

        task_type = task.get("task_type")
        if task_type not in {"summarize", "llm"}:
            return error_response(
                task,
                "UNSUPPORTED_TASK",
                "JSON requests support summarize and llm tasks. OCR requires multipart/form-data.",
                415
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

        if not task_slots.acquire(blocking=False):
            return error_response(
                task,
                "WORKER_BUSY",
                "Worker has reached its concurrent task limit.",
                429
            )

        try:
            return EXECUTOR_REGISTRY.dispatch(task_type, task)
        finally:
            task_slots.release()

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
    task_type = task.get("task_type")
    task_input = task.get("input", {})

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

    if task_type != "ocr":
        return error_response(
            task,
            "UNSUPPORTED_TASK",
            "This worker supports only ocr.",
            400
        )

    if not isinstance(task_input, dict):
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
        capabilities_provider=membership_capabilities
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