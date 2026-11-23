"""Typed, versioned capability contracts for MeshBrain workers.

This module is deliberately dependency-free. It validates JSON-compatible
capability documents while preserving unknown extension fields for forward
compatibility. M2's protocol_version, node_id, tasks, and engines fields remain
part of the public contract.
"""

from __future__ import annotations

import copy
import math
from typing import Any, TypedDict


PROTOCOL_VERSION = "1.0"
CAPABILITY_CONTRACT_VERSION = "1.0"
CAPABILITY_MANIFEST_SCHEMA_VERSION = "1.0"
RUNTIME_PROFILE_SCHEMA_VERSION = "1.0"

EXECUTOR_TRANSPORTS = frozenset({"application/json", "multipart/form-data"})
EXECUTOR_RUNTIME_STATES = frozenset({"ready", "degraded", "unavailable"})
GPU_STATES = frozenset({"unknown", "none", "unused", "available"})


class CapabilityValidationError(ValueError):
    """Raised when a legacy or typed worker capability document is invalid."""


class Measurement(TypedDict):
    value: float | int | None
    unit: str
    source: str
    sampled_at: float
    valid: bool


class ExecutorManifestEntry(TypedDict, total=False):
    executor_id: str
    version: str
    transport: str
    input: dict[str, Any]
    output: dict[str, Any]
    runtime: dict[str, Any]
    resource_requirements: NotRequired[dict[str, Any]]


class ExecutorRuntimeState(TypedDict):
    available: bool
    status: str
    sampled_at: float
    reason: NotRequired[str | None]


class CapabilityManifest(TypedDict, total=False):
    schema_version: str
    executors: dict[str, ExecutorManifestEntry]
    models: NotRequired[dict[str, dict[str, Any]]]
    hardware: NotRequired[dict[str, Any]]


class RuntimeProfile(TypedDict, total=False):
    schema_version: str
    sampled_at: float
    executors: dict[str, ExecutorRuntimeState]
    models: NotRequired[dict[str, dict[str, Any]]]
    resources: NotRequired[dict[str, Measurement]]
    network: NotRequired[dict[str, Any]]


class CapabilityDocument(TypedDict):
    protocol_version: str
    capability_contract_version: str
    node_id: str
    tasks: list[str]
    engines: dict[str, Any]
    manifest: CapabilityManifest
    runtime_profile: RuntimeProfile


def _is_mapping(value: Any) -> bool:
    return isinstance(value, dict)


def _require_mapping(value: Any, field: str) -> dict[str, Any]:
    if not _is_mapping(value):
        raise CapabilityValidationError(f"{field} must be an object")
    return value


def _require_nonempty_string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise CapabilityValidationError(f"{field} must be a non-empty string")
    return value


def _require_timestamp(value: Any, field: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or float(value) <= 0
    ):
        raise CapabilityValidationError(f"{field} must be a positive finite Unix timestamp")
    return float(value)


def _validate_task_list(tasks: Any, field: str = "tasks") -> list[str]:
    if not isinstance(tasks, list):
        raise CapabilityValidationError(f"{field} must be a list")
    validated: list[str] = []
    seen: set[str] = set()
    for index, task in enumerate(tasks):
        task = _require_nonempty_string(task, f"{field}[{index}]")
        if task in seen:
            raise CapabilityValidationError(f"{field} contains duplicate task type: {task}")
        seen.add(task)
        validated.append(task)
    return validated


def validate_legacy_capabilities(
    document: Any,
    expected_node_id: str | None = None,
) -> dict[str, Any]:
    """Validate the M2-compatible capability shape without requiring M3 fields."""
    source = _require_mapping(document, "capability document")
    node_id = _require_nonempty_string(source.get("node_id"), "node_id")
    if expected_node_id is not None and node_id != expected_node_id:
        raise CapabilityValidationError("node_id does not match the expected worker identity")

    protocol_version = _require_nonempty_string(
        source.get("protocol_version"), "protocol_version"
    )
    if protocol_version != PROTOCOL_VERSION:
        raise CapabilityValidationError("Unsupported protocol_version")
    tasks = _validate_task_list(source.get("tasks"))
    engines = _require_mapping(source.get("engines"), "engines")

    result = copy.deepcopy(source)
    result["node_id"] = node_id
    result["protocol_version"] = protocol_version
    result["tasks"] = tasks
    result["engines"] = engines
    return result


def derive_available_tasks(
    manifest: dict[str, Any],
    runtime_profile: dict[str, Any],
) -> list[str]:
    """Return tasks whose executor is declared and currently available.

    Ordering follows the manifest declaration to keep worker capability output
    deterministic. Availability is never inferred from the static manifest.
    """
    manifest_obj = _require_mapping(manifest, "manifest")
    profile_obj = _require_mapping(runtime_profile, "runtime_profile")
    manifest_executors = _require_mapping(
        manifest_obj.get("executors"), "manifest.executors"
    )
    runtime_executors = _require_mapping(
        profile_obj.get("executors"), "runtime_profile.executors"
    )

    available: list[str] = []
    for task_type in manifest_executors:
        state = runtime_executors.get(task_type)
        if isinstance(state, dict) and state.get("available") is True:
            available.append(task_type)
    return available


def _validate_manifest(manifest: Any) -> dict[str, Any]:
    manifest_obj = _require_mapping(manifest, "manifest")
    if manifest_obj.get("schema_version") != CAPABILITY_MANIFEST_SCHEMA_VERSION:
        raise CapabilityValidationError(
            "manifest.schema_version is missing or unsupported"
        )

    executors = _require_mapping(manifest_obj.get("executors"), "manifest.executors")
    for task_type, entry_value in executors.items():
        _require_nonempty_string(task_type, "manifest executor task type")
        entry = _require_mapping(entry_value, f"manifest.executors.{task_type}")
        _require_nonempty_string(entry.get("executor_id"), f"{task_type}.executor_id")
        _require_nonempty_string(entry.get("version"), f"{task_type}.version")
        transport = _require_nonempty_string(entry.get("transport"), f"{task_type}.transport")
        if transport not in EXECUTOR_TRANSPORTS:
            raise CapabilityValidationError(
                f"{task_type}.transport must be one of {sorted(EXECUTOR_TRANSPORTS)}"
            )
        for contract_name in ("input", "output"):
            contract = _require_mapping(entry.get(contract_name), f"{task_type}.{contract_name}")
            _require_nonempty_string(contract.get("type"), f"{task_type}.{contract_name}.type")
        runtime = _require_mapping(entry.get("runtime"), f"{task_type}.runtime")
        _require_nonempty_string(runtime.get("name"), f"{task_type}.runtime.name")
        requirements = entry.get("resource_requirements", {})
        requirements = _require_mapping(
            requirements, f"{task_type}.resource_requirements"
        )
        memory_min = requirements.get("memory_min_mb")
        if memory_min is not None and (
            isinstance(memory_min, bool)
            or not isinstance(memory_min, (int, float))
            or not math.isfinite(float(memory_min))
            or memory_min <= 0
        ):
            raise CapabilityValidationError(
                f"{task_type}.resource_requirements.memory_min_mb must be positive or null"
            )
        logical_cores_min = requirements.get("logical_cores_min")
        if logical_cores_min is not None and (
            isinstance(logical_cores_min, bool)
            or not isinstance(logical_cores_min, int)
            or logical_cores_min <= 0
        ):
            raise CapabilityValidationError(
                f"{task_type}.resource_requirements.logical_cores_min must be a positive integer or null"
            )
        gpu_required = requirements.get("gpu_required")
        if gpu_required is not None and not isinstance(gpu_required, bool):
            raise CapabilityValidationError(
                f"{task_type}.resource_requirements.gpu_required must be boolean or null"
            )

    models = manifest_obj.get("models", {})
    models = _require_mapping(models, "manifest.models")
    for model_id, model in models.items():
        _require_nonempty_string(model_id, "manifest model identifier")
        model_obj = _require_mapping(model, f"manifest.models.{model_id}")
        _require_nonempty_string(model_obj.get("runtime"), f"models.{model_id}.runtime")
        _require_nonempty_string(model_obj.get("name"), f"models.{model_id}.name")
        memory_required = model_obj.get("memory_required_mb")
        if memory_required is not None and (
            isinstance(memory_required, bool)
            or not isinstance(memory_required, (int, float))
            or not math.isfinite(float(memory_required))
            or memory_required <= 0
        ):
            raise CapabilityValidationError(
                f"models.{model_id}.memory_required_mb must be positive or null"
            )

    hardware = manifest_obj.get("hardware", {})
    hardware = _require_mapping(hardware, "manifest.hardware")
    architecture = hardware.get("architecture")
    if architecture is not None and not isinstance(architecture, str):
        raise CapabilityValidationError("manifest.hardware.architecture must be a string or null")
    logical_cores = hardware.get("logical_cores")
    if logical_cores is not None and (
        isinstance(logical_cores, bool)
        or not isinstance(logical_cores, int)
        or logical_cores <= 0
    ):
        raise CapabilityValidationError("manifest.hardware.logical_cores must be a positive integer or null")
    memory_total = hardware.get("memory_total_mb")
    if memory_total is not None and (
        isinstance(memory_total, bool)
        or not isinstance(memory_total, (int, float))
        or not math.isfinite(float(memory_total))
        or memory_total <= 0
    ):
        raise CapabilityValidationError("manifest.hardware.memory_total_mb must be positive or null")
    gpu = hardware.get("gpu")
    if gpu is not None:
        gpu_obj = _require_mapping(gpu, "manifest.hardware.gpu")
        status = gpu_obj.get("status")
        if status not in GPU_STATES:
            raise CapabilityValidationError(
                f"manifest.hardware.gpu.status must be one of {sorted(GPU_STATES)}"
            )

    return copy.deepcopy(manifest_obj)


def _validate_measurement(value: Any, field: str) -> dict[str, Any]:
    measurement = _require_mapping(value, field)
    raw_value = measurement.get("value")
    if raw_value is not None and (
        isinstance(raw_value, bool)
        or not isinstance(raw_value, (int, float))
        or not math.isfinite(float(raw_value))
    ):
        raise CapabilityValidationError(f"{field}.value must be numeric or null")
    _require_nonempty_string(measurement.get("unit"), f"{field}.unit")
    _require_nonempty_string(measurement.get("source"), f"{field}.source")
    _require_timestamp(measurement.get("sampled_at"), f"{field}.sampled_at")
    if not isinstance(measurement.get("valid"), bool):
        raise CapabilityValidationError(f"{field}.valid must be boolean")
    if measurement["valid"] and raw_value is None:
        raise CapabilityValidationError(f"{field} cannot be valid when value is null")
    return copy.deepcopy(measurement)


def _validate_runtime_profile(
    runtime_profile: Any,
    manifest: dict[str, Any],
) -> dict[str, Any]:
    profile = _require_mapping(runtime_profile, "runtime_profile")
    if profile.get("schema_version") != RUNTIME_PROFILE_SCHEMA_VERSION:
        raise CapabilityValidationError(
            "runtime_profile.schema_version is missing or unsupported"
        )
    _require_timestamp(profile.get("sampled_at"), "runtime_profile.sampled_at")

    declared_executors = manifest["executors"]
    runtime_executors = _require_mapping(
        profile.get("executors"), "runtime_profile.executors"
    )
    if set(runtime_executors) != set(declared_executors):
        raise CapabilityValidationError(
            "runtime_profile.executors must contain exactly the manifest executor task types"
        )

    for task_type, state_value in runtime_executors.items():
        state = _require_mapping(
            state_value, f"runtime_profile.executors.{task_type}"
        )
        available = state.get("available")
        if not isinstance(available, bool):
            raise CapabilityValidationError(
                f"runtime_profile.executors.{task_type}.available must be boolean"
            )
        status = state.get("status")
        if status not in EXECUTOR_RUNTIME_STATES:
            raise CapabilityValidationError(
                f"runtime_profile.executors.{task_type}.status must be one of {sorted(EXECUTOR_RUNTIME_STATES)}"
            )
        if (status == "ready" and not available) or (status == "unavailable" and available):
            raise CapabilityValidationError(
                f"runtime status and availability disagree for executor {task_type}"
            )
        _require_timestamp(
            state.get("sampled_at"),
            f"runtime_profile.executors.{task_type}.sampled_at",
        )
        reason = state.get("reason")
        if reason is not None and not isinstance(reason, str):
            raise CapabilityValidationError(
                f"runtime_profile.executors.{task_type}.reason must be a string or null"
            )

    models = profile.get("models", {})
    models = _require_mapping(models, "runtime_profile.models")
    declared_models = manifest.get("models", {})
    for model_id, state_value in models.items():
        if model_id not in declared_models:
            raise CapabilityValidationError(
                f"runtime_profile contains undeclared model: {model_id}"
            )
        state = _require_mapping(state_value, f"runtime_profile.models.{model_id}")
        for boolean_field in ("available", "loaded", "warm"):
            field_value = state.get(boolean_field)
            if field_value is not None and not isinstance(field_value, bool):
                raise CapabilityValidationError(
                    f"runtime_profile.models.{model_id}.{boolean_field} must be boolean or null"
                )
        _require_timestamp(
            state.get("sampled_at"),
            f"runtime_profile.models.{model_id}.sampled_at",
        )
        reason = state.get("reason")
        if reason is not None and not isinstance(reason, str):
            raise CapabilityValidationError(
                f"runtime_profile.models.{model_id}.reason must be a string or null"
            )

    resources = profile.get("resources", {})
    resources = _require_mapping(resources, "runtime_profile.resources")
    for resource_name, measurement in resources.items():
        _require_nonempty_string(resource_name, "runtime resource name")
        _validate_measurement(measurement, f"runtime_profile.resources.{resource_name}")

    network = profile.get("network", {})
    network = _require_mapping(network, "runtime_profile.network")
    if "rtt_ms" in network:
        _validate_measurement(network["rtt_ms"], "runtime_profile.network.rtt_ms")

    return copy.deepcopy(profile)


def validate_capability_document(
    document: Any,
    expected_node_id: str | None = None,
    require_m3: bool = False,
) -> dict[str, Any]:
    """Validate either an M2 legacy document or a complete M3 document.

    If M3 markers are present, both manifest and runtime_profile are required.
    Set require_m3=True at a boundary that has explicitly upgraded to M3.
    """
    legacy = validate_legacy_capabilities(document, expected_node_id=expected_node_id)
    has_manifest = "manifest" in legacy
    has_profile = "runtime_profile" in legacy
    has_contract_version = "capability_contract_version" in legacy
    is_m3 = has_manifest or has_profile or has_contract_version

    if not is_m3:
        if require_m3:
            raise CapabilityValidationError("M3 capability contract is required")
        return legacy

    if not (has_manifest and has_profile and has_contract_version):
        raise CapabilityValidationError(
            "M3 document must include capability_contract_version, manifest, and runtime_profile"
        )
    if legacy["capability_contract_version"] != CAPABILITY_CONTRACT_VERSION:
        raise CapabilityValidationError("Unsupported capability_contract_version")

    manifest = _validate_manifest(legacy["manifest"])
    profile = _validate_runtime_profile(legacy["runtime_profile"], manifest)
    expected_tasks = set(derive_available_tasks(manifest, profile))
    advertised_tasks = set(legacy["tasks"])
    if advertised_tasks != expected_tasks:
        raise CapabilityValidationError(
            "tasks must equal the currently available manifest executors"
        )

    result = copy.deepcopy(legacy)
    result["manifest"] = manifest
    result["runtime_profile"] = profile
    return result


def make_measurement(
    value: float | int | None,
    unit: str,
    source: str,
    sampled_at: float,
    valid: bool,
) -> Measurement:
    """Create a standard measurement object without inventing unknown values."""
    measurement: Measurement = {
        "value": value,
        "unit": unit,
        "source": source,
        "sampled_at": sampled_at,
        "valid": valid,
    }
    _validate_measurement(measurement, "measurement")
    return measurement
