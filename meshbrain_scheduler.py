"""Pure, deterministic capability-aware scheduler decision functions.

This module performs no network access, file I/O, clock reads, or mutation of
caller-owned objects. Load policy files and normalize run history at the
integration boundary, then pass those values to decide().
"""

from __future__ import annotations

import copy
import math
import statistics
from typing import Any


SCHEDULER_POLICY_SCHEMA_VERSION = "1.0"
PLACEMENT_SCHEMA_VERSION = "1.0"
COST_COMPONENTS = ("latency", "energy", "network_bytes", "reliability", "memory")


class SchedulerError(ValueError):
    """Invalid policy, placement, registry snapshot, or scheduler inputs."""


class PinnedPlacementError(SchedulerError):
    """The configured pinned node is not eligible; fallback is forbidden."""


def _is_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _nonempty_string(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def validate_policy(policy: Any) -> dict[str, Any]:
    if not isinstance(policy, dict):
        raise SchedulerError("policy must be an object")

    result = copy.deepcopy(policy)
    if result.get("schema_version") != SCHEDULER_POLICY_SCHEMA_VERSION:
        raise SchedulerError("Unsupported scheduler policy schema_version")
    if not _nonempty_string(result.get("name")):
        raise SchedulerError("policy.name must be a non-empty string")

    weights = result.get("weights")
    if not isinstance(weights, dict):
        raise SchedulerError("policy.weights must be an object")
    if set(weights) != set(COST_COMPONENTS):
        raise SchedulerError(
            "policy.weights must define exactly: " + ", ".join(COST_COMPONENTS)
        )

    for component, weight in weights.items():
        if not _is_number(weight) or float(weight) < 0:
            raise SchedulerError(f"policy.weights.{component} must be a non-negative number")
    if sum(float(value) for value in weights.values()) <= 0:
        raise SchedulerError("At least one cost component weight must be positive")

    required = result.get("required_components", [])
    if not isinstance(required, list) or any(
        component not in COST_COMPONENTS for component in required
    ):
        raise SchedulerError("required_components contains an unsupported cost component")
    if len(required) != len(set(required)):
        raise SchedulerError("required_components must not contain duplicates")
    for component in required:
        if float(weights[component]) <= 0:
            raise SchedulerError(
                f"required component '{component}' must have a positive configured weight"
            )

    constraints = result.get("constraints", {})
    predictor = result.get("predictor", {})
    priors = result.get("priors", {})
    power_classes = result.get("power_class_watts_by_node", {})
    if not isinstance(constraints, dict):
        raise SchedulerError("policy.constraints must be an object")
    if not isinstance(predictor, dict):
        raise SchedulerError("policy.predictor must be an object")
    if not isinstance(priors, dict):
        raise SchedulerError("policy.priors must be an object")
    if not isinstance(power_classes, dict):
        raise SchedulerError("power_class_watts_by_node must be an object")

    for field in ("max_profile_age_seconds", "max_rtt_ms", "minimum_battery_percent"):
        value = constraints.get(field)
        if value is not None and (not _is_number(value) or float(value) < 0):
            raise SchedulerError(f"policy.constraints.{field} must be non-negative or null")
    if "require_m3_manifest" in constraints and not isinstance(
        constraints["require_m3_manifest"], bool
    ):
        raise SchedulerError("policy.constraints.require_m3_manifest must be boolean")

    alpha = predictor.get("ewma_alpha", 0.4)
    if not _is_number(alpha) or not 0 < float(alpha) <= 1:
        raise SchedulerError("policy.predictor.ewma_alpha must be in (0, 1]")
    minimum_samples = predictor.get("min_samples_for_median", 5)
    if (
        not isinstance(minimum_samples, int)
        or isinstance(minimum_samples, bool)
        or minimum_samples < 1
    ):
        raise SchedulerError("policy.predictor.min_samples_for_median must be a positive integer")
    cold_penalty = predictor.get("cold_model_penalty_ms", 0.0)
    if not _is_number(cold_penalty) or float(cold_penalty) < 0:
        raise SchedulerError("policy.predictor.cold_model_penalty_ms must be non-negative")

    latency_priors = priors.get("latency_ms_by_task_type", {})
    if not isinstance(latency_priors, dict):
        raise SchedulerError("policy.priors.latency_ms_by_task_type must be an object")
    for task_type, value in latency_priors.items():
        if not _nonempty_string(task_type) or not _is_number(value) or float(value) <= 0:
            raise SchedulerError("latency priors must map task types to positive numbers")

    for node_id, watts in power_classes.items():
        if not _nonempty_string(node_id) or not _is_number(watts) or float(watts) <= 0:
            raise SchedulerError("power classes must map node IDs to positive watts")

    return result


def validate_placement(placement: Any) -> dict[str, Any]:
    if not isinstance(placement, dict):
        raise SchedulerError("placement must be an object")
    result = copy.deepcopy(placement)
    if result.get("schema_version") != PLACEMENT_SCHEMA_VERSION:
        raise SchedulerError("Unsupported placement schema_version")
    if not _nonempty_string(result.get("name")):
        raise SchedulerError("placement.name must be a non-empty string")
    pins = result.get("pins")
    if not isinstance(pins, dict) or not pins:
        raise SchedulerError("placement.pins must be a non-empty object")
    for key, node_id in pins.items():
        if not _nonempty_string(key) or not (key.startswith("stage:") or key.startswith("type:")):
            raise SchedulerError("placement pin keys must use stage:<id> or type:<task_type>")
        suffix = key.split(":", 1)[1]
        if not _nonempty_string(suffix) or not _nonempty_string(node_id):
            raise SchedulerError("placement pin keys and node IDs must be non-empty strings")
    if result.get("on_unavailable", "fail") != "fail":
        raise SchedulerError("on_unavailable must be 'fail'; silent fallback is not supported")
    result["on_unavailable"] = "fail"
    return result


def _measurement_value(profile: dict[str, Any], section: str, name: str,
                       now_epoch: float, max_age: float | None) -> float | None:
    container = profile.get(section, {})
    if not isinstance(container, dict):
        return None
    measurement = container.get(name)
    if not isinstance(measurement, dict) or measurement.get("valid") is not True:
        return None
    value = measurement.get("value")
    sampled_at = measurement.get("sampled_at")
    if not _is_number(value) or not _is_number(sampled_at):
        return None
    if max_age is not None:
        age = now_epoch - float(sampled_at)
        if age < 0 or age > float(max_age):
            return None
    return float(value)


def _history_for_node_task(history: list[dict[str, Any]], node_id: str,
                           task_type: str) -> list[dict[str, Any]]:
    return [
        sample for sample in history
        if isinstance(sample, dict)
        and sample.get("node_id") == node_id
        and sample.get("task_type") == task_type
    ]


def _history_for_candidate(history: list[dict[str, Any]], node_id: str,
                           task_type: str, model_id: str | None,
                           runtime_name: str | None) -> list[dict[str, Any]]:
    """Return samples with an exact task/model/device/runtime identity."""
    matched = []
    for sample in _history_for_node_task(history, node_id, task_type):
        # Unknown identity is not a wildcard. A legacy sample without model or
        # runtime metadata cannot calibrate a specifically identified executor.
        if sample.get("model_id") != model_id:
            continue
        if sample.get("runtime") != runtime_name:
            continue
        matched.append(sample)
    return matched


def _ewma(values: list[float], alpha: float) -> float:
    estimate = values[0]
    for value in values[1:]:
        estimate = alpha * value + (1.0 - alpha) * estimate
    return estimate


def _model_for_executor(capabilities: dict[str, Any], task_type: str,
                        task: dict[str, Any]) -> tuple[str | None, str | None, dict[str, Any] | None]:
    manifest = capabilities.get("manifest")
    profile = capabilities.get("runtime_profile")
    if not isinstance(manifest, dict) or not isinstance(profile, dict):
        return None, None, None
    executors = manifest.get("executors", {})
    if not isinstance(executors, dict):
        return None, None, None
    executor = executors.get(task_type)
    if not isinstance(executor, dict):
        return None, None, None
    runtime = executor.get("runtime", {})
    if not isinstance(runtime, dict):
        runtime = {}
    model_id = runtime.get("model_id")
    parameters = task.get("parameters", {})
    if isinstance(parameters, dict):
        requested_id = parameters.get("model_id")
        requested_name = parameters.get("model")
        if requested_id is not None:
            model_id = requested_id
    models = manifest.get("models", {})
    if not isinstance(models, dict):
        models = {}
    model_entry = models.get(model_id) if model_id is not None else None
    if isinstance(parameters, dict) and parameters.get("model") is not None:
        requested_name = parameters.get("model")
        if not isinstance(requested_name, str):
            return model_id, runtime.get("name"), None
        if not isinstance(model_entry, dict) or model_entry.get("name") != requested_name:
            return model_id, runtime.get("name"), None
    if model_id is not None and not isinstance(model_entry, dict):
        return model_id, runtime.get("name"), None
    return model_id, runtime.get("name"), model_entry


def _candidate_evaluation(node: dict[str, Any], task: dict[str, Any],
                          policy: dict[str, Any], now_epoch: float,
                          history: list[dict[str, Any]]) -> dict[str, Any]:
    node_id = node.get("node_id")
    task_type = task.get("type")
    reasons: list[str] = []
    capabilities = node.get("capabilities", {})
    if not isinstance(capabilities, dict):
        capabilities = {}

    if node.get("status") != "online":
        reasons.append(f"membership_status_{node.get('status', 'unknown')}")
    if not _nonempty_string(node_id):
        reasons.append("invalid_node_id")
    if capabilities.get("node_id") != node_id:
        reasons.append("capability_identity_mismatch")
    if capabilities.get("protocol_version") != "1.0":
        reasons.append("unsupported_protocol_version")

    tasks = capabilities.get("tasks", [])
    if not isinstance(tasks, list) or task_type not in tasks:
        reasons.append("task_not_advertised")
    registry_tasks = node.get("tasks")
    if isinstance(tasks, list) and isinstance(registry_tasks, list) and set(tasks) != set(registry_tasks):
        reasons.append("registry_task_mismatch")
    base_url = node.get("base_url")
    if not isinstance(base_url, str) or not base_url.startswith("http://"):
        reasons.append("invalid_worker_endpoint")

    has_m3_marker = any(
        key in capabilities for key in (
            "capability_contract_version", "manifest", "runtime_profile"
        )
    )
    is_m3 = has_m3_marker
    manifest_executor = None
    runtime_state = None
    model_id = None
    runtime_name = None
    model_entry = None
    model_state = None
    memory_requirement_mb = None
    profile = capabilities.get("runtime_profile", {})
    if not isinstance(profile, dict):
        profile = {}

    if not is_m3:
        constraints = policy.get("constraints", {})
        if isinstance(constraints, dict):
            if constraints.get("require_m3_manifest") is True:
                reasons.append("m3_manifest_required_by_policy")
            if constraints.get("max_rtt_ms") is not None:
                reasons.append("connectivity_measurement_unavailable_for_legacy_capability")
            if constraints.get("minimum_battery_percent") is not None:
                reasons.append("battery_measurement_unavailable_for_legacy_capability")

    if is_m3:
        manifest = capabilities.get("manifest")
        if (
            capabilities.get("capability_contract_version") != "1.0"
            or not isinstance(manifest, dict)
            or not isinstance(profile, dict)
        ):
            reasons.append("incomplete_m3_contract")
        else:
            executors = manifest.get("executors", {})
            runtime_executors = profile.get("executors", {})
            if not isinstance(executors, dict) or not isinstance(runtime_executors, dict):
                reasons.append("invalid_m3_executor_registry")
            else:
                manifest_executor = executors.get(task_type)
                runtime_state = runtime_executors.get(task_type)
                if not isinstance(manifest_executor, dict):
                    reasons.append("executor_not_declared")
                if not isinstance(runtime_state, dict) or runtime_state.get("available") is not True:
                    reasons.append("executor_not_available")
            profile_sampled_at = profile.get("sampled_at")
            max_age = policy.get("constraints", {}).get("max_profile_age_seconds", 15.0)
            if not _is_number(profile_sampled_at):
                reasons.append("profile_timestamp_missing")
            elif max_age is not None and (
                float(profile_sampled_at) > now_epoch
                or now_epoch - float(profile_sampled_at) > float(max_age)
            ):
                reasons.append("runtime_profile_stale")

            model_id, runtime_name, model_entry = _model_for_executor(
                capabilities, task_type, task
            )
            if model_id is not None:
                model_profiles = profile.get("models", {})
                model_state = model_profiles.get(model_id) if isinstance(model_profiles, dict) else None
                if not isinstance(model_entry, dict):
                    reasons.append("required_model_not_declared")
                if not isinstance(model_state, dict) or model_state.get("available") is not True:
                    reasons.append("required_model_not_available")

            requirements = (
                manifest_executor.get("resource_requirements", {})
                if isinstance(manifest_executor, dict) else {}
            )
            if not isinstance(requirements, dict):
                requirements = {}
            memory_requirement_mb = requirements.get("memory_min_mb")
            if isinstance(model_entry, dict):
                model_memory = model_entry.get("memory_required_mb")
                if _is_number(model_memory):
                    memory_requirement_mb = max(
                        float(memory_requirement_mb) if _is_number(memory_requirement_mb) else 0.0,
                        float(model_memory),
                    )
            cores_min = requirements.get("logical_cores_min")
            hardware = manifest.get("hardware", {}) if isinstance(manifest, dict) else {}
            if not isinstance(hardware, dict):
                hardware = {}
            if isinstance(cores_min, int) and not isinstance(cores_min, bool):
                cores = hardware.get("logical_cores")
                if not isinstance(cores, int) or isinstance(cores, bool):
                    reasons.append("logical_cores_unknown")
                elif cores < cores_min:
                    reasons.append("insufficient_logical_cores")
            if requirements.get("gpu_required") is True:
                gpu = hardware.get("gpu", {})
                gpu_status = gpu.get("status") if isinstance(gpu, dict) else None
                if gpu_status != "available":
                    reasons.append("required_gpu_unavailable")

            constraints = policy.get("constraints", {})
            max_rtt = constraints.get("max_rtt_ms") if isinstance(constraints, dict) else None
            if max_rtt is not None:
                rtt = _measurement_value(profile, "network", "rtt_ms", now_epoch, max_age)
                if rtt is None:
                    reasons.append("connectivity_measurement_unknown_or_stale")
                elif rtt > float(max_rtt):
                    reasons.append("connectivity_below_threshold")

            min_battery = (
                constraints.get("minimum_battery_percent")
                if isinstance(constraints, dict) else None
            )
            if min_battery is not None:
                battery = _measurement_value(profile, "resources", "battery_percent", now_epoch, max_age)
                if battery is None:
                    reasons.append("battery_measurement_unknown_or_stale")
                elif battery < float(min_battery):
                    reasons.append("battery_below_threshold")

    memory_available_mb = None
    memory_penalty = None
    if is_m3:
        max_age = policy.get("constraints", {}).get("max_profile_age_seconds", 15.0)
        memory_available_mb = _measurement_value(
            profile, "resources", "memory_available_mb", now_epoch, max_age
        )
        if _is_number(memory_requirement_mb) and float(memory_requirement_mb) > 0:
            if memory_available_mb is None:
                reasons.append("required_memory_measurement_unknown_or_stale")
            elif memory_available_mb < float(memory_requirement_mb):
                reasons.append("insufficient_free_memory")
        manifest = capabilities.get("manifest", {})
        hardware = manifest.get("hardware", {}) if isinstance(manifest, dict) else {}
        total_memory = hardware.get("memory_total_mb") if isinstance(hardware, dict) else None
        if memory_available_mb is not None and _is_number(total_memory) and float(total_memory) > 0:
            memory_penalty = max(0.0, min(1.0, 1.0 - memory_available_mb / float(total_memory)))

    history_rows = (
        _history_for_node_task(history, node_id, task_type)
        if _nonempty_string(node_id) and _nonempty_string(task_type) else []
    )
    prediction_history_rows = _history_for_candidate(
        history, node_id, task_type, model_id, runtime_name
    ) if _nonempty_string(node_id) and _nonempty_string(task_type) else []
    successful_latency = [
        float(row["latency_ms"])
        for row in prediction_history_rows
        if row.get("status") == "completed" and _is_number(row.get("latency_ms"))
        and float(row["latency_ms"]) > 0
    ]
    predictor = policy.get("predictor", {})
    alpha = float(predictor.get("ewma_alpha", 0.4))
    minimum_samples = int(predictor.get("min_samples_for_median", 5))
    latency_source = None
    latency_prediction_ms = None
    if successful_latency:
        median_latency = float(statistics.median(successful_latency))
        ewma_latency = _ewma(successful_latency, alpha)
        if len(successful_latency) >= minimum_samples:
            latency_prediction_ms = median_latency
            latency_source = "history_median"
        else:
            latency_prediction_ms = ewma_latency
            latency_source = "history_ewma_low_sample"
    else:
        priors = policy.get("priors", {}).get("latency_ms_by_task_type", {})
        prior = priors.get(task_type) if isinstance(priors, dict) else None
        if _is_number(prior) and float(prior) > 0:
            latency_prediction_ms = float(prior)
            latency_source = "configured_prior"

    cold_penalty_ms = 0.0
    cold_model_penalty_source = "not_applicable"
    model_loaded_state = None
    model_warm_state = None
    if isinstance(model_state, dict):
        model_loaded_state = model_state.get("loaded")
        model_warm_state = model_state.get("warm")
        if model_warm_state is False or model_loaded_state is False:
            cold_penalty_ms = float(predictor.get("cold_model_penalty_ms", 0.0))
            cold_model_penalty_source = "configured_policy_penalty"
        elif model_warm_state is True:
            cold_model_penalty_source = "runtime_reports_warm"
        elif model_loaded_state is True:
            cold_model_penalty_source = "runtime_reports_loaded_warm_unknown"
        else:
            cold_model_penalty_source = "runtime_model_state_unknown"
    if latency_prediction_ms is not None:
        latency_prediction_ms += cold_penalty_ms

    successful_busy = [
        float(row["busy_time_ms"])
        for row in prediction_history_rows
        if row.get("status") == "completed"
        and _is_number(row.get("busy_time_ms"))
        and float(row["busy_time_ms"]) > 0
    ]
    busy_time_prediction_ms = None
    if successful_busy:
        busy_base = (
            float(statistics.median(successful_busy))
            if len(successful_busy) >= minimum_samples
            else _ewma(successful_busy, alpha)
        )
        busy_time_prediction_ms = busy_base + cold_penalty_ms

    statuses = [row.get("status") for row in history_rows if row.get("status") in ("completed", "failed")]
    reliability_penalty = (
        sum(1 for status in statuses if status == "failed") / len(statuses)
        if statuses else None
    )

    network_samples = [
        float(row["network_bytes"]) for row in prediction_history_rows
        if _is_number(row.get("network_bytes")) and float(row["network_bytes"]) >= 0
    ]
    network_bytes = float(statistics.median(network_samples)) if network_samples else None

    energy_samples = [
        float(row["energy_joules_proxy"]) for row in prediction_history_rows
        if _is_number(row.get("energy_joules_proxy")) and float(row["energy_joules_proxy"]) >= 0
    ]
    energy_source = None
    energy_joules = float(statistics.median(energy_samples)) if energy_samples else None
    if energy_joules is not None:
        energy_source = "history_energy_proxy"
    elif busy_time_prediction_ms is not None:
        power = policy.get("power_class_watts_by_node", {}).get(node_id)
        if _is_number(power) and float(power) > 0:
            energy_joules = (busy_time_prediction_ms / 1000.0) * float(power)
            energy_source = "configured_power_class_proxy"

    return {
        "node_id": node_id,
        "feasible": not reasons,
        "rejection_reasons": reasons,
        "capability_contract": "m3" if is_m3 else "m2-legacy",
        "model_id": model_id,
        "runtime": runtime_name,
        "memory_available_mb": memory_available_mb,
        "latency_prediction_ms": latency_prediction_ms,
        "latency_source": latency_source,
        "latency_sample_count": len(successful_latency),
        "busy_time_prediction_ms": busy_time_prediction_ms,
        "busy_time_sample_count": len(successful_busy),
        "cold_model_penalty_ms": cold_penalty_ms,
        "cold_model_penalty_source": cold_model_penalty_source,
        "model_loaded_state": model_loaded_state,
        "model_warm_state": model_warm_state,
        "energy_joules_proxy": energy_joules,
        "energy_source": energy_source,
        "network_bytes": network_bytes,
        "reliability_penalty": reliability_penalty,
        "memory_penalty": memory_penalty,
    }


def _normalize_component(values: list[float]) -> list[float]:
    low = min(values)
    high = max(values)
    if math.isclose(low, high, rel_tol=1e-12, abs_tol=1e-12):
        return [0.0 for _ in values]
    return [(value - low) / (high - low) for value in values]


def _normalize_latency_component(values: list[float]) -> list[float]:
    """Score relative slowdown from the fastest feasible candidate.

    Min-max scaling maps every non-tied candidate set to the full [0, 1]
    interval, even when two latency estimates differ by only a fraction of a
    percent. Relative slowdown preserves the magnitude of that difference.
    """
    best = min(values)
    if best <= 0:
        raise SchedulerError("latency values must be positive for relative normalization")
    return [(value - best) / value for value in values]


def decide(registry_snapshot: Any, history: Any, task: Any, policy: Any,
           now_epoch: float) -> dict[str, Any]:
    """Return a JSON-compatible scheduling decision without mutating inputs.

    `history` is a list of normalized records with node_id, task_type, status,
    and optional latency_ms, model_id, runtime, network_bytes and
    energy_joules_proxy fields. Missing measurements remain unknown.
    """
    policy_doc = validate_policy(policy)
    if not _is_number(now_epoch) or float(now_epoch) <= 0:
        raise SchedulerError("now_epoch must be a positive finite Unix timestamp")
    if not isinstance(task, dict) or not _nonempty_string(task.get("type")):
        raise SchedulerError("task.type must be a non-empty string")
    if isinstance(registry_snapshot, dict):
        nodes = registry_snapshot.get("nodes")
    else:
        nodes = registry_snapshot
    if not isinstance(nodes, list):
        raise SchedulerError("registry_snapshot must be a node list or an object containing nodes")
    if not isinstance(history, list):
        raise SchedulerError("history must be a list")

    candidates = [
        _candidate_evaluation(node, task, policy_doc, float(now_epoch), history)
        for node in nodes if isinstance(node, dict)
    ]
    if not candidates:
        raise SchedulerError("No registry candidates were supplied")

    feasible = [candidate for candidate in candidates if candidate["feasible"]]
    if not feasible:
        diagnostics = []
        for candidate in candidates:
            node_label = candidate.get("node_id") or "<unknown-node>"
            reasons = candidate.get("rejection_reasons") or ["unspecified_rejection"]
            diagnostics.append(f"{node_label}: {', '.join(reasons)}")
        detail = "; ".join(diagnostics)
        raise SchedulerError(
            f"No feasible worker for task type '{task['type']}'. Candidate rejections: {detail}"
        )

    raw_field_map = {
        "latency": "latency_prediction_ms",
        "energy": "energy_joules_proxy",
        "network_bytes": "network_bytes",
        "reliability": "reliability_penalty",
        "memory": "memory_penalty",
    }
    active_components: list[str] = []
    for component, field in raw_field_map.items():
        if float(policy_doc["weights"][component]) > 0 and all(
            _is_number(candidate.get(field)) for candidate in feasible
        ):
            active_components.append(component)

    missing_required = sorted(set(policy_doc.get("required_components", [])) - set(active_components))
    if missing_required:
        raise SchedulerError(
            "Policy requires unavailable cost component(s): " + ", ".join(missing_required)
        )

    weights = policy_doc["weights"]
    effective_total = sum(float(weights[name]) for name in active_components)
    effective_weights = {
        name: (float(weights[name]) / effective_total if effective_total > 0 else 0.0)
        for name in active_components
    }

    normalized_by_component: dict[str, list[float]] = {}
    normalization_methods: dict[str, str] = {}
    for component in active_components:
        field = raw_field_map[component]
        values = [float(candidate[field]) for candidate in feasible]
        if component == "latency":
            normalized_by_component[component] = _normalize_latency_component(values)
            normalization_methods[component] = "relative_slowdown_from_best"
        else:
            normalized_by_component[component] = _normalize_component(values)
            normalization_methods[component] = "min_max"

    for index, candidate in enumerate(feasible):
        component_scores = {
            component: normalized_by_component[component][index]
            for component in active_components
        }
        candidate["normalized_cost_components"] = component_scores
        candidate["effective_cost_weights"] = effective_weights
        candidate["cost"] = sum(
            component_scores[name] * effective_weights[name]
            for name in active_components
        ) if effective_total > 0 else 0.0

    feasible.sort(key=lambda candidate: (candidate["cost"], candidate["node_id"]))
    selected = feasible[0]
    for candidate in candidates:
        if not candidate["feasible"]:
            candidate["cost"] = None
            candidate["normalized_cost_components"] = {}

    if active_components:
        reason = (
            f"Selected the feasible worker with the lowest normalized weighted cost "
            f"({selected['cost']:.6f}) using: {', '.join(active_components)}."
        )
    else:
        reason = (
            "No cost component has comparable valid measurements for every feasible "
            "candidate; selected the lexicographically first node ID."
        )

    return {
        "scheduler_version": "1.0",
        "policy": policy_doc["name"],
        "task_id": task.get("id"),
        "task_type": task["type"],
        "selected_worker": selected["node_id"],
        "selected_model_id": selected.get("model_id"),
        "reason": reason,
        "cost_function": (
            "wL*norm_latency + wE*norm_energy + wB*norm_network_bytes + "
            "wR*reliability_penalty + wM*memory_penalty"
        ),
        "configured_weights": copy.deepcopy(weights),
        "effective_weights": effective_weights,
        "active_components": active_components,
        "normalization_methods": normalization_methods,
        "required_components": list(policy_doc.get("required_components", [])),
        "candidates": sorted(candidates, key=lambda candidate: str(candidate.get("node_id", ""))),
        "tie_break": "ascending_node_id",
        "unknown_measurements": "not imputed; a component is omitted unless every feasible candidate has a valid value",
    }


def resolve_pinned_worker(eligible_workers: Any, task_id: str, task_type: str,
                          placement: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    """Resolve a stage-specific or task-type pin; never falls back."""
    placement_doc = validate_placement(placement)
    if not _nonempty_string(task_id) or not _nonempty_string(task_type):
        raise SchedulerError("task_id and task_type must be non-empty strings")
    if not isinstance(eligible_workers, list):
        raise SchedulerError("eligible_workers must be a list")

    stage_key = f"stage:{task_id}"
    type_key = f"type:{task_type}"
    pins = placement_doc["pins"]
    pin_key = stage_key if stage_key in pins else type_key if type_key in pins else None
    if pin_key is None:
        raise PinnedPlacementError(
            f"No pin is configured for stage '{task_id}' or task type '{task_type}'"
        )

    pinned_node_id = pins[pin_key]
    selected = next(
        (worker for worker in eligible_workers
         if isinstance(worker, dict) and worker.get("node_id") == pinned_node_id),
        None,
    )
    if selected is None:
        raise PinnedPlacementError(
            f"Pinned node '{pinned_node_id}' from '{pin_key}' is not eligible; "
            "pinned placement does not fall back to another worker"
        )

    decision = {
        "policy": "pinned",
        "effective_policy": "pinned",
        "placement_name": placement_doc["name"],
        "pin_key_used": pin_key,
        "pinned_node": pinned_node_id,
        "selected_worker": pinned_node_id,
        "reason": f"Selected configured pin '{pinned_node_id}' for '{pin_key}'.",
        "on_unavailable": "fail",
    }
    return selected, decision
