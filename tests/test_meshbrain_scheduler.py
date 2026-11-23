import copy
import json
import unittest
from pathlib import Path

from meshbrain_scheduler import (
    PinnedPlacementError,
    SchedulerError,
    decide,
    resolve_pinned_worker,
    validate_placement,
    validate_policy,
)


NOW = 1_000.0


def measurement(value, unit, sampled_at=990.0):
    return {
        "value": value,
        "unit": unit,
        "source": "test_fixture",
        "sampled_at": sampled_at,
        "valid": value is not None,
    }


def m3_node(node_id, task_type="ocr", memory_available=4096.0,
            memory_total=8192.0, status="online", loaded=None, warm=None,
            rtt=None, battery=None, memory_requirement=None,
            model_available=True):
    executor = {
        "executor_id": f"meshbrain.{task_type}.test",
        "version": "1.0",
        "transport": "multipart/form-data" if task_type == "ocr" else "application/json",
        "input": {"type": "image" if task_type == "ocr" else "text"},
        "output": {"type": "text" if task_type == "ocr" else "summary"},
        "runtime": {"name": "Tesseract" if task_type == "ocr" else "llama.cpp"},
        "resource_requirements": {
            "memory_min_mb": memory_requirement,
            "logical_cores_min": None,
            "gpu_required": None,
        },
    }
    manifest_models = {}
    runtime_models = {}
    if task_type == "summarize":
        executor["runtime"]["model_id"] = "summary_model"
        manifest_models["summary_model"] = {
            "runtime": "llama.cpp",
            "name": "qwen-test",
            "memory_required_mb": None,
        }
        runtime_models["summary_model"] = {
            "available": model_available,
            "loaded": loaded,
            "warm": warm,
            "sampled_at": 990.0,
        }
    profile = {
        "schema_version": "1.0",
        "sampled_at": 990.0,
        "executors": {
            task_type: {
                "available": True,
                "status": "ready",
                "sampled_at": 990.0,
            }
        },
        "models": runtime_models,
        "resources": {
            "memory_available_mb": measurement(memory_available, "MB"),
        },
        "network": {},
    }
    if rtt is not None:
        profile["network"]["rtt_ms"] = measurement(rtt, "ms")
    if battery is not None:
        profile["resources"]["battery_percent"] = measurement(battery, "percent")

    capability_tasks = [task_type] if model_available or task_type == "ocr" else []
    return {
        "node_id": node_id,
        "base_url": f"http://{node_id}:5000",
        "status": status,
        "tasks": capability_tasks,
        "capabilities": {
            "protocol_version": "1.0",
            "capability_contract_version": "1.0",
            "node_id": node_id,
            "tasks": capability_tasks,
            "engines": {task_type: {"runtime": executor["runtime"]["name"]}},
            "manifest": {
                "schema_version": "1.0",
                "executors": {task_type: executor},
                "models": manifest_models,
                "hardware": {
                    "memory_total_mb": memory_total,
                    "logical_cores": 8,
                    "gpu": {"status": "none"},
                },
            },
            "runtime_profile": profile,
        },
    }


def legacy_node(node_id, task_type="ocr", status="online"):
    document = {
        "protocol_version": "1.0",
        "node_id": node_id,
        "tasks": [task_type],
        "engines": {task_type: {"runtime": "legacy"}},
    }
    return {
        "node_id": node_id,
        "base_url": f"http://{node_id}:5000",
        "status": status,
        "tasks": [task_type],
        "capabilities": document,
    }


def policy(name="balanced", weights=None, required=None, constraints=None,
           predictor=None, priors=None, power_classes=None):
    return {
        "schema_version": "1.0",
        "name": name,
        "weights": weights or {
            "latency": 0.4,
            "energy": 0.15,
            "network_bytes": 0.1,
            "reliability": 0.15,
            "memory": 0.2,
        },
        "required_components": required or [],
        "constraints": constraints or {"max_profile_age_seconds": 30.0},
        "predictor": predictor or {
            "ewma_alpha": 0.4,
            "min_samples_for_median": 5,
            "cold_model_penalty_ms": 2_000.0,
        },
        "priors": priors or {"latency_ms_by_task_type": {}},
        "power_class_watts_by_node": power_classes or {},
    }


class SchedulerPolicyValidationTests(unittest.TestCase):
    def test_valid_policy_is_copied(self):
        source = policy()
        validated = validate_policy(source)
        self.assertEqual(validated, source)
        self.assertIsNot(validated, source)
        self.assertIsNot(validated["weights"], source["weights"])

    def test_negative_weight_is_rejected(self):
        source = policy()
        source["weights"]["latency"] = -1
        with self.assertRaises(SchedulerError):
            validate_policy(source)

    def test_unknown_cost_component_is_rejected(self):
        source = policy()
        source["weights"]["gpu"] = 0.1
        with self.assertRaises(SchedulerError):
            validate_policy(source)

    def test_all_zero_weights_are_rejected(self):
        source = policy(weights={name: 0 for name in (
            "latency", "energy", "network_bytes", "reliability", "memory"
        )})
        with self.assertRaises(SchedulerError):
            validate_policy(source)

    def test_required_component_must_have_positive_weight(self):
        source = policy(
            weights={"latency": 0, "energy": 1, "network_bytes": 0,
                     "reliability": 0, "memory": 0},
            required=["latency"],
        )
        with self.assertRaises(SchedulerError):
            validate_policy(source)

    def test_invalid_ewma_alpha_is_rejected(self):
        source = policy(predictor={"ewma_alpha": 0})
        with self.assertRaises(SchedulerError):
            validate_policy(source)

    def test_invalid_power_class_is_rejected(self):
        source = policy(power_classes={"node-a": 0})
        with self.assertRaises(SchedulerError):
            validate_policy(source)


class SchedulerDecisionTests(unittest.TestCase):
    def test_legacy_m2_document_remains_schedulable(self):
        decision = decide(
            [legacy_node("legacy-a")], [], {"id": "extract", "type": "ocr"},
            policy(weights={"latency": 1, "energy": 0, "network_bytes": 0,
                            "reliability": 0, "memory": 0}), NOW,
        )
        self.assertEqual(decision["selected_worker"], "legacy-a")
        self.assertEqual(decision["candidates"][0]["capability_contract"], "m2-legacy")

    def test_policy_can_require_an_m3_manifest(self):
        constrained = policy(constraints={"max_profile_age_seconds": 30, "require_m3_manifest": True})
        with self.assertRaises(SchedulerError) as context:
            decide([legacy_node("legacy-a")], [], {"id": "extract", "type": "ocr"}, constrained, NOW)
        self.assertIn("m3_manifest_required_by_policy", str(context.exception))

    def test_numeric_connectivity_gate_does_not_silently_accept_legacy_profile(self):
        constrained = policy(constraints={"max_profile_age_seconds": 30, "max_rtt_ms": 50})
        with self.assertRaises(SchedulerError) as context:
            decide([legacy_node("legacy-a")], [], {"id": "extract", "type": "ocr"}, constrained, NOW)
        self.assertIn("connectivity_measurement_unavailable_for_legacy_capability", str(context.exception))

    def test_lowest_normalized_latency_wins(self):
        nodes = [m3_node("node-a"), m3_node("node-b")]
        history = [
            {"node_id": "node-a", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "latency_ms": 900},
            {"node_id": "node-b", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "latency_ms": 300},
        ]
        latency_policy = policy(
            weights={"latency": 1, "energy": 0, "network_bytes": 0,
                     "reliability": 0, "memory": 0},
            required=["latency"],
        )
        decision = decide(nodes, history, {"id": "extract", "type": "ocr"}, latency_policy, NOW)
        self.assertEqual(decision["selected_worker"], "node-b")
        self.assertEqual(decision["active_components"], ["latency"])

    def test_median_used_when_history_reaches_minimum_samples(self):
        nodes = [m3_node("node-a")]
        history = [
            {"node_id": "node-a", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "latency_ms": value}
            for value in (100, 200, 300, 400, 10_000)
        ]
        decision = decide(
            nodes, history, {"id": "extract", "type": "ocr"},
            policy(weights={"latency": 1, "energy": 0, "network_bytes": 0,
                           "reliability": 0, "memory": 0}, required=["latency"]), NOW,
        )
        candidate = decision["candidates"][0]
        self.assertEqual(candidate["latency_prediction_ms"], 300)
        self.assertEqual(candidate["latency_source"], "history_median")
        self.assertEqual(candidate["latency_sample_count"], 5)

    def test_ewma_used_below_minimum_sample_count(self):
        nodes = [m3_node("node-a")]
        history = [
            {"node_id": "node-a", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "latency_ms": value}
            for value in (100, 200)
        ]
        source_policy = policy(
            weights={"latency": 1, "energy": 0, "network_bytes": 0,
                     "reliability": 0, "memory": 0},
            required=["latency"],
        )
        decision = decide(nodes, history, {"id": "extract", "type": "ocr"}, source_policy, NOW)
        self.assertAlmostEqual(decision["candidates"][0]["latency_prediction_ms"], 140.0)
        self.assertEqual(decision["candidates"][0]["latency_source"], "history_ewma_low_sample")

    def test_cold_model_penalty_is_added_without_claiming_unknown_is_cold(self):
        node_cold = m3_node("node-cold", task_type="summarize", loaded=False, warm=None)
        node_unknown = m3_node("node-unknown", task_type="summarize", loaded=None, warm=None)
        latency_policy = policy(
            weights={"latency": 1, "energy": 0, "network_bytes": 0,
                     "reliability": 0, "memory": 0},
            required=["latency"],
        )
        history = [
            {"node_id": "node-cold", "task_type": "summarize", "model_id": "summary_model",
             "runtime": "llama.cpp", "status": "completed", "latency_ms": 1000},
            {"node_id": "node-unknown", "task_type": "summarize", "model_id": "summary_model",
             "runtime": "llama.cpp", "status": "completed", "latency_ms": 1000},
        ]
        decision = decide(
            [node_cold, node_unknown], history,
            {"id": "summarize", "type": "summarize"}, latency_policy, NOW,
        )
        by_id = {item["node_id"]: item for item in decision["candidates"]}
        self.assertEqual(by_id["node-cold"]["cold_model_penalty_ms"], 2000.0)
        self.assertEqual(by_id["node-cold"]["model_loaded_state"], False)
        self.assertEqual(by_id["node-cold"]["cold_model_penalty_source"], "configured_policy_penalty")
        self.assertEqual(by_id["node-unknown"]["cold_model_penalty_ms"], 0.0)
        self.assertIsNone(by_id["node-unknown"]["model_loaded_state"])
        self.assertIsNone(by_id["node-unknown"]["model_warm_state"])
        self.assertEqual(by_id["node-unknown"]["cold_model_penalty_source"], "runtime_model_state_unknown")

    def test_history_identity_requires_exact_model_and_runtime(self):
        node = m3_node("node-a", task_type="summarize", loaded=True)
        history = [
            {"node_id": "node-a", "task_type": "summarize", "model_id": "summary_model",
             "runtime": "llama.cpp", "status": "completed", "latency_ms": 300},
            {"node_id": "node-a", "task_type": "summarize", "status": "completed",
             "latency_ms": 1},
            {"node_id": "node-a", "task_type": "summarize", "model_id": "other_model",
             "runtime": "llama.cpp", "status": "completed", "latency_ms": 2},
            {"node_id": "node-a", "task_type": "summarize", "model_id": "summary_model",
             "runtime": "other-runtime", "status": "completed", "latency_ms": 3},
        ]
        decision = decide(
            [node], history, {"id": "summarize", "type": "summarize"},
            policy(weights={"latency": 1, "energy": 0, "network_bytes": 0,
                           "reliability": 0, "memory": 0}, required=["latency"]), NOW,
        )
        candidate = decision["candidates"][0]
        self.assertEqual(candidate["latency_prediction_ms"], 300.0)
        self.assertEqual(candidate["latency_sample_count"], 1)

    def test_latency_relative_normalization_does_not_amplify_near_ties(self):
        from meshbrain_scheduler import _normalize_latency_component

        scores = _normalize_latency_component([5642.385, 5676.01288])
        self.assertEqual(scores[0], 0.0)
        self.assertAlmostEqual(scores[1], 0.005923, places=5)

    def test_latency_relative_normalization_represents_relative_slowdown(self):
        from meshbrain_scheduler import _normalize_latency_component

        scores = _normalize_latency_component([100.0, 200.0, 400.0])
        self.assertEqual(scores, [0.0, 0.5, 0.75])

    def test_decision_reports_normalization_method(self):
        nodes = [m3_node("node-a"), m3_node("node-b")]
        history = [
            {"node_id": "node-a", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "latency_ms": 100},
            {"node_id": "node-b", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "latency_ms": 101},
        ]
        decision = decide(
            nodes, history, {"id": "extract", "type": "ocr"},
            policy(weights={"latency": 1, "energy": 0, "network_bytes": 0,
                           "reliability": 0, "memory": 0}, required=["latency"]), NOW,
        )
        self.assertEqual(
            decision["normalization_methods"],
            {"latency": "relative_slowdown_from_best"},
        )

    def test_requested_model_must_be_declared_and_available(self):
        node = m3_node("node-a", task_type="summarize")
        with self.assertRaises(SchedulerError):
            decide(
                [node], [], {"id": "sum", "type": "summarize",
                             "parameters": {"model": "not-installed"}},
                policy(), NOW,
            )

    def test_unavailable_dynamic_executor_is_rejected(self):
        node = m3_node("node-a")
        node["capabilities"]["runtime_profile"]["executors"]["ocr"]["available"] = False
        with self.assertRaises(SchedulerError):
            decide([node], [], {"id": "extract", "type": "ocr"}, policy(), NOW)

    def test_incomplete_m3_contract_is_rejected(self):
        node = m3_node("node-a")
        del node["capabilities"]["manifest"]
        with self.assertRaises(SchedulerError):
            decide([node], [], {"id": "extract", "type": "ocr"}, policy(), NOW)

    def test_offline_node_is_rejected(self):
        with self.assertRaises(SchedulerError):
            decide([m3_node("node-a", status="offline")], [],
                   {"id": "extract", "type": "ocr"}, policy(), NOW)

    def test_stale_profile_is_rejected(self):
        node = m3_node("node-a")
        node["capabilities"]["runtime_profile"]["sampled_at"] = 900.0
        with self.assertRaises(SchedulerError):
            decide([node], [], {"id": "extract", "type": "ocr"}, policy(), NOW)

    def test_memory_requirement_fails_closed_when_measurement_unknown(self):
        node = m3_node("node-a", memory_available=None, memory_requirement=512)
        with self.assertRaises(SchedulerError) as context:
            decide([node], [], {"id": "extract", "type": "ocr"}, policy(), NOW)
        self.assertIn("required_memory_measurement_unknown_or_stale", str(context.exception))

    def test_insufficient_free_memory_is_rejected(self):
        node = m3_node("node-a", memory_available=128, memory_requirement=512)
        with self.assertRaises(SchedulerError):
            decide([node], [], {"id": "extract", "type": "ocr"}, policy(), NOW)

    def test_minimum_logical_cores_are_enforced(self):
        node = m3_node("node-a")
        node["capabilities"]["manifest"]["executors"]["ocr"]["resource_requirements"]["logical_cores_min"] = 12
        node["capabilities"]["manifest"]["hardware"]["logical_cores"] = 8
        with self.assertRaises(SchedulerError) as context:
            decide([node], [], {"id": "extract", "type": "ocr"}, policy(), NOW)
        self.assertIn("insufficient_logical_cores", str(context.exception))

    def test_required_gpu_is_enforced(self):
        node = m3_node("node-a")
        node["capabilities"]["manifest"]["executors"]["ocr"]["resource_requirements"]["gpu_required"] = True
        node["capabilities"]["manifest"]["hardware"]["gpu"]["status"] = "none"
        with self.assertRaises(SchedulerError) as context:
            decide([node], [], {"id": "extract", "type": "ocr"}, policy(), NOW)
        self.assertIn("required_gpu_unavailable", str(context.exception))

    def test_registry_task_mismatch_is_rejected(self):
        node = m3_node("node-a")
        node["tasks"] = []
        with self.assertRaises(SchedulerError) as context:
            decide([node], [], {"id": "extract", "type": "ocr"}, policy(), NOW)
        self.assertIn("registry_task_mismatch", str(context.exception))

    def test_connectivity_threshold_requires_a_fresh_valid_measurement(self):
        node = m3_node("node-a", rtt=None)
        constrained = policy(constraints={"max_profile_age_seconds": 30, "max_rtt_ms": 50})
        with self.assertRaises(SchedulerError) as context:
            decide([node], [], {"id": "extract", "type": "ocr"}, constrained, NOW)
        self.assertIn("connectivity_measurement_unknown_or_stale", str(context.exception))

    def test_connectivity_measurement_over_threshold_is_rejected(self):
        node = m3_node("node-a", rtt=75)
        constrained = policy(constraints={"max_profile_age_seconds": 30, "max_rtt_ms": 50})
        with self.assertRaises(SchedulerError):
            decide([node], [], {"id": "extract", "type": "ocr"}, constrained, NOW)

    def test_battery_threshold_requires_a_fresh_valid_measurement(self):
        node = m3_node("node-a", battery=None)
        constrained = policy(constraints={"max_profile_age_seconds": 30,
                                          "minimum_battery_percent": 20})
        with self.assertRaises(SchedulerError):
            decide([node], [], {"id": "extract", "type": "ocr"}, constrained, NOW)

    def test_missing_energy_component_is_not_imputed(self):
        node = m3_node("node-a")
        energy_policy = policy(
            name="energy-prioritized",
            weights={"latency": 0.1, "energy": 0.6, "network_bytes": 0.1,
                     "reliability": 0.1, "memory": 0.1},
            required=["energy"],
        )
        with self.assertRaises(SchedulerError) as context:
            decide([node], [], {"id": "extract", "type": "ocr"}, energy_policy, NOW)
        self.assertIn("energy", str(context.exception))

    def test_configured_power_class_creates_explicit_energy_proxy(self):
        node = m3_node("node-a")
        energy_policy = policy(
            name="energy-prioritized",
            weights={"latency": 0.1, "energy": 0.6, "network_bytes": 0.1,
                     "reliability": 0.1, "memory": 0.1},
            required=["energy"],
            priors={"latency_ms_by_task_type": {"ocr": 1000}},
            power_classes={"node-a": 5.0},
        )
        history = [{
            "node_id": "node-a", "task_type": "ocr", "status": "completed",
            "runtime": "Tesseract", "latency_ms": 1000, "busy_time_ms": 1000,
        }]
        decision = decide(
            [node], history, {"id": "extract", "type": "ocr"}, energy_policy, NOW
        )
        candidate = decision["candidates"][0]
        self.assertEqual(candidate["energy_source"], "configured_power_class_proxy")
        self.assertAlmostEqual(candidate["energy_joules_proxy"], 5.0)

    def test_network_bytes_component_uses_history_only(self):
        nodes = [m3_node("node-a"), m3_node("node-b")]
        history = [
            {"node_id": "node-a", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "network_bytes": 900},
            {"node_id": "node-b", "task_type": "ocr", "runtime": "Tesseract", "status": "completed", "network_bytes": 300},
        ]
        network_policy = policy(
            weights={"latency": 0, "energy": 0, "network_bytes": 1,
                     "reliability": 0, "memory": 0},
            required=["network_bytes"],
        )
        decision = decide(nodes, history, {"id": "extract", "type": "ocr"}, network_policy, NOW)
        self.assertEqual(decision["selected_worker"], "node-b")

    def test_reliability_penalty_uses_failed_over_observed_attempts(self):
        nodes = [m3_node("node-a"), m3_node("node-b")]
        history = [
            {"node_id": "node-a", "task_type": "ocr", "status": "failed"},
            {"node_id": "node-a", "task_type": "ocr", "status": "completed"},
            {"node_id": "node-b", "task_type": "ocr", "status": "completed"},
            {"node_id": "node-b", "task_type": "ocr", "status": "completed"},
        ]
        reliability_policy = policy(
            weights={"latency": 0, "energy": 0, "network_bytes": 0,
                     "reliability": 1, "memory": 0},
            required=["reliability"],
        )
        decision = decide(nodes, history, {"id": "extract", "type": "ocr"}, reliability_policy, NOW)
        self.assertEqual(decision["selected_worker"], "node-b")

    def test_component_with_partial_unknown_values_is_omitted_for_all(self):
        nodes = [m3_node("node-a"), m3_node("node-b")]
        history = [
            {"node_id": "node-a", "task_type": "ocr", "status": "completed", "latency_ms": 100},
        ]
        decision = decide(nodes, history, {"id": "extract", "type": "ocr"}, policy(), NOW)
        self.assertNotIn("latency", decision["active_components"])

    def test_decision_does_not_mutate_registry_history_or_task(self):
        nodes = [m3_node("node-a")]
        history = [{"node_id": "node-a", "task_type": "ocr", "status": "completed", "latency_ms": 100}]
        task = {"id": "extract", "type": "ocr"}
        before = copy.deepcopy((nodes, history, task))
        decide(nodes, history, task, policy(), NOW)
        self.assertEqual((nodes, history, task), before)

    def test_invalid_now_is_rejected(self):
        with self.assertRaises(SchedulerError):
            decide([m3_node("node-a")], [], {"id": "extract", "type": "ocr"}, policy(), float("nan"))


class PolicyAndPlacementFileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.project_root = Path(__file__).resolve().parents[1]

    def test_policy_profiles_are_valid_json_and_validated(self):
        for path in sorted((self.project_root / "config" / "policies").glob("*.json")):
            with self.subTest(policy=path.name):
                document = json.loads(path.read_text(encoding="utf-8"))
                validated = validate_policy(document)
                self.assertEqual(validated["name"], path.stem)

    def test_energy_policy_fails_closed_until_power_or_energy_history_is_configured(self):
        path = self.project_root / "config" / "policies" / "energy-prioritized.json"
        document = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(document["required_components"], ["energy"])
        self.assertEqual(document["power_class_watts_by_node"], {})

    def test_baseline_placement_files_are_valid(self):
        for path in sorted((self.project_root / "config" / "placements").glob("*.json")):
            with self.subTest(placement=path.name):
                document = json.loads(path.read_text(encoding="utf-8"))
                validated = validate_placement(document)
                self.assertEqual(validated["name"], path.stem)


class PinnedPlacementTests(unittest.TestCase):
    def setUp(self):
        self.placement = {
            "schema_version": "1.0",
            "name": "baseline-c",
            "pins": {
                "type:summarize": "node-b",
                "stage:extract_text": "node-a",
            },
            "on_unavailable": "fail",
        }

    def test_stage_pin_takes_precedence_over_type_pin(self):
        selected, decision = resolve_pinned_worker(
            [{"node_id": "node-a"}, {"node_id": "node-b"}],
            "extract_text", "summarize", self.placement,
        )
        self.assertEqual(selected["node_id"], "node-a")
        self.assertEqual(decision["pin_key_used"], "stage:extract_text")

    def test_type_pin_is_used_when_stage_pin_is_absent(self):
        selected, decision = resolve_pinned_worker(
            [{"node_id": "node-b"}], "summarize_text", "summarize", self.placement,
        )
        self.assertEqual(selected["node_id"], "node-b")
        self.assertEqual(decision["pin_key_used"], "type:summarize")

    def test_unavailable_pin_fails_without_fallback(self):
        with self.assertRaises(PinnedPlacementError) as context:
            resolve_pinned_worker(
                [{"node_id": "node-c"}], "extract_text", "ocr", self.placement,
            )
        self.assertIn("node-a", str(context.exception))
        self.assertIn("does not fall back", str(context.exception))

    def test_unknown_pin_is_rejected(self):
        with self.assertRaises(PinnedPlacementError):
            resolve_pinned_worker([], "unknown_stage", "vision", self.placement)

    def test_placement_does_not_allow_fallback_mode(self):
        bad = dict(self.placement, on_unavailable="round-robin")
        with self.assertRaises(SchedulerError):
            validate_placement(bad)

    def test_placement_is_defensively_copied(self):
        validated = validate_placement(self.placement)
        self.assertIsNot(validated, self.placement)
        self.assertIsNot(validated["pins"], self.placement["pins"])


if __name__ == "__main__":
    unittest.main()
