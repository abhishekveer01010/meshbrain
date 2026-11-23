import copy
import unittest

from meshbrain_capabilities import (
    CapabilityValidationError,
    derive_available_tasks,
    make_measurement,
    validate_capability_document,
    validate_legacy_capabilities,
)


def sample_document():
    manifest = {
        "schema_version": "1.0",
        "executors": {
            "ocr": {
                "executor_id": "meshbrain.ocr.tesseract",
                "version": "1.0",
                "transport": "multipart/form-data",
                "input": {"type": "image"},
                "output": {"type": "text"},
                "runtime": {"name": "Tesseract", "version": None},
                "resource_requirements": {
                    "memory_min_mb": None,
                    "logical_cores_min": None,
                    "gpu_required": None,
                },
            },
            "summarize": {
                "executor_id": "meshbrain.summarize.llama_cpp",
                "version": "1.0",
                "transport": "application/json",
                "input": {"type": "text"},
                "output": {"type": "summary"},
                "runtime": {"name": "llama.cpp", "version": None},
            },
        },
        "models": {
            "summary_model": {
                "runtime": "llama.cpp",
                "name": "qwen2.5-1.5b",
                "memory_required_mb": None,
            }
        },
        "hardware": {
            "gpu": {"status": "unknown", "devices": []}
        },
    }
    profile = {
        "schema_version": "1.0",
        "sampled_at": 100.0,
        "executors": {
            "ocr": {"available": True, "status": "ready", "sampled_at": 100.0},
            "summarize": {
                "available": False,
                "status": "unavailable",
                "sampled_at": 100.0,
                "reason": "llama-server health check failed",
            },
        },
        "models": {
            "summary_model": {
                "available": False,
                "loaded": None,
                "warm": None,
                "sampled_at": 100.0,
            }
        },
        "resources": {
            "memory_available_mb": {
                "value": 1024.0,
                "unit": "MB",
                "source": "proc_meminfo",
                "sampled_at": 100.0,
                "valid": True,
            },
            "gpu_utilization_percent": {
                "value": None,
                "unit": "percent",
                "source": "not_supported",
                "sampled_at": 100.0,
                "valid": False,
            },
        },
        "network": {
            "rtt_ms": {
                "value": None,
                "unit": "ms",
                "source": "not_measured",
                "sampled_at": 100.0,
                "valid": False,
            }
        },
    }
    return {
        "protocol_version": "1.0",
        "capability_contract_version": "1.0",
        "node_id": "android-ocr-01",
        "tasks": ["ocr"],
        "engines": {
            "ocr": {"runtime": "Tesseract", "input_type": "image", "output_type": "text"}
        },
        "manifest": manifest,
        "runtime_profile": profile,
        "max_concurrent_tasks": 1,
    }


class LegacyCapabilityTests(unittest.TestCase):
    def test_m2_capability_document_remains_valid(self):
        legacy = {
            "protocol_version": "1.0",
            "node_id": "android-ocr-02",
            "tasks": ["ocr"],
            "engines": {"ocr": {"runtime": "Tesseract"}},
        }
        self.assertEqual(
            validate_capability_document(legacy)["tasks"], ["ocr"]
        )

    def test_legacy_validation_checks_expected_node_identity(self):
        legacy = {
            "protocol_version": "1.0",
            "node_id": "node-a",
            "tasks": [],
            "engines": {},
        }
        with self.assertRaises(CapabilityValidationError):
            validate_legacy_capabilities(legacy, expected_node_id="node-b")

    def test_duplicate_legacy_tasks_are_rejected(self):
        legacy = {
            "protocol_version": "1.0",
            "node_id": "node-a",
            "tasks": ["ocr", "ocr"],
            "engines": {},
        }
        with self.assertRaises(CapabilityValidationError):
            validate_legacy_capabilities(legacy)

    def test_invalid_legacy_engines_is_rejected(self):
        legacy = {
            "protocol_version": "1.0",
            "node_id": "node-a",
            "tasks": [],
            "engines": [],
        }
        with self.assertRaises(CapabilityValidationError):
            validate_legacy_capabilities(legacy)

    def test_require_m3_rejects_legacy_document(self):
        legacy = {
            "protocol_version": "1.0",
            "node_id": "node-a",
            "tasks": [],
            "engines": {},
        }
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(legacy, require_m3=True)


class M3CapabilityTests(unittest.TestCase):
    def test_valid_m3_document_passes(self):
        validated = validate_capability_document(sample_document(), require_m3=True)
        self.assertEqual(validated["tasks"], ["ocr"])
        self.assertEqual(validated["manifest"]["schema_version"], "1.0")

    def test_unknown_measurement_is_not_converted_to_zero(self):
        validated = validate_capability_document(sample_document(), require_m3=True)
        gpu = validated["runtime_profile"]["resources"]["gpu_utilization_percent"]
        self.assertIsNone(gpu["value"])
        self.assertFalse(gpu["valid"])

    def test_static_support_does_not_imply_runtime_availability(self):
        document = sample_document()
        self.assertIn("summarize", document["manifest"]["executors"])
        self.assertNotIn("summarize", document["tasks"])
        self.assertEqual(
            derive_available_tasks(document["manifest"], document["runtime_profile"]),
            ["ocr"],
        )

    def test_all_available_executors_are_advertised(self):
        document = sample_document()
        document["runtime_profile"]["executors"]["summarize"].update(
            {"available": True, "status": "ready"}
        )
        document["runtime_profile"]["models"]["summary_model"].update(
            {"available": True, "loaded": None, "warm": None}
        )
        document["tasks"] = ["ocr", "summarize"]
        self.assertEqual(
            validate_capability_document(document, require_m3=True)["tasks"],
            ["ocr", "summarize"],
        )

    def test_partial_m3_markers_are_rejected(self):
        document = sample_document()
        del document["runtime_profile"]
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_unsupported_contract_version_is_rejected(self):
        document = sample_document()
        document["capability_contract_version"] = "2.0"
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_manifest_executor_must_have_transport(self):
        document = sample_document()
        del document["manifest"]["executors"]["ocr"]["transport"]
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_unknown_transport_is_rejected(self):
        document = sample_document()
        document["manifest"]["executors"]["ocr"]["transport"] = "grpc"
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_runtime_profile_must_cover_all_declared_executors(self):
        document = sample_document()
        del document["runtime_profile"]["executors"]["summarize"]
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_runtime_availability_must_match_tasks(self):
        document = sample_document()
        document["runtime_profile"]["executors"]["summarize"].update(
            {"available": True, "status": "ready"}
        )
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_status_and_availability_contradiction_is_rejected(self):
        document = sample_document()
        document["runtime_profile"]["executors"]["ocr"].update(
            {"available": False, "status": "ready"}
        )
        document["tasks"] = []
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_model_loaded_and_warm_are_tristate(self):
        document = sample_document()
        document["runtime_profile"]["models"]["summary_model"]["loaded"] = None
        document["runtime_profile"]["models"]["summary_model"]["warm"] = None
        self.assertIsNone(
            validate_capability_document(document)["runtime_profile"]["models"]["summary_model"]["loaded"]
        )

    def test_undeclared_runtime_model_is_rejected(self):
        document = sample_document()
        document["runtime_profile"]["models"]["other"] = {
            "available": True, "loaded": False, "warm": False, "sampled_at": 100.0
        }
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_valid_measurement_requires_timestamp_and_source(self):
        document = sample_document()
        del document["runtime_profile"]["resources"]["memory_available_mb"]["source"]
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_valid_measurement_cannot_have_null_value(self):
        document = sample_document()
        item = document["runtime_profile"]["resources"]["memory_available_mb"]
        item.update({"value": None, "valid": True})
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_invalid_gpu_state_is_rejected(self):
        document = sample_document()
        document["manifest"]["hardware"]["gpu"]["status"] = "maybe"
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_validation_returns_defensive_copy(self):
        document = sample_document()
        validated = validate_capability_document(document)
        validated["manifest"]["executors"]["ocr"]["runtime"]["name"] = "changed"
        self.assertEqual(
            document["manifest"]["executors"]["ocr"]["runtime"]["name"], "Tesseract"
        )


    def test_unsupported_protocol_version_is_rejected(self):
        document = sample_document()
        document["protocol_version"] = "2.0"
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_invalid_logical_core_requirement_is_rejected(self):
        document = sample_document()
        document["manifest"]["executors"]["ocr"]["resource_requirements"] = {
            "logical_cores_min": 1.5
        }
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_zero_runtime_timestamp_is_rejected(self):
        document = sample_document()
        document["runtime_profile"]["executors"]["ocr"]["sampled_at"] = 0
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_invalid_model_reason_is_rejected(self):
        document = sample_document()
        document["runtime_profile"]["models"]["summary_model"]["reason"] = 123
        with self.assertRaises(CapabilityValidationError):
            validate_capability_document(document)

    def test_make_measurement_validates_and_preserves_unknown(self):
        value = make_measurement(None, "percent", "not_supported", 100.0, False)
        self.assertIsNone(value["value"])
        self.assertFalse(value["valid"])
        with self.assertRaises(CapabilityValidationError):
            make_measurement(None, "percent", "not_supported", 100.0, True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
