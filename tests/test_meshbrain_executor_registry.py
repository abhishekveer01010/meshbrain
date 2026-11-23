import unittest

from meshbrain_executor_registry import (
    DuplicateExecutorError,
    ExecutorRegistry,
    ExecutorRegistryError,
    ExecutorSpec,
    UnknownExecutorError,
)


def make_spec(task_type="ocr", handler=None, **overrides):
    values = {
        "task_type": task_type,
        "executor_id": "meshbrain.ocr.tesseract" if task_type == "ocr" else f"meshbrain.{task_type}.test",
        "version": "1.0",
        "transport": "multipart/form-data",
        "input_contract": {"type": "image"},
        "output_contract": {"type": "text"},
        "runtime": {"name": "Tesseract"},
        "handler": handler or (lambda task: {"handled": task}),
        "resource_requirements": {"memory_min_mb": None, "gpu_required": None},
    }
    values.update(overrides)
    return ExecutorSpec(**values)


class ExecutorSpecTests(unittest.TestCase):
    def test_spec_creates_manifest_safe_metadata(self):
        spec = make_spec()
        entry = spec.to_manifest_entry()
        self.assertEqual(entry["executor_id"], "meshbrain.ocr.tesseract")
        self.assertEqual(entry["transport"], "multipart/form-data")
        self.assertNotIn("handler", entry)

    def test_invalid_task_type_is_rejected(self):
        with self.assertRaises(ExecutorRegistryError):
            make_spec(task_type="OCR")

    def test_invalid_executor_id_is_rejected(self):
        with self.assertRaises(ExecutorRegistryError):
            make_spec(executor_id="Bad ID")

    def test_invalid_transport_is_rejected(self):
        with self.assertRaises(ExecutorRegistryError):
            make_spec(transport="grpc")

    def test_handler_must_be_callable(self):
        with self.assertRaises(ExecutorRegistryError):
            make_spec(handler=42)

    def test_runtime_and_contracts_are_required(self):
        with self.assertRaises(ExecutorRegistryError):
            make_spec(runtime={})

    def test_spec_defensively_copies_metadata(self):
        input_contract = {"type": "image", "formats": ["png"]}
        spec = make_spec(input_contract=input_contract)
        input_contract["formats"].append("jpeg")
        self.assertEqual(spec.to_manifest_entry()["input"]["formats"], ["png"])


class ExecutorRegistryTests(unittest.TestCase):
    def setUp(self):
        self.registry = ExecutorRegistry()

    def test_register_and_dispatch(self):
        self.registry.register(make_spec(handler=lambda task: {"result": task["value"]}))
        self.assertEqual(self.registry.dispatch("ocr", {"value": "ok"}), {"result": "ok"})

    def test_duplicate_task_registration_is_rejected(self):
        self.registry.register(make_spec())
        with self.assertRaises(DuplicateExecutorError):
            self.registry.register(make_spec())

    def test_unknown_executor_is_rejected(self):
        with self.assertRaises(UnknownExecutorError):
            self.registry.dispatch("vision", {})

    def test_supports_and_task_types(self):
        self.registry.register(make_spec())
        self.assertTrue(self.registry.supports("ocr"))
        self.assertFalse(self.registry.supports("summarize"))
        self.assertEqual(self.registry.task_types(), ["ocr"])

    def test_manifest_contains_declared_executors_only(self):
        self.registry.register(make_spec())
        manifest = self.registry.build_manifest(
            hardware={"gpu": {"status": "unknown", "devices": []}}
        )
        self.assertEqual(manifest["schema_version"], "1.0")
        self.assertEqual(list(manifest["executors"]), ["ocr"])
        self.assertEqual(manifest["hardware"]["gpu"]["status"], "unknown")

    def test_dispatch_propagates_handler_error(self):
        def failing(_task):
            raise RuntimeError("executor failed")
        self.registry.register(make_spec(handler=failing))
        with self.assertRaisesRegex(RuntimeError, "executor failed"):
            self.registry.dispatch("ocr", {})

    def test_non_spec_registration_is_rejected(self):
        with self.assertRaises(ExecutorRegistryError):
            self.registry.register({"task_type": "ocr"})


if __name__ == "__main__":
    unittest.main(verbosity=2)
