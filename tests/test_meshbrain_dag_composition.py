import json
import unittest
from pathlib import Path

from meshbrain_dag import (
    WorkflowValidationError,
    resolve_references,
    validate_workflow,
)


class MeshBrainDAGCompositionTests(unittest.TestCase):
    def setUp(self):
        self.workflow = {
            "workflow_version": "1.0",
            "workflow_name": "multimodal_composition_test",
            "inputs": {"image": {"type": "file", "required": True}},
            "tasks": [
                {
                    "id": "extract_text",
                    "type": "ocr",
                    "depends_on": [],
                    "input": {"image": {"$ref": "workflow.inputs.image"}},
                    "parameters": {},
                },
                {
                    "id": "classify_image",
                    "type": "vision",
                    "depends_on": [],
                    "input": {"image": {"$ref": "workflow.inputs.image"}},
                    "parameters": {"top_k": 3},
                },
                {
                    "id": "summarize_context",
                    "type": "summarize",
                    "depends_on": ["extract_text", "classify_image"],
                    "input": {
                        "text": {
                            "$concat": [
                                "OCR TEXT:\n",
                                {
                                    "$truncate": {
                                        "value": {
                                            "$ref": "tasks.extract_text.output.text"
                                        },
                                        "max_chars": 12,
                                        "suffix": "…",
                                    }
                                },
                                "\nVISION PREDICTIONS:\n",
                                {
                                    "$ref": (
                                        "tasks.classify_image.output.prediction_text"
                                    )
                                },
                            ]
                        }
                    },
                    "parameters": {"context_mode": "multimodal"},
                },
            ],
            "output": {
                "summary": {
                    "$ref": "tasks.summarize_context.output.summary"
                }
            },
        }

    def test_validates_multimodal_join_references_as_declared_dependencies(self):
        result = validate_workflow(self.workflow)
        self.assertEqual(result["task_count"], 3)
        self.assertEqual(
            result["topological_order"],
            ["extract_text", "classify_image", "summarize_context"],
        )

    def test_concat_and_truncate_resolve_coordinator_side_fusion(self):
        task_results = {
            "extract_text": {
                "output": {"text": "ABCDEFGHIJKLMNO"}
            },
            "classify_image": {
                "output": {
                    "prediction_text": "1. cat (70.0%)\n2. tabby (15.0%)"
                }
            },
        }

        resolved = resolve_references(
            self.workflow["tasks"][2]["input"],
            {"image": "sample.jpg"},
            task_results,
        )

        self.assertEqual(
            resolved["text"],
            "OCR TEXT:\nABCDEFGHIJK…\nVISION PREDICTIONS:\n"
            "1. cat (70.0%)\n2. tabby (15.0%)",
        )
        self.assertLessEqual(len("ABCDEFGHIJK…"), 12)

    def test_multimodal_workflow_file_loads_and_validates(self):
        workflow_path = (
            Path(__file__).resolve().parents[1]
            / "workflows"
            / "multimodal_image_to_summary.json"
        )
        from meshbrain_dag import load_workflow
        workflow = load_workflow(workflow_path)

        self.assertEqual(workflow["workflow_name"], "multimodal_image_to_summary")
        self.assertEqual(
            workflow["tasks"][2]["depends_on"],
            ["extract_text", "classify_image"],
        )
        self.assertEqual(
            workflow["tasks"][2]["parameters"]["context_mode"],
            "multimodal",
        )

    def test_multimodal_context_fits_oneplus_input_limit(self):
        workflow_path = (
            Path(__file__).resolve().parents[1]
            / "workflows"
            / "multimodal_image_to_summary.json"
        )
        from meshbrain_dag import load_workflow
        workflow = load_workflow(workflow_path)
        summarize_task = next(
            task for task in workflow["tasks"]
            if task["id"] == "summarize_context"
        )
        resolved = resolve_references(
            summarize_task["input"],
            {"image": "sample.jpg"},
            {
                "extract_text": {
                    "output": {"text": "OCR " * 5000}
                },
                "classify_image": {
                    "output": {
                        "prediction_text": (
                            "1. website (58.8%)\\n"
                            "2. menu (8.0%)\\n"
                            "3. ruler (4.2%)"
                        )
                    }
                },
            },
        )

        fused_text = resolved["text"]
        self.assertLessEqual(len(fused_text), 2200)
        self.assertIn("[OCR text truncated]", fused_text)
        self.assertIn("website (58.8%)", fused_text)

    def test_rejects_concat_with_non_string_literal(self):
        expression = {"$concat": ["text", 7]}
        with self.assertRaises(WorkflowValidationError):
            from meshbrain_dag import find_references
            find_references(expression)

    def test_rejects_unknown_expression_operator(self):
        expression = {"$join": ["a", "b"]}
        with self.assertRaises(WorkflowValidationError):
            from meshbrain_dag import find_references
            find_references(expression)

    def test_rejects_invalid_truncation_limit(self):
        expression = {
            "$truncate": {
                "value": {"$ref": "tasks.extract_text.output.text"},
                "max_chars": True,
            }
        }
        with self.assertRaises(WorkflowValidationError):
            from meshbrain_dag import find_references
            find_references(expression)

    def test_rejects_join_reference_without_dependency(self):
        workflow = json.loads(json.dumps(self.workflow))
        workflow["tasks"][2]["depends_on"] = ["extract_text"]
        with self.assertRaisesRegex(
            WorkflowValidationError,
            "without declaring a dependency",
        ):
            validate_workflow(workflow)


if __name__ == "__main__":
    unittest.main(verbosity=2)
