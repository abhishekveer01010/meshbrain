import hashlib
import io
import tempfile
import unittest
from pathlib import Path

import numpy as np
from PIL import Image

from meshbrain_vision import (
    CLASS_COUNT,
    INPUT_HEIGHT,
    INPUT_WIDTH,
    MobileNetV2Classifier,
    VisionInputError,
    VisionRuntimeError,
)


class _Node:
    def __init__(self, name, shape, tensor_type="tensor(float)"):
        self.name = name
        self.shape = shape
        self.type = tensor_type


class _FakeSession:
    def __init__(self, scores=None, input_shape=None, output_shape=None):
        self.scores = scores if scores is not None else np.zeros((1, CLASS_COUNT), dtype=np.float32)
        self._inputs = [_Node("input", input_shape or ["batch_size", 3, INPUT_HEIGHT, INPUT_WIDTH])]
        self._outputs = [_Node("output", output_shape or ["batch_size", CLASS_COUNT])]
        self.calls = []

    def get_inputs(self):
        return self._inputs

    def get_outputs(self):
        return self._outputs

    def get_providers(self):
        return ["CPUExecutionProvider"]

    def run(self, output_names, feed):
        self.calls.append((output_names, feed))
        return [self.scores]


class MeshBrainVisionTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory(prefix="meshbrain-vision-test-")
        self.root = Path(self.temp_dir.name)
        self.model_path = self.root / "model.onnx"
        self.labels_path = self.root / "synset.txt"
        self.model_bytes = b"fake-onnx-model"
        self.model_path.write_bytes(self.model_bytes)
        labels = [f"n{index:08d} class label {index}" for index in range(CLASS_COUNT)]
        self.labels_path.write_text("\n".join(labels) + "\n", encoding="utf-8")
        self.model_hash = hashlib.sha256(self.model_bytes).hexdigest()

    def tearDown(self):
        self.temp_dir.cleanup()

    def _classifier(self, session, expected_size=None, expected_hash=None):
        return MobileNetV2Classifier(
            model_path=self.model_path,
            labels_path=self.labels_path,
            expected_size=len(self.model_bytes) if expected_size is None else expected_size,
            expected_sha256=self.model_hash if expected_hash is None else expected_hash,
            session_factory=lambda path, providers: session,
        )

    def _image_bytes(self, size=(300, 500), color=(255, 0, 0)):
        image = Image.new("RGB", size, color=color)
        stream = io.BytesIO()
        image.save(stream, format="PNG")
        return stream.getvalue()

    def test_readiness_validates_model_and_loads_cpu_session(self):
        session = _FakeSession()
        classifier = self._classifier(session)

        state = classifier.ensure_ready()

        self.assertTrue(state["available"])
        self.assertTrue(state["loaded"])
        self.assertEqual(state["provider"], "CPUExecutionProvider")
        self.assertEqual(classifier._input_name, "input")
        self.assertEqual(classifier._output_name, "output")

    def test_model_checksum_mismatch_fails_closed_before_session_creation(self):
        session = _FakeSession()
        classifier = self._classifier(session, expected_hash="0" * 64)

        with self.assertRaises(VisionRuntimeError) as context:
            classifier.ensure_ready()

        self.assertEqual(context.exception.code, "model_checksum_mismatch")
        self.assertFalse(classifier.loaded)

    def test_invalid_onnx_input_contract_is_rejected(self):
        session = _FakeSession(input_shape=["batch_size", 3, 256, 256])
        classifier = self._classifier(session)

        with self.assertRaises(VisionRuntimeError) as context:
            classifier.ensure_ready()

        self.assertEqual(context.exception.code, "onnx_input_contract_invalid")

    def test_label_count_mismatch_is_rejected(self):
        self.labels_path.write_text("n00000001 only one label\n", encoding="utf-8")
        classifier = self._classifier(_FakeSession())

        with self.assertRaises(VisionRuntimeError) as context:
            classifier.ensure_ready()

        self.assertEqual(context.exception.code, "labels_count_mismatch")

    def test_preprocessing_returns_normalized_nchw_float_tensor(self):
        classifier = self._classifier(_FakeSession())
        classifier.ensure_ready()

        tensor, original_size = classifier._preprocess(self._image_bytes())

        self.assertEqual(tensor.shape, (1, 3, INPUT_HEIGHT, INPUT_WIDTH))
        self.assertEqual(tensor.dtype, np.float32)
        self.assertEqual(original_size, (300, 500))
        self.assertAlmostEqual(float(tensor[0, 0, 0, 0]), (1.0 - 0.485) / 0.229, places=3)
        self.assertAlmostEqual(float(tensor[0, 1, 0, 0]), (0.0 - 0.456) / 0.224, places=3)

    def test_prediction_returns_ranked_labels_and_probabilities(self):
        scores = np.zeros((1, CLASS_COUNT), dtype=np.float32)
        scores[0, 17] = 7.0
        scores[0, 4] = 5.0
        session = _FakeSession(scores=scores)
        classifier = self._classifier(session)

        output, metrics = classifier.predict(self._image_bytes(), top_k=2)

        self.assertEqual(output["model_id"], "mobilenetv2-12")
        self.assertEqual(len(output["predictions"]), 2)
        self.assertEqual(output["predictions"][0]["class_index"], 17)
        self.assertEqual(output["predictions"][0]["class_id"], "n00000017")
        self.assertEqual(output["predictions"][1]["class_index"], 4)
        self.assertGreater(output["predictions"][0]["confidence"], output["predictions"][1]["confidence"])
        self.assertGreaterEqual(output["predictions"][0]["confidence"], 0.0)
        self.assertLessEqual(output["predictions"][0]["confidence"], 1.0)
        self.assertIn("1. class label 17", output["prediction_text"])
        self.assertIn("\n2. class label 4", output["prediction_text"])
        self.assertIn("inference_time_ms", metrics)
        self.assertEqual(session.calls[0][0], ["output"])
        self.assertEqual(session.calls[0][1]["input"].shape, (1, 3, 224, 224))

    def test_invalid_image_is_reported_as_input_error(self):
        classifier = self._classifier(_FakeSession())

        with self.assertRaises(VisionInputError):
            classifier.predict(b"not-an-image")

    def test_top_k_bounds_are_enforced(self):
        classifier = self._classifier(_FakeSession())

        with self.assertRaises(VisionInputError):
            classifier.predict(self._image_bytes(), top_k=0)

        with self.assertRaises(VisionInputError):
            classifier.predict(self._image_bytes(), top_k=True)


if __name__ == "__main__":
    unittest.main()
