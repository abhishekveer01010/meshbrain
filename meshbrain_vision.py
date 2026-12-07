from __future__ import annotations

import hashlib
import importlib
import io
import math
import threading
import time
from pathlib import Path
from typing import Any, BinaryIO


MODEL_ID = "mobilenetv2-12"
MODEL_NAME = "MobileNetV2 1.0 FP32"
MODEL_SIZE_BYTES = 13_964_571
MODEL_SHA256 = "c0c3f76d93fa3fd6580652a45618618a220fced18babf65774ed169de0432ad5"
CLASS_COUNT = 1000
INPUT_WIDTH = 224
INPUT_HEIGHT = 224
RESIZE_SHORT_SIDE = 256
MAX_TOP_K = 10

IMAGENET_MEAN = (0.485, 0.456, 0.406)
IMAGENET_STD = (0.229, 0.224, 0.225)


class VisionRuntimeError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class VisionInputError(ValueError):
    pass


class MobileNetV2Classifier:
    def __init__(
        self,
        model_path: str | Path,
        labels_path: str | Path,
        expected_size: int | None = MODEL_SIZE_BYTES,
        expected_sha256: str | None = MODEL_SHA256,
        session_factory=None,
    ):
        self.model_path = Path(model_path)
        self.labels_path = Path(labels_path)
        self.expected_size = expected_size
        self.expected_sha256 = expected_sha256
        self.session_factory = session_factory
        self._lock = threading.Lock()
        self._session = None
        self._input_name = None
        self._output_name = None
        self._labels = None
        self._np = None
        self._image_module = None
        self._image_ops = None
        self._load_duration_ms = None

    @property
    def loaded(self) -> bool:
        return self._session is not None

    @property
    def load_duration_ms(self) -> float | None:
        return self._load_duration_ms

    def _load_labels(self) -> list[tuple[str, str]]:
        if not self.labels_path.is_file():
            raise VisionRuntimeError("labels_file_missing", "ImageNet labels file is missing.")

        try:
            lines = self.labels_path.read_text(encoding="utf-8").splitlines()
        except OSError as error:
            raise VisionRuntimeError("labels_file_unreadable", "ImageNet labels file could not be read.") from error

        labels = []
        for line in lines:
            value = line.strip()
            if not value:
                continue
            parts = value.split(maxsplit=1)
            if len(parts) != 2:
                raise VisionRuntimeError("labels_file_invalid", "ImageNet labels contain an invalid entry.")
            labels.append((parts[0], parts[1]))

        if len(labels) != CLASS_COUNT:
            raise VisionRuntimeError(
                "labels_count_mismatch",
                f"Expected {CLASS_COUNT} ImageNet labels; found {len(labels)}.",
            )
        return labels

    def _verify_model_file(self) -> None:
        if not self.model_path.is_file():
            raise VisionRuntimeError("model_file_missing", "ONNX vision model file is missing.")

        try:
            size = self.model_path.stat().st_size
        except OSError as error:
            raise VisionRuntimeError("model_file_unreadable", "ONNX vision model file could not be inspected.") from error

        if self.expected_size is not None and size != self.expected_size:
            raise VisionRuntimeError("model_size_mismatch", "ONNX vision model size does not match the expected artifact.")

        if self.expected_sha256 is not None:
            digest = hashlib.sha256()
            try:
                with self.model_path.open("rb") as handle:
                    for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                        digest.update(chunk)
            except OSError as error:
                raise VisionRuntimeError("model_file_unreadable", "ONNX vision model file could not be read.") from error
            if digest.hexdigest().lower() != self.expected_sha256.lower():
                raise VisionRuntimeError("model_checksum_mismatch", "ONNX vision model checksum does not match the expected artifact.")

    def _load_dependencies(self):
        try:
            np = importlib.import_module("numpy")
            image_module = importlib.import_module("PIL.Image")
            image_ops = importlib.import_module("PIL.ImageOps")
        except ImportError as error:
            raise VisionRuntimeError("vision_dependencies_missing", "NumPy and Pillow are required for vision inference.") from error

        runtime = None
        if self.session_factory is None:
            try:
                runtime = importlib.import_module("onnxruntime")
            except ImportError as error:
                raise VisionRuntimeError("onnxruntime_not_installed", "ONNX Runtime is not installed.") from error

            providers = runtime.get_available_providers()
            if "CPUExecutionProvider" not in providers:
                raise VisionRuntimeError("cpu_execution_provider_missing", "ONNX Runtime CPUExecutionProvider is unavailable.")
            factory = runtime.InferenceSession
        else:
            factory = self.session_factory

        return np, image_module, image_ops, factory

    def ensure_ready(self) -> dict[str, Any]:
        if self._session is not None:
            return {
                "available": True,
                "loaded": True,
                "model_id": MODEL_ID,
                "provider": "CPUExecutionProvider",
                "load_duration_ms": self._load_duration_ms,
            }

        with self._lock:
            if self._session is not None:
                return {
                    "available": True,
                    "loaded": True,
                    "model_id": MODEL_ID,
                    "provider": "CPUExecutionProvider",
                    "load_duration_ms": self._load_duration_ms,
                }

            load_start = time.perf_counter()
            self._verify_model_file()
            labels = self._load_labels()
            np, image_module, image_ops, factory = self._load_dependencies()

            try:
                session = factory(
                    str(self.model_path),
                    providers=["CPUExecutionProvider"],
                )
                inputs = session.get_inputs()
                outputs = session.get_outputs()
                session_providers = session.get_providers()
            except Exception as error:
                raise VisionRuntimeError("onnx_model_load_failed", "ONNX Runtime could not load the MobileNetV2 model.") from error

            if len(inputs) != 1 or len(outputs) != 1:
                raise VisionRuntimeError("onnx_model_contract_invalid", "MobileNetV2 must expose exactly one input and one output.")
            if "CPUExecutionProvider" not in session_providers:
                raise VisionRuntimeError("cpu_execution_provider_missing", "The loaded vision session is not using CPUExecutionProvider.")

            model_input = inputs[0]
            model_output = outputs[0]
            input_shape = list(model_input.shape)
            output_shape = list(model_output.shape)

            if (
                len(input_shape) != 4
                or input_shape[-3:] != [3, INPUT_HEIGHT, INPUT_WIDTH]
                or model_input.type != "tensor(float)"
            ):
                raise VisionRuntimeError("onnx_input_contract_invalid", "MobileNetV2 input must be a float NCHW RGB tensor with dimensions 3x224x224.")

            if (
                len(output_shape) != 2
                or output_shape[-1] != CLASS_COUNT
                or model_output.type != "tensor(float)"
            ):
                raise VisionRuntimeError("onnx_output_contract_invalid", "MobileNetV2 output must contain 1,000 float class scores.")

            self._session = session
            self._input_name = model_input.name
            self._output_name = model_output.name
            self._labels = labels
            self._np = np
            self._image_module = image_module
            self._image_ops = image_ops
            self._load_duration_ms = (time.perf_counter() - load_start) * 1000.0

            return {
                "available": True,
                "loaded": True,
                "model_id": MODEL_ID,
                "provider": "CPUExecutionProvider",
                "load_duration_ms": round(self._load_duration_ms, 2),
            }

    def _open_image(self, image_source):
        if isinstance(image_source, (bytes, bytearray, memoryview)):
            image_source = io.BytesIO(bytes(image_source))

        try:
            with self._image_module.open(image_source) as source:
                source.load()
                oriented = self._image_ops.exif_transpose(source)
                image = oriented.convert("RGB")
                original_size = image.size
                width, height = image.size
                scale = RESIZE_SHORT_SIDE / min(width, height)
                resized_width = max(INPUT_WIDTH, int(round(width * scale)))
                resized_height = max(INPUT_HEIGHT, int(round(height * scale)))
                image = image.resize(
                    (resized_width, resized_height),
                    resample=self._image_module.Resampling.BILINEAR,
                )
                left = (resized_width - INPUT_WIDTH) // 2
                top = (resized_height - INPUT_HEIGHT) // 2
                image = image.crop((left, top, left + INPUT_WIDTH, top + INPUT_HEIGHT))
                return image.copy(), original_size
        except VisionInputError:
            raise
        except Exception as error:
            raise VisionInputError("The attached file is not a supported, readable image.") from error

    def _preprocess(self, image_source):
        image, original_size = self._open_image(image_source)
        array = self._np.asarray(image, dtype=self._np.float32) / 255.0
        mean = self._np.asarray(IMAGENET_MEAN, dtype=self._np.float32)
        std = self._np.asarray(IMAGENET_STD, dtype=self._np.float32)
        array = (array - mean) / std
        tensor = self._np.transpose(array, (2, 0, 1))[self._np.newaxis, ...]
        return tensor.astype(self._np.float32, copy=False), original_size

    def predict(self, image_source: BinaryIO | bytes | bytearray | memoryview | str | Path, top_k: int = 5):
        if not isinstance(top_k, int) or isinstance(top_k, bool) or not 1 <= top_k <= MAX_TOP_K:
            raise VisionInputError(f"top_k must be an integer between 1 and {MAX_TOP_K}.")

        self.ensure_ready()
        total_start = time.perf_counter()
        preprocess_start = time.perf_counter()
        tensor, original_size = self._preprocess(image_source)
        preprocessing_time_ms = (time.perf_counter() - preprocess_start) * 1000.0

        inference_start = time.perf_counter()
        try:
            raw_output = self._session.run(
                [self._output_name],
                {self._input_name: tensor},
            )[0]
        except Exception as error:
            raise VisionRuntimeError("vision_inference_failed", "ONNX Runtime vision inference failed.") from error
        inference_time_ms = (time.perf_counter() - inference_start) * 1000.0

        scores = self._np.asarray(raw_output, dtype=self._np.float32)
        if scores.shape != (1, CLASS_COUNT) or not self._np.isfinite(scores).all():
            raise VisionRuntimeError("vision_output_invalid", "MobileNetV2 returned an invalid class-score tensor.")
        scores = scores[0]

        score_sum = float(scores.sum())
        if (
            bool((scores >= 0).all())
            and bool((scores <= 1).all())
            and math.isclose(score_sum, 1.0, rel_tol=1e-3, abs_tol=1e-3)
        ):
            probabilities = scores
        else:
            shifted = scores - scores.max()
            exponentials = self._np.exp(shifted)
            probabilities = exponentials / exponentials.sum()

        ranked_indices = self._np.argsort(probabilities)[::-1][:top_k]
        predictions = []
        for rank, index_value in enumerate(ranked_indices, start=1):
            index = int(index_value)
            class_id, label = self._labels[index]
            predictions.append({
                "rank": rank,
                "class_index": index,
                "class_id": class_id,
                "label": label,
                "confidence": round(float(probabilities[index]), 6),
            })

        prediction_text = "\n".join(
            f"{item['rank']}. {item['label']} ({item['confidence']:.1%})"
            for item in predictions
        )

        output = {
            "model_id": MODEL_ID,
            "model_name": MODEL_NAME,
            "class_count": CLASS_COUNT,
            "image_width": int(original_size[0]),
            "image_height": int(original_size[1]),
            "predictions": predictions,
            "prediction_text": prediction_text,
        }
        metrics = {
            "preprocessing_time_ms": round(preprocessing_time_ms, 2),
            "inference_time_ms": round(inference_time_ms, 2),
            "execution_time_ms": round((time.perf_counter() - total_start) * 1000.0, 2),
            "model_load_duration_ms": self._load_duration_ms,
        }
        return output, metrics
