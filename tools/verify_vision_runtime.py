import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from meshbrain_vision import (
    MODEL_ID,
    MODEL_NAME,
    MODEL_SHA256,
    MODEL_SIZE_BYTES,
    MobileNetV2Classifier,
)


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify the local MeshBrain ONNX vision runtime.")
    parser.add_argument(
        "--image",
        default=str(PROJECT_ROOT / "meshbrain_ocr_test.jpg"),
        help="Image file used for one CPU inference smoke test.",
    )
    parser.add_argument("--top-k", type=int, default=5)
    args = parser.parse_args()

    model_directory = PROJECT_ROOT / "data" / "models" / "vision"
    classifier = MobileNetV2Classifier(
        model_path=model_directory / "mobilenetv2-12.onnx",
        labels_path=model_directory / "synset.txt",
        expected_size=MODEL_SIZE_BYTES,
        expected_sha256=MODEL_SHA256,
    )

    state = classifier.ensure_ready()
    output, metrics = classifier.predict(Path(args.image), top_k=args.top_k)
    print(json.dumps({
        "status": "passed",
        "model_id": MODEL_ID,
        "model_name": MODEL_NAME,
        "model_sha256": MODEL_SHA256,
        "model_size_bytes": MODEL_SIZE_BYTES,
        "runtime": state,
        "image": str(Path(args.image).resolve()),
        "metrics": metrics,
        "output": output,
    }, indent=2))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"VISION SMOKE TEST FAILED: {type(error).__name__}: {error}", file=sys.stderr)
        raise SystemExit(1)
