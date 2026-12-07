import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CONFIG_MODULES = (
    ROOT / "meshbrain_config.py",
    ROOT / "Samsung" / "meshbrain_config.py",
    ROOT / "oneplus13R" / "meshbrain_config.py",
)


def load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class PlaceholderTokenValidationTests(unittest.TestCase):
    def test_all_active_worker_config_copies_reject_bundle_placeholder(self):
        for index, path in enumerate(CONFIG_MODULES):
            with self.subTest(path=str(path.relative_to(ROOT))):
                module = load_module(path, f"meshbrain_config_copy_{index}")
                with tempfile.TemporaryDirectory() as temp:
                    config_path = Path(temp) / "meshbrain_config.json"
                    config_path.write_text(json.dumps({
                        "cluster": {
                            "coordinator_url": "auto",
                            "api_token": "PASTE_SHARED_COORDINATOR_TOKEN_HERE",
                        },
                        "worker": {"node_id": "test-worker", "port": 5001},
                    }), encoding="utf-8")
                    module.CONFIG_PATH = config_path
                    with self.assertRaisesRegex(ValueError, "placeholder API token"):
                        module.load_config()

    def test_all_active_worker_config_copies_accept_non_placeholder_token(self):
        for index, path in enumerate(CONFIG_MODULES):
            with self.subTest(path=str(path.relative_to(ROOT))):
                module = load_module(path, f"meshbrain_config_valid_copy_{index}")
                with tempfile.TemporaryDirectory() as temp:
                    config_path = Path(temp) / "meshbrain_config.json"
                    config_path.write_text(json.dumps({
                        "cluster": {"coordinator_url": "auto", "api_token": "test-token-value"},
                        "worker": {"node_id": "test-worker", "port": 5001},
                    }), encoding="utf-8")
                    module.CONFIG_PATH = config_path
                    config = module.load_config()
                    self.assertEqual(config["worker"]["node_id"], "test-worker")


if __name__ == "__main__":
    unittest.main()
