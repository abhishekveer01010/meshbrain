import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import meshbrain_config


class MeshBrainConfigTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.config_path = Path(self.temp_dir.name) / "meshbrain_config.json"
        self.config = {
            "cluster": {"coordinator_url": "auto", "api_token": "local-test-token"},
            "worker": {"enabled": True, "node_id": "test-worker", "port": 5002, "advertise_host": "auto"},
        }

    def tearDown(self):
        self.temp_dir.cleanup()

    def _load_with_token(self, token):
        config = json.loads(json.dumps(self.config))
        config["cluster"]["api_token"] = token
        self.config_path.write_text(json.dumps(config), encoding="utf-8")
        with mock.patch.object(meshbrain_config, "CONFIG_PATH", self.config_path):
            return meshbrain_config.load_config()

    def test_accepts_non_placeholder_cluster_token(self):
        loaded = self._load_with_token("local-test-token")
        self.assertEqual(loaded["worker"]["node_id"], "test-worker")

    def test_rejects_shared_token_placeholder_used_by_onboarding_bundle(self):
        with self.assertRaisesRegex(ValueError, "Replace the placeholder API token"):
            self._load_with_token("PASTE_SHARED_COORDINATOR_TOKEN_HERE")

    def test_rejects_placeholder_tokens_case_insensitively(self):
        for token in ("your_token", "replace_me", "CHANGE_ME", "paste_your_token_here"):
            with self.subTest(token=token):
                with self.assertRaisesRegex(ValueError, "Replace the placeholder API token"):
                    self._load_with_token(token)


if __name__ == "__main__":
    unittest.main()
