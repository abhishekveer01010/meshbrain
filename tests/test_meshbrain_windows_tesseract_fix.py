
import unittest
from pathlib import Path
from unittest import mock

from meshbrain_onboarding import OnboardingManager, OnboardingError


class WindowsTesseractPreparationTests(unittest.TestCase):
    def setUp(self):
        self.manager = OnboardingManager(Path(__file__).resolve().parents[1], lambda: [])
        self.device = {
            "name": "windows-llm-02",
            "kind": "pc",
            "host": "192.168.1.60",
            "user": "worker",
            "port": 22,
        }

    def test_prepare_windows_finds_known_install_paths_and_returns_verified_path(self):
        captured = {}

        def fake_ssh_command(_device, _launcher, _config, script):
            captured.setdefault("ssh_scripts", []).append(script)
            return ["ssh", "mock"]

        def fake_scp(source, _device, _config, remote_path):
            captured["prepare_script"] = source.read_text(encoding="utf-8-sig")
            captured["remote_path"] = remote_path

        expected = r"C:\Program Files\Tesseract-OCR\tesseract.exe"

        with mock.patch.object(
            self.manager, "_ssh_command", side_effect=fake_ssh_command
        ), mock.patch.object(
            self.manager,
            "_run_cmd",
            return_value=f"Tesseract 5.5.0\nMB_TESSERACT_EXE={expected}",
        ), mock.patch.object(
            self.manager, "_scp", side_effect=fake_scp
        ) as scp_mock:
            resolved = self.manager._prepare_windows(
                self.device, None, {}, "C:/MeshBrainWorker", 5002
            )

        self.assertEqual(resolved, expected)
        self.assertTrue(scp_mock.called)

        script = captured["prepare_script"]
        self.assertIn("ProgramFiles", script)
        self.assertIn("Tesseract-OCR\\tesseract.exe", script)
        self.assertIn("SetEnvironmentVariable('Path'", script)
        self.assertIn("MB_TESSERACT_EXE=", script)
        self.assertIn("--version", script)

        self.assertEqual(
            captured["remote_path"],
            "C:/MeshBrainWorker/.meshbrain_prepare_windows-llm-02.ps1",
        )

    def test_prepare_windows_fails_if_remote_verification_marker_is_missing(self):
        with mock.patch.object(
            self.manager, "_ssh_command", return_value=["ssh", "mock"]
        ), mock.patch.object(
            self.manager, "_run_cmd", return_value="MB_WINDOWS_PREPARED"
        ), mock.patch.object(
            self.manager, "_scp"
        ) as scp_mock:
            with self.assertRaisesRegex(
                OnboardingError,
                "did not return a verified Tesseract executable path",
            ):
                self.manager._prepare_windows(
                    self.device, None, {}, "C:/MeshBrainWorker", 5002
                )

        self.assertTrue(scp_mock.called)


if __name__ == "__main__":
    unittest.main()
