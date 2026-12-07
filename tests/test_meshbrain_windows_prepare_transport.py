import unittest
from pathlib import Path
from unittest import mock

from meshbrain_onboarding import OnboardingManager, OnboardingError


class FakeLauncher:
    @staticmethod
    def ssh_args(device, config, tty=False, batch=False):
        return ["ssh", f"{device['user']}@{device['host']}"]


class WindowsPreparationTransportTests(unittest.TestCase):
    def setUp(self):
        self.manager = OnboardingManager(Path(__file__).resolve().parents[1], lambda: [])
        self.device = {
            "name": "windows-llm-02",
            "kind": "pc",
            "host": "10.152.122.58",
            "user": "AVISHKAR",
            "port": 22,
        }

    def test_large_preparation_script_is_transferred_then_invoked_with_short_command(self):
        transferred = {}
        commands = []

        def fake_scp(source, _device, _config, remote_path):
            transferred["remote_path"] = remote_path
            transferred["content"] = source.read_text(encoding="utf-8-sig")

        def fake_run_cmd(command, timeout, label):
            commands.append((command, timeout, label))
            if label == "Prepare Windows worker environment":
                return (
                    "Tesseract 5.5.0\n"
                    r"MB_TESSERACT_EXE=C:\Program Files\Tesseract-OCR\tesseract.exe"
                )
            return "REMOTE_DIRECTORY_READY"

        with mock.patch.object(self.manager, "_scp", side_effect=fake_scp), \
             mock.patch.object(self.manager, "_run_cmd", side_effect=fake_run_cmd):
            result = self.manager._prepare_windows(
                self.device, FakeLauncher, {}, "C:/MeshBrainWorker", 5002
            )

        self.assertEqual(result, r"C:\Program Files\Tesseract-OCR\tesseract.exe")
        self.assertEqual(
            transferred["remote_path"],
            "C:/MeshBrainWorker/.meshbrain_prepare_windows-llm-02.ps1",
        )
        self.assertIn("Find-MeshBrainTesseract", transferred["content"])
        self.assertIn("ProgramFiles", transferred["content"])
        self.assertIn("MB_TESSERACT_EXE=", transferred["content"])
        self.assertIn("New-NetFirewallRule", transferred["content"])
        self.assertEqual(len(commands), 2)
        for command, _timeout, _label in commands:
            self.assertLess(len(command[-1]), 2000)
        self.assertGreater(len(transferred["content"]), 3000)

    def test_prepare_requires_verified_tesseract_marker(self):
        with mock.patch.object(self.manager, "_scp"), \
             mock.patch.object(self.manager, "_run_cmd", side_effect=["REMOTE_DIRECTORY_READY", "MB_WINDOWS_PREPARED"]):
            with self.assertRaisesRegex(OnboardingError, "did not return a verified Tesseract executable path"):
                self.manager._prepare_windows(
                    self.device, FakeLauncher, {}, "C:/MeshBrainWorker", 5002
                )

    def test_remote_script_is_not_embedded_in_encoded_command(self):
        seen = []

        def fake_scp(source, _device, _config, _remote_path):
            seen.append(("scp", source.stat().st_size))

        def fake_run_cmd(command, timeout, label):
            seen.append((label, len(command[-1])))
            if label == "Prepare Windows worker environment":
                return r"MB_TESSERACT_EXE=C:\Program Files\Tesseract-OCR\tesseract.exe"
            return "OK"

        with mock.patch.object(self.manager, "_scp", side_effect=fake_scp), \
             mock.patch.object(self.manager, "_run_cmd", side_effect=fake_run_cmd):
            self.manager._prepare_windows(
                self.device, FakeLauncher, {}, "C:/MeshBrainWorker", 5002
            )

        script_size = next(value for name, value in seen if name == "scp")
        ssh_lengths = [value for name, value in seen if name != "scp"]
        self.assertGreater(script_size, 3000)
        self.assertTrue(all(length < 2000 for length in ssh_lengths))


if __name__ == "__main__":
    unittest.main()
