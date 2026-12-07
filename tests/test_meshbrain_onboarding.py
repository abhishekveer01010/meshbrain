import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from meshbrain_onboarding import OnboardingManager, validate_onboarding_request


class RequestValidationTests(unittest.TestCase):
    def test_android_defaults_and_fields(self):
        data = validate_onboarding_request({
            "platform": "android", "node_id": "android-ocr-03",
            "host": "192.168.1.50", "ssh_user": "u0_a123",
        })
        self.assertEqual(data["ssh_port"], 8022)
        self.assertEqual(data["worker_port"], 5001)
        self.assertEqual(data["remote_dir"], "~/meshbrain_worker")

    def test_windows_defaults(self):
        data = validate_onboarding_request({
            "platform": "windows", "node_id": "windows-llm-02",
            "host": "worker-pc", "ssh_user": "abhi",
        })
        self.assertEqual(data["ssh_port"], 22)
        self.assertEqual(data["worker_port"], 5002)
        self.assertEqual(data["remote_dir"], "C:/MeshBrainWorker")

    def test_rejects_invalid_identifiers_hosts_and_paths(self):
        base = {"platform": "android", "node_id": "android-ocr-03", "host": "192.168.1.50", "ssh_user": "u0_a123"}
        for change in (
            {"node_id": "../bad"},
            {"node_id": "x" * 33},
            {"host": "host;whoami"},
            {"ssh_user": "user name"},
            {"remote_dir": "~/../../tmp"},
            {"worker_port": 70000},
        ):
            current = dict(base)
            current.update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate_onboarding_request(current)

    def test_rejects_windows_parent_traversal(self):
        with self.assertRaises(ValueError):
            validate_onboarding_request({
                "platform": "windows", "node_id": "windows-llm-02",
                "host": "192.168.1.60", "ssh_user": "abhi",
                "remote_dir": "C:/Temp/../Windows",
            })


class OnboardingManagerTests(unittest.TestCase):
    def make_root(self, root: Path):
        (root / "launcher").mkdir()
        (root / "meshbrain_config.json").write_text(json.dumps({
            "cluster": {"api_token": "test-token-only"},
            "ocr": {"language": "eng"},
            "llm": {"base_url": "http://127.0.0.1:11434", "model": "test-model"},
        }), encoding="utf-8")

    def test_generated_config_has_unique_id_and_internal_token(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.make_root(root)
            manager = OnboardingManager(root, lambda: [])
            data = validate_onboarding_request({
                "platform": "android", "node_id": "android-ocr-03",
                "host": "192.168.1.50", "ssh_user": "u0_a123",
            })
            config = manager._make_config(data)
            self.assertEqual(config["worker"]["node_id"], "android-ocr-03")
            self.assertEqual(config["cluster"]["api_token"], "test-token-only")
            self.assertNotIn("test-token-only", json.dumps(manager._snapshot("missing") or {}))

    def test_saved_connections_are_sanitized_and_remote_only(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.make_root(root)
            (root / "launcher").mkdir(exist_ok=True)
            profile = {
                "workers": [
                    {"name": "samsung", "location": "remote", "kind": "phone", "user": "u0_a353", "host": "192.168.1.50", "port": 8022, "remote_dir": "~/meshbrain_worker", "api_token": "must-not-leak", "private_key": "secret"},
                    {"name": "local", "location": "local", "kind": "pc"},
                ]
            }
            (root / "launcher" / "launcher_profile.json").write_text(json.dumps(profile), encoding="utf-8")
            manager = OnboardingManager(root, lambda: [])
            with mock.patch("meshbrain_launcher.load_json", side_effect=lambda path: json.loads(Path(path).read_text(encoding="utf-8"))):
                connections = manager.saved_connections()
            self.assertEqual(len(connections), 1)
            self.assertEqual(connections[0]["platform"], "android")
            self.assertEqual(connections[0]["ssh_user"], "u0_a353")
            self.assertNotIn("api_token", connections[0])
            self.assertNotIn("private_key", connections[0])

    def test_make_config_rejects_placeholder_coordinator_token(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.make_root(root)
            (root / "meshbrain_config.json").write_text(json.dumps({
                "cluster": {"api_token": "PASTE_SHARED_COORDINATOR_TOKEN_HERE"}
            }), encoding="utf-8")
            manager = OnboardingManager(root, lambda: [])
            data = validate_onboarding_request({
                "platform": "android", "node_id": "android-ocr-03",
                "host": "192.168.1.50", "ssh_user": "u0_a123",
            })
            with self.assertRaisesRegex(Exception, "usable cluster API token"):
                manager._make_config(data)

    def test_android_source_mapping_uses_real_worker_copy(self):
        root = Path(__file__).resolve().parents[1]
        manager = OnboardingManager(root, lambda: [])
        data = validate_onboarding_request({
            "platform": "android", "node_id": "android-ocr-03",
            "host": "192.168.1.50", "ssh_user": "u0_a123",
        })
        files = manager._source_files(data)
        names = [remote for _, remote in files]
        self.assertIn("app.py", names)
        self.assertIn("meshbrain_capabilities.py", names)
        self.assertIn("meshbrain_executor_registry.py", names)
        self.assertEqual(files[0][0].name, "app.py")
        self.assertEqual(files[0][0].parent.name, "Samsung")

    def test_start_rejects_registered_or_profile_duplicate_id(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.make_root(root)
            (root / "launcher" / "launcher_profile.json").write_text(json.dumps({
                "workers": [{"name": "android-ocr-03", "location": "remote"}]
            }), encoding="utf-8")
            manager = OnboardingManager(root, lambda: [])
            payload = {"platform": "android", "node_id": "android-ocr-03", "host": "192.168.1.50", "ssh_user": "u0_a123"}
            with self.assertRaisesRegex(ValueError, "saved Launcher profile"):
                manager.start(payload)

    def test_start_rejects_active_registry_id(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.make_root(root)
            manager = OnboardingManager(root, lambda: [{"node_id": "android-ocr-03", "status": "offline"}])
            payload = {"platform": "android", "node_id": "android-ocr-03", "host": "192.168.1.50", "ssh_user": "u0_a123"}
            with self.assertRaisesRegex(ValueError, "already exists in the coordinator registry"):
                manager.start(payload)

    def test_ssh_bootstrap_helper_imports_launcher_when_run_from_generated_dir(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "MeshBrain"
            generated = root / "launcher" / "generated"
            generated.mkdir(parents=True)
            config_path = root / "launcher" / "launcher_config.json"
            config_path.write_text("{}", encoding="utf-8")
            captured = {}

            fake_launcher = SimpleNamespace(
                CONFIG_PATH=config_path,
                GENERATED_DIR=generated,
                load_json=lambda path: {},
                Tab=lambda title, script, workdir: SimpleNamespace(
                    title=title, script=script, workdir=workdir
                ),
                local_script=lambda title, workdir, command: command,
                launch_tab=lambda window, tab, config, dry_run=False: captured.update(
                    {"window": window, "tab": tab}
                ),
            )
            manager = OnboardingManager(root, lambda: [])
            payload = {
                "platform": "android", "node_id": "android-ocr-03",
                "host": "192.168.1.50", "ssh_user": "u0_a123",
            }
            with mock.patch.object(manager, "_launcher", return_value=fake_launcher):
                manager.launch_ssh_bootstrap(payload)

            helper = generated / "onboard_ssh_android-ocr-03.py"
            helper_source = helper.read_text(encoding="utf-8")
            self.assertLess(
                helper_source.index("sys.path.insert(0, str(PROJECT_ROOT))"),
                helper_source.index("import meshbrain_launcher as launcher"),
            )

            # Prove the generated helper imports the project-root module even when
            # its process working directory is unrelated to the repository.
            (root / "meshbrain_launcher.py").write_text(
                "from pathlib import Path\n"
                "CONFIG_PATH = Path(__file__).with_name('launcher_config.json')\n"
                "def load_json(path): return {}\n"
                "def ensure_ssh_access(device, config):\n"
                "    print('LAUNCHER_IMPORT_OK')\n"
                "    return True\n",
                encoding="utf-8",
            )
            outside = Path(temp) / "unrelated-working-directory"
            outside.mkdir()
            result = subprocess.run(
                [sys.executable, str(helper)], cwd=outside, input="\n",
                capture_output=True, text=True, timeout=15, check=False,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("LAUNCHER_IMPORT_OK", result.stdout)

    def test_probe_rejects_health_identity_mismatch(self):
        manager = OnboardingManager(Path(__file__).resolve().parents[1], lambda: [])
        with mock.patch("meshbrain_onboarding.urllib.request.urlopen") as urlopen:
            response = mock.MagicMock()
            response.status = 200
            response.__enter__.return_value = response
            response.read.return_value = json.dumps({"node_id": "wrong-node", "status": "online"}).encode()
            urlopen.return_value = response
            with self.assertRaisesRegex(Exception, "identity mismatch"):
                manager._probe_worker_endpoint("http://192.168.1.50:5001", "android-ocr-03")

    def test_successful_job_reports_registration_without_secret(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            self.make_root(root)
            for sub, name in (("Samsung", "app.py"), ("Samsung", "meshbrain_config.py"),
                              ("Samsung", "meshbrain_discovery.py"), ("Samsung", "meshbrain_membership.py"),
                              ("", "meshbrain_capabilities.py"), ("", "meshbrain_executor_registry.py")):
                directory = root / sub
                directory.mkdir(exist_ok=True)
                (directory / name).write_text("pass\n", encoding="utf-8")
            nodes = []
            manager = OnboardingManager(root, lambda: nodes)
            data = validate_onboarding_request({
                "platform": "android", "node_id": "android-ocr-03",
                "host": "192.168.1.50", "ssh_user": "u0_a123",
            })
            job_id = "a1b2c3d4e5f6"
            manager._jobs[job_id] = {"job_id": job_id, "node_id": data["node_id"], "status": "queued", "events": []}
            manager._active_nodes.add(data["node_id"])
            node = {"node_id": data["node_id"], "status": "online", "base_url": "http://192.168.1.50:5001", "tasks": ["ocr"]}
            nodes.append(node)
            with mock.patch.object(manager, "check_ssh"), \
                 mock.patch.object(manager, "_prepare_android"), \
                 mock.patch.object(manager, "_scp"), \
                 mock.patch.object(manager, "_run_cmd"), \
                 mock.patch.object(manager, "_profile_add"), \
                 mock.patch.object(manager, "_launch_worker"), \
                 mock.patch.object(manager, "_probe_worker_endpoint", return_value={"base_url": "http://192.168.1.50:5001", "tasks": ["ocr"]}), \
                 mock.patch("meshbrain_launcher.load_json", return_value={"ssh": {"key_path": "~/.ssh/x", "connect_timeout_seconds": 6, "extra_options": []}}):
                manager._run(job_id, data)
            result = manager.get(job_id)
            self.assertEqual(result["status"], "completed")
            self.assertTrue(result["registered"])
            self.assertNotIn("api_token", result)
            self.assertNotIn("test-token-only", json.dumps(result))


if __name__ == "__main__":
    unittest.main()
