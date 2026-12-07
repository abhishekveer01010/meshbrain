import base64
import json
import re
import tempfile
import unittest
from pathlib import Path

import meshbrain_launcher as L

CONFIG = L.load_json(L.CONFIG_PATH)


def phone(caps, name="OnePlus"):
    return {"name": name, "location": "remote", "kind": "phone", "user": "u0_a387",
            "host": "10.0.0.5", "port": 8022, "remote_dir": "~/meshbrain_worker",
            "capabilities": caps}


def decode_bash(tab):
    return base64.b64decode(re.search(r"echo ([A-Za-z0-9+/=]+) \|", tab.script).group(1)).decode()


class Helpers(unittest.TestCase):
    def test_names(self):
        self.assertTrue(L.valid_name("OnePlus-1"))
        for bad in ("", "a b", "x;y", "a" * 40, "../x"):
            self.assertFalse(L.valid_name(bad))

    def test_ps_quote(self):
        self.assertEqual(L.ps_quote("it's"), "'it''s'")

    def test_bash_command_roundtrip(self):
        cmd = L.bash_remote_command("echo hi\nexec bash -l\n", "SSHD_x_app.py")
        b64 = re.search(r"echo ([A-Za-z0-9+/=]+) \|", cmd).group(1)
        self.assertEqual(base64.b64decode(b64).decode(), "echo hi\nexec bash -l\n")
        self.assertNotIn("'", cmd)
        self.assertNotIn('"', cmd)

    def test_powershell_command_roundtrip(self):
        cmd = L.powershell_remote_command("Set-Location C:\\MeshBrain\npython windows_worker.py\n")
        b64 = cmd.rsplit(" ", 1)[1]
        self.assertIn("windows_worker.py", base64.b64decode(b64).decode("utf-16-le"))


class Plans(unittest.TestCase):
    def titles(self, window):
        return [t.title for t in window.tabs]

    def test_phone_ocr_and_llm(self):
        w = L.build_remote_window(phone(["ocr", "llm"]), CONFIG, CONFIG["capabilities"])
        self.assertEqual(w.name, "MB-OnePlus")
        self.assertEqual(self.titles(w), [
            "SSHD_OnePlus_app.py", "SSHD_OnePlus_llmserver",
            "SSHD_OnePlus_Terminal3", "FILES_OnePlus"])

    def test_app_waits_for_llm_before_starting(self):
        w = L.build_remote_window(phone(["ocr", "llm"]), CONFIG, CONFIG["capabilities"])
        app = w.tabs[0].remote_text
        self.assertLess(app.index("curl -sf http://127.0.0.1:8080/health"), app.index("$__mb_py app.py"))
        self.assertLess(app.index("/health\" >/dev/null"), app.index("$__mb_py app.py"))   # already-running guard
        self.assertNotRegex(app, r"(?m)^py ")   # `py` is a Termux alias; not available in scripts
        self.assertTrue(app.rstrip().endswith("exec bash -l"))
        self.assertEqual(decode_bash(w.tabs[0]), app)
        self.assertIn("llama-server", w.tabs[1].remote_text)
        self.assertNotIn("waiting for", w.tabs[1].remote_text)   # the LLM tab itself never waits

    def test_llm_tab_skips_when_already_running(self):
        w = L.build_remote_window(phone(["ocr", "llm"]), CONFIG, CONFIG["capabilities"])
        llm = w.tabs[1].remote_text
        self.assertLess(llm.index("ALREADY running"), llm.index("llama-server --model") if "llama-server --model" in llm else llm.index("./build-opencl/bin/llama-server"))
        self.assertIn("pkill -f llama-server", llm)
        self.assertIn("\nfi\n", llm)

    def test_stop_script(self):
        script = "\n".join(CONFIG["kinds"]["phone"]["stop_lines"]) + "\n"
        self.assertIn("pkill -f app.py", script)
        self.assertNotIn("exec bash", script)

    def test_phone_ocr_only(self):
        w = L.build_remote_window(phone(["ocr"], "A71"), CONFIG, CONFIG["capabilities"])
        self.assertEqual(self.titles(w), [
            "SSHD_A71_app.py", "SSHD_A71_Terminal2", "SSHD_A71_Terminal3", "FILES_A71"])
        self.assertNotIn("waiting for llm", w.tabs[0].remote_text)

    def test_phone_no_capabilities(self):
        w = L.build_remote_window(phone([], "P"), CONFIG, CONFIG["capabilities"])
        self.assertEqual(len([t for t in w.tabs if t.title.startswith("SSHD_")]), 3)

    def test_custom_capability_gets_own_tab(self):
        caps = dict(CONFIG["capabilities"])
        caps["vision"] = {"tab": "vision", "lines": ["python vision.py"], "tasks": ["vision"]}
        w = L.build_remote_window(phone(["ocr", "llm", "vision"]), CONFIG, caps)
        self.assertEqual(self.titles(w), [
            "SSHD_OnePlus_app.py", "SSHD_OnePlus_llmserver", "SSHD_OnePlus_vision",
            "SSHD_OnePlus_Terminal4", "FILES_OnePlus"])

    def test_remote_pc(self):
        d = {"name": "PC2", "location": "remote", "kind": "pc", "user": "abhi",
             "host": "10.0.0.9", "port": 22, "remote_dir": "C:/MeshBrain", "capabilities": []}
        w = L.build_remote_window(d, CONFIG, CONFIG["capabilities"])
        self.assertEqual(self.titles(w)[0], "SSHD_PC2_windows_worker.py")
        self.assertIn("powershell -NoProfile -NoExit -EncodedCommand", w.tabs[0].script)
        self.assertEqual(len([t for t in w.tabs if t.title.startswith("SSHD_")]), 3)

    def test_local_and_coordinator(self):
        profile = {"workers": [{"name": "PC1", "location": "local", "kind": "pc"}]}
        coord, local, remote = L.build_plan(profile, CONFIG)
        self.assertEqual(coord.title, "COORDINATOR")
        self.assertIn("python coordinator.py", coord.script)
        self.assertEqual(local[0].title, "WORKER_PC1_local")
        self.assertIn("python windows_worker.py", local[0].script)
        self.assertEqual(remote, [])

    def test_files_tab(self):
        tab = L.files_tab(phone(["ocr"]), CONFIG, CONFIG["kinds"]["phone"])
        self.assertTrue(tab.workdir.endswith("OnePlus"))
        for text in ("function push", "function pull", "8022", "u0_a387", "~/meshbrain_worker"):
            self.assertIn(text, tab.script)
        self.assertNotIn("@@", tab.script)

    def test_ssh_tab_never_contains_password(self):
        w = L.build_remote_window(phone(["ocr", "llm"]), CONFIG, CONFIG["capabilities"])
        for tab in w.tabs:
            self.assertNotRegex(tab.script.lower(), r"password|1235678")

    def test_wt_args(self):
        tab = L.Tab("SSHD_x_app.py", "", "C:\\MeshBrain")
        args = L.wt_args("MB-x", tab, Path("C:/x.ps1"))
        self.assertIn("--suppressApplicationTitle", args)
        self.assertEqual(args[args.index("--title") + 1], "SSHD_x_app.py")
        self.assertFalse(any(";" in a for a in args))


class TerminalDetection(unittest.TestCase):
    def test_finds_alias_when_which_fails(self):
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as d:
            apps = Path(d) / "Microsoft" / "WindowsApps"
            apps.mkdir(parents=True)
            (apps / "wt.exe").write_text("")
            with mock.patch.object(L.shutil, "which", return_value=None), \
                 mock.patch.dict(os.environ, {"LOCALAPPDATA": d}):
                self.assertEqual(L.find_windows_terminal(CONFIG), str(apps / "wt.exe"))

    def test_none_when_missing_or_disabled(self):
        import os
        from unittest import mock
        with tempfile.TemporaryDirectory() as d:
            with mock.patch.object(L.shutil, "which", return_value=None), \
                 mock.patch.dict(os.environ, {"LOCALAPPDATA": d}):
                self.assertIsNone(L.find_windows_terminal(CONFIG))
        off = {"terminal": {"use_windows_terminal": False}}
        self.assertIsNone(L.find_windows_terminal(off))

    def test_wt_args_uses_given_path(self):
        tab = L.Tab("t", "", "C:\\x")
        self.assertEqual(L.wt_args("w", tab, Path("a.ps1"), "C:/wt.exe")[0], "C:/wt.exe")


class Verification(unittest.TestCase):
    NODES = [
        {"node_id": "android-ocr-01", "base_url": "http://10.0.0.5:5001", "tasks": ["ocr", "summarize"]},
        {"node_id": "windows-llm-01", "base_url": "http://10.0.0.2:5002", "tasks": ["ocr", "summarize"]},
    ]

    def test_match_remote_and_local(self):
        self.assertEqual(L.match_node(phone(["ocr"]), self.NODES, set())["node_id"], "android-ocr-01")
        local = {"name": "PC1", "location": "local"}
        self.assertEqual(L.match_node(local, self.NODES, {"10.0.0.2"})["node_id"], "windows-llm-01")
        self.assertIsNone(L.match_node(local, self.NODES, {"10.9.9.9"}))

    def test_expected_tasks(self):
        self.assertEqual(L.expected_tasks(phone(["ocr", "llm"]), CONFIG["capabilities"]), ["ocr", "summarize"])


class Profile(unittest.TestCase):
    def test_roundtrip(self):
        profile = {"version": 1, "workers": [phone(["ocr"])], "custom_capabilities": {}}
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "p.json"
            L.save_json(path, profile)
            self.assertEqual(L.load_json(path), profile)
            self.assertNotIn("password", path.read_text().lower())

    def test_key_install_script(self):
        script = L.key_install_script("bash", "ssh-ed25519 AAAA test")
        self.assertIn("chmod 600 ~/.ssh/authorized_keys", script)
        self.assertIn("mb_key_ok", script)

    def test_windows_key_install_is_noninteractive_and_exits(self):
        script = L.key_install_script("powershell", "ssh-ed25519 AAAA test")
        self.assertIn("-NonInteractive", script)
        self.assertNotIn("-NoExit", script)
        self.assertIn("administrators_authorized_keys", base64.b64decode(script.rsplit(" ", 1)[1]).decode("utf-16-le"))


if __name__ == "__main__":
    unittest.main()