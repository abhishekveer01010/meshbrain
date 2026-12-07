from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

COORDINATOR_URL = "http://127.0.0.1:8000"
WINDOWS_URL = "http://10.105.162.132:5002"
ONEPLUS_ID = "android-ocr-01"
SAMSUNG_ID = "android-ocr-02"
WINDOWS_ID = "windows-llm-01"
ONEPLUS_URL = "http://10.105.162.98:5001"
SAMSUNG_URL = "http://10.105.162.198:5001"

PHONE_TARGETS = {
    ONEPLUS_ID: {
        "ssh_target": "u0_a387@10.105.162.98",
        "launcher": ".mb_SSHD_OnePlus_app.py.sh",
        "url": ONEPLUS_URL,
    },
    SAMSUNG_ID: {
        "ssh_target": "u0_a353@10.105.162.198",
        "launcher": ".mb_SSHD_Samsung_app.py.sh",
        "url": SAMSUNG_URL,
    },
}

REMOTE_HELPER_SOURCE = r'''import json, os, signal, subprocess, sys, time, urllib.request
from pathlib import Path

NODE = sys.argv[1]
LAUNCHER_NAME = sys.argv[2]
HOME = Path.home()
WD = (HOME / "meshbrain_worker").resolve()
LAUNCHER = HOME / LAUNCHER_NAME
HEALTH = "http://127.0.0.1:5001/health"


def proc_info(pid):
    base = Path("/proc") / str(pid)
    try:
        args = [x.decode("utf-8", "replace") for x in (base / "cmdline").read_bytes().split(b"\0") if x]
        cwd = os.path.realpath(base / "cwd")
        exe = os.path.realpath(base / "exe")
        return {"pid": int(pid), "cwd": cwd, "exe": exe, "args": args}
    except (OSError, PermissionError):
        return None


def workers():
    found = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        item = proc_info(entry)
        if not item or item["cwd"] != str(WD):
            continue
        is_python = "python" in os.path.basename(item["exe"]).lower()
        is_app = any(os.path.basename(arg) == "app.py" for arg in item["args"])
        if is_python and is_app:
            found.append(item)
    return found


def healthy():
    try:
        with urllib.request.urlopen(HEALTH, timeout=2) as response:
            value = json.loads(response.read().decode("utf-8"))
            return response.status == 200 and value.get("node_id") == NODE
    except Exception:
        return False


def stop_worker():
    running = workers()
    if len(running) > 1:
        raise RuntimeError("Multiple app.py processes found; refusing ambiguous stop")
    if not running:
        if healthy():
            raise RuntimeError("Port 5001 is healthy but no owned app.py process was identified; refusing to stop an unknown process")
        return {"status": "already_stopped", "node_id": NODE}
    item = running[0]
    pid = item["pid"]
    os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        current = [x for x in workers() if x["pid"] == pid]
        if not current:
            break
        time.sleep(0.15)
    if any(x["pid"] == pid for x in workers()):
        raise TimeoutError("Verified app.py did not exit after SIGTERM; no SIGKILL was sent")
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and healthy():
        time.sleep(0.2)
    if healthy():
        raise RuntimeError("Worker health endpoint remains active after app.py exit; refusing to claim offline")
    return {"status": "stopped", "node_id": NODE, "pid": pid, "cwd": item["cwd"], "command": item["args"]}


def start_worker():
    running = workers()
    if len(running) > 1:
        raise RuntimeError("Multiple app.py processes exist before recovery")
    if running:
        raise RuntimeError("An app.py process already exists; refusing to launch a duplicate")
    if not LAUNCHER.is_file():
        raise FileNotFoundError("Existing launcher missing: " + str(LAUNCHER))
    log_dir = WD / "m7_evidence"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / (NODE + "_f9_restore.log")
    with open(log_path, "ab") as log:
        subprocess.Popen(
            ["bash", str(LAUNCHER)], cwd=str(WD), stdin=subprocess.DEVNULL,
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
            close_fds=True,
        )
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        active = workers()
        if len(active) > 1:
            raise RuntimeError("Multiple app.py processes appeared during recovery")
        if len(active) == 1 and healthy():
            return {"status": "ready", "node_id": NODE, "pid": active[0]["pid"], "log": str(log_path)}
        time.sleep(0.4)
    raise TimeoutError("Worker did not become healthy within 150 seconds; log=" + str(log_path))


def main():
    if sys.argv[3] == "probe":
        found = workers()
        print(json.dumps({"node_id": NODE, "workers": found, "healthy": healthy()}))
    elif sys.argv[3] == "stop":
        print(json.dumps(stop_worker()))
    elif sys.argv[3] == "start":
        print(json.dumps(start_worker()))
    elif sys.argv[3] == "restart":
        stopped = stop_worker()
        started = start_worker()
        print(json.dumps({"stop": stopped, "start": started}))
    else:
        raise ValueError("Command must be probe, stop, start, or restart")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(type(exc).__name__ + ": " + str(exc), file=sys.stderr)
        sys.exit(1)
'''


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_text(value: datetime | None = None) -> str:
    value = value or utc_now()
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(data, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    os.replace(temp, path)


class F9Runner:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.coordinator_url = COORDINATOR_URL
        self.db = self.root / "data" / "state" / "meshbrain.db"
        self.config_path = self.root / "meshbrain_config.json"
        self.engine_path = self.root / "meshbrain_workflow_engine.py"
        self.workflow_source = self.root / "workflows" / "image_to_summary.json"
        self.image_path = self.root / "meshbrain_ocr_test.jpg"
        self.scheduler_path = self.root / "runs" / "scheduler_state.json"
        self.evidence_root = self.root / "runs" / "m7_evidence"
        stamp = utc_now().strftime("%Y%m%dT%H%M%SZ")
        self.run_dir = self.evidence_root / f"F9-001_attempt_{stamp}_{uuid.uuid4().hex[:6]}"
        self.workflow_path = self.run_dir / "f9_image_to_summary_workflow.json"
        self.engine_log = self.run_dir / "F9-001_engine.log"
        self.report_path = self.run_dir / "F9-001_report.json"
        self.db_backup = self.run_dir / "meshbrain_pre_f9.sqlite"
        self.remote_helper_local = self.run_dir / "m7_f9_worker_control.py"
        self.remote_helper_path = "~/meshbrain_worker/m7_evidence/m7_f9_worker_control.py"
        self.config = json.loads(self.config_path.read_text(encoding="utf-8-sig"))
        self.scheduler_original = self.scheduler_path.read_bytes() if self.scheduler_path.exists() else None
        self.ssh_commands: dict[str, list[str]] = {}
        self.stopped_nodes: list[str] = []
        self.restored_nodes: set[str] = set()
        self.engine: subprocess.Popen[str] | None = None
        self.engine_handle = None
        self.workflow_id: str | None = None
        self.original_incarnations: dict[str, Any] = {}
        self.initial_windows_tasks: list[str] = []
        self.report: dict[str, Any] = {
            "case": "F9",
            "run_id": "F9-001",
            "status": "starting",
            "started_at": utc_text(),
            "scenario": "Both Android worker processes are stopped; Windows coordinator and Windows worker remain online.",
            "phone_model_server_policy": "The OnePlus llama.cpp process is not stopped or modified.",
        }

    def db_connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(str(self.db), timeout=20)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=20000")
        return connection

    def nodes(self) -> dict[str, dict[str, Any]]:
        response = requests.get(self.coordinator_url + "/nodes", timeout=8)
        response.raise_for_status()
        items = response.json().get("nodes")
        if not isinstance(items, list):
            raise RuntimeError("Coordinator returned an invalid /nodes payload")
        return {
            item["node_id"]: item for item in items
            if isinstance(item, dict) and isinstance(item.get("node_id"), str)
        }

    def active_engine_processes(self) -> list[dict[str, Any]]:
        script = r"""
$ErrorActionPreference = 'Stop'
$items = @(Get-CimInstance -ClassName Win32_Process | Where-Object {
    $_.CommandLine -and $_.CommandLine -match '(?i)meshbrain_workflow_engine\.py' -and $_.ProcessId -ne $PID
} | Select-Object ProcessId, ParentProcessId, CommandLine)
ConvertTo-Json -InputObject $items -Compress -Depth 4
"""
        result = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
            text=True, capture_output=True, timeout=20,
        )
        if result.returncode:
            raise RuntimeError("Could not inspect workflow-engine processes: " + result.stderr.strip())
        if not result.stdout.strip():
            raise RuntimeError("Workflow process inspection returned no output")
        value = json.loads(result.stdout)
        if isinstance(value, dict):
            return [value]
        if isinstance(value, list):
            return value
        raise RuntimeError("Unexpected workflow process inspection result")

    def choose_ssh(self, node_id: str, target: str) -> list[str]:
        base = ["ssh", "-p", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2"]
        user_home = Path.home()
        # Try the project launcher key first, then the default ed25519 key, then SSH agent/config.
        keys = [user_home / ".ssh" / "meshbrain_ed25519", user_home / ".ssh" / "id_ed25519"]
        candidates: list[list[str]] = []
        for key in keys:
            if key.is_file():
                candidates.append(base + ["-i", str(key), "-o", "IdentitiesOnly=yes", target])
        candidates.append(base + [target])
        errors = []
        for command in candidates:
            try:
                result = subprocess.run(command + ["echo M7_F9_SSH_OK"], text=True, capture_output=True, timeout=15)
            except Exception as error:
                errors.append(str(error))
                continue
            if result.returncode == 0 and result.stdout.strip().endswith("M7_F9_SSH_OK"):
                return command
            errors.append((result.stderr or result.stdout).strip()[-350:])
        raise RuntimeError(f"SSH preflight failed for {node_id} ({target}): " + " | ".join(errors))

    def ssh(self, node_id: str, command: str, timeout: int = 30) -> str:
        result = subprocess.run(self.ssh_commands[node_id] + [command], text=True, capture_output=True, timeout=timeout)
        if result.returncode:
            detail = result.stderr.strip() or result.stdout.strip() or f"exit code {result.returncode}"
            raise RuntimeError(f"{node_id} SSH failed: {detail}")
        return result.stdout.strip()

    def upload_helper(self, node_id: str) -> None:
        target = PHONE_TARGETS[node_id]["ssh_target"]
        command = self.ssh_commands[node_id]
        # Mirror the chosen SSH identity/options for SCP.
        scp = ["scp", "-P", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8"]
        for index, token in enumerate(command):
            if token == "-i" and index + 1 < len(command):
                scp += ["-i", command[index + 1], "-o", "IdentitiesOnly=yes"]
                break
        remote_dir = "~/meshbrain_worker/m7_evidence"
        self.ssh(node_id, "mkdir -p " + remote_dir, timeout=12)
        result = subprocess.run(scp + [str(self.remote_helper_local), f"{target}:{remote_dir}/m7_f9_worker_control.py"], text=True, capture_output=True, timeout=25)
        if result.returncode:
            raise RuntimeError(f"Could not upload F9 control helper to {node_id}: " + result.stderr.strip())
        self.ssh(node_id, "python -m py_compile ~/meshbrain_worker/m7_evidence/m7_f9_worker_control.py", timeout=15)

    def remote_control(self, node_id: str, action: str, timeout: int = 25) -> dict[str, Any]:
        launcher = PHONE_TARGETS[node_id]["launcher"]
        output = self.ssh(node_id, f"python ~/meshbrain_worker/m7_evidence/m7_f9_worker_control.py {node_id} {launcher} {action}", timeout=timeout)
        try:
            return json.loads(output.splitlines()[-1])
        except Exception as error:
            raise RuntimeError(f"Unexpected {node_id} helper response: {output[-800:]}") from error

    def wait_node_status(self, node_id: str, expected: str, timeout: float = 45) -> dict[str, Any]:
        end = time.monotonic() + timeout
        last = None
        while time.monotonic() < end:
            last = self.nodes().get(node_id)
            if last and last.get("status") == expected:
                return last
            time.sleep(0.4)
        raise TimeoutError(f"{node_id} did not become {expected}; last registry record={last}")

    def db_workflow(self) -> dict[str, Any] | None:
        if not self.workflow_id:
            return None
        with self.db_connect() as connection:
            connection.row_factory = sqlite3.Row
            wf = connection.execute("SELECT * FROM workflows WHERE workflow_id=?", (self.workflow_id,)).fetchone()
            if not wf:
                return None
            stages = {
                row["stage_id"]: dict(row)
                for row in connection.execute("SELECT * FROM stages WHERE workflow_id=?", (self.workflow_id,)).fetchall()
            }
            attempts: dict[str, list[dict[str, Any]]] = {}
            for stage_id, stage in stages.items():
                attempts[stage_id] = [
                    dict(row) for row in connection.execute(
                        "SELECT * FROM attempts WHERE logical_task_id=? ORDER BY attempt_no",
                        (stage["logical_task_id"],),
                    ).fetchall()
                ]
            return {"workflow": dict(wf), "stages": stages, "attempts": attempts}

    def preflight(self) -> None:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        required = [self.db, self.config_path, self.engine_path, self.workflow_source, self.image_path]
        missing = [str(path) for path in required if not path.is_file()]
        if missing:
            raise FileNotFoundError("Missing required MeshBrain files: " + ", ".join(missing))
        if self.active_engine_processes():
            raise RuntimeError("An existing MeshBrain workflow-engine process is active; refusing F9")
        with self.db_connect() as connection:
            active = [row[0] for row in connection.execute("SELECT workflow_id FROM workflows WHERE status='running'")]
            self.workflow_ids_before = {row[0] for row in connection.execute("SELECT workflow_id FROM workflows")}
        if active:
            raise RuntimeError("Workflows are marked running; refusing F9: " + repr(active))
        current = self.nodes()
        for node_id in (ONEPLUS_ID, SAMSUNG_ID, WINDOWS_ID):
            node = current.get(node_id)
            if not node or node.get("status") != "online":
                raise RuntimeError(f"F9 preflight requires {node_id} online; found {node}")
            self.original_incarnations[node_id] = node.get("incarnation")
        windows_tasks = set(current[WINDOWS_ID].get("tasks", []))
        if not windows_tasks:
            raise RuntimeError("Windows worker advertises no capabilities")
        self.initial_windows_tasks = sorted(windows_tasks)
        if "ocr" not in windows_tasks or "summarize" not in windows_tasks:
            raise RuntimeError(
                "Current F9 live topology requires Windows to advertise both OCR and summarize; "
                f"Windows currently advertises {self.initial_windows_tasks}. No workers have been stopped."
            )
        self.report["initial_worker_registry"] = {
            node_id: {
                "status": current[node_id].get("status"),
                "incarnation": current[node_id].get("incarnation"),
                "incarnation_number": current[node_id].get("incarnation_number"),
                "tasks": current[node_id].get("tasks", []),
            }
            for node_id in (ONEPLUS_ID, SAMSUNG_ID, WINDOWS_ID)
        }
        for node_id, info in PHONE_TARGETS.items():
            self.ssh_commands[node_id] = self.choose_ssh(node_id, info["ssh_target"])
        # Verify each target's app process and compile the helper before changing either worker.
        self.remote_helper_local.write_text(REMOTE_HELPER_SOURCE, encoding="utf-8")
        for node_id in (ONEPLUS_ID, SAMSUNG_ID):
            self.upload_helper(node_id)
            probe = self.remote_control(node_id, "probe")
            if len(probe.get("workers", [])) != 1 or not probe.get("healthy"):
                raise RuntimeError(f"{node_id} must have exactly one healthy app.py process: {probe}")
        # Confirm the Windows worker remains healthy and genuinely offers both required tasks.
        for attempt in range(3):
            response = requests.get(WINDOWS_URL + "/capabilities", timeout=6)
            response.raise_for_status()
            doc = response.json()
            if doc.get("node_id") != WINDOWS_ID or not {"ocr", "summarize"}.issubset(set(doc.get("tasks", []))):
                raise RuntimeError("Windows local capability endpoint disagrees with coordinator registry")
            break
        self.report["windows_capabilities"] = self.initial_windows_tasks
        print("[F9] Preflight passed: all three workers healthy; Windows supports OCR and summarize; both phone SSH controls verified")

    def backup_db(self) -> None:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        with self.db_connect() as source, sqlite3.connect(str(self.db_backup)) as backup:
            source.backup(backup)
        print("[F9] SQLite backup:", self.db_backup)

    def stop_phones(self) -> None:
        for node_id in (ONEPLUS_ID, SAMSUNG_ID):
            result = self.remote_control(node_id, "stop", timeout=25)
            if result.get("status") != "stopped":
                raise RuntimeError(f"{node_id} did not report a controlled worker stop: {result}")
            self.stopped_nodes.append(node_id)
            self.report.setdefault("phone_stop", {})[node_id] = result
            print(f"[F9] {node_id} app.py stopped (PID {result.get('pid')})")
        for node_id in (ONEPLUS_ID, SAMSUNG_ID):
            node = self.wait_node_status(node_id, "offline", timeout=45)
            self.report.setdefault("offline_observed", {})[node_id] = {
                "observed_at": utc_text(),
                "incarnation": node.get("incarnation"),
                "last_seen_seconds_ago": node.get("last_seen_seconds_ago"),
            }
            print(f"[F9] Coordinator reports {node_id} offline")
        windows = self.nodes().get(WINDOWS_ID)
        if not windows or windows.get("status") != "online":
            raise RuntimeError("Windows coordinator/worker did not remain online after both phones went offline")
        self.report["windows_stayed_online_during_fault"] = True

    def launch_workflow(self) -> None:
        definition = json.loads(self.workflow_source.read_text(encoding="utf-8-sig"))
        definition["workflow_name"] = "m7_f9_both_phones_lost_windows_survives"
        definition["description"] = (
            "F9 resilience validation: both Android workers unavailable; Windows executes every supported stage."
        )
        write_json(self.workflow_path, definition)
        self.engine_handle = self.engine_log.open("w", encoding="utf-8", buffering=1)
        command = [
            sys.executable, "-u", str(self.engine_path),
            "--workflow", str(self.workflow_path),
            "--image", str(self.image_path),
            "--scheduler", "round-robin", "--resilient",
        ]
        self.engine = subprocess.Popen(
            command, cwd=self.root, stdout=self.engine_handle, stderr=subprocess.STDOUT,
            text=True, bufsize=1,
        )
        print("[F9] Launched image_to_summary while both Android workers are offline")
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            with self.db_connect() as connection:
                rows = connection.execute(
                    "SELECT workflow_id, definition_json FROM workflows ORDER BY started_at DESC"
                ).fetchall()
            for row in rows:
                if row["workflow_id"] in self.workflow_ids_before:
                    continue
                try:
                    saved_definition = json.loads(row["definition_json"])
                except (TypeError, json.JSONDecodeError):
                    continue
                if saved_definition.get("workflow_name") == "m7_f9_both_phones_lost_windows_survives":
                    self.workflow_id = row["workflow_id"]
                    self.report["workflow_id"] = self.workflow_id
                    print("[F9] Workflow identified from SQLite:", self.workflow_id)
                    return
            if self.engine.poll() is not None:
                raise RuntimeError("Workflow engine exited before workflow creation; see " + str(self.engine_log))
            time.sleep(0.2)
        raise TimeoutError("Workflow did not appear in SQLite within 40 seconds")

    def wait_engine(self) -> None:
        try:
            code = self.engine.wait(timeout=220) if self.engine else 1
        except subprocess.TimeoutExpired:
            self.engine.terminate()
            try:
                self.engine.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.engine.kill()
                self.engine.wait(timeout=5)
            raise TimeoutError("F9 workflow exceeded 220 seconds")
        if self.engine_handle:
            self.engine_handle.flush()
            self.engine_handle.close()
            self.engine_handle = None
        if code != 0:
            tail = self.engine_log.read_text(encoding="utf-8", errors="replace")[-6000:]
            raise RuntimeError(f"F9 engine exited with code {code}. Log tail:\n{tail}")

    def validate_workflow(self) -> None:
        snap = self.db_workflow()
        if not snap:
            raise RuntimeError("F9 workflow missing from SQLite")
        wf = snap["workflow"]
        stages = snap["stages"]
        attempts = snap["attempts"]
        ocr = stages.get("extract_text")
        summary = stages.get("summarize_text")
        ocr_attempts = attempts.get("extract_text", [])
        summary_attempts = attempts.get("summarize_text", [])
        checks = {
            "workflow_completed": wf.get("status") == "completed",
            "ocr_completed_on_windows": bool(ocr and ocr.get("status") == "completed"),
            "ocr_winner_is_windows": bool(ocr and ocr.get("winning_attempt_id") and len(ocr_attempts) == 1 and ocr_attempts[0].get("node_id") == WINDOWS_ID and ocr_attempts[0].get("accepted") == 1),
            "ocr_output_persisted": bool(ocr and ocr.get("output_json") and ocr.get("output_sha256")),
            "summary_completed_on_windows": bool(summary and summary.get("status") == "completed"),
            "summary_winner_is_windows": bool(summary and summary.get("winning_attempt_id") and len(summary_attempts) == 1 and summary_attempts[0].get("node_id") == WINDOWS_ID and summary_attempts[0].get("accepted") == 1),
            "summary_output_persisted": bool(summary and summary.get("output_json") and summary.get("output_sha256")),
            "no_phone_attempts": all(x.get("node_id") not in (ONEPLUS_ID, SAMSUNG_ID) for values in attempts.values() for x in values),
            "exactly_one_ocr_attempt": len(ocr_attempts) == 1,
            "exactly_one_summary_attempt": len(summary_attempts) == 1,
        }
        output_summary = None
        if summary and summary.get("output_json"):
            try:
                output_summary = json.loads(summary["output_json"]).get("summary")
            except Exception:
                pass
        checks["final_summary_nonempty"] = isinstance(output_summary, str) and bool(output_summary.strip())
        node_snapshot = self.nodes()
        checks["windows_remained_online"] = bool(node_snapshot.get(WINDOWS_ID) and node_snapshot[WINDOWS_ID].get("status") == "online")
        checks["both_phones_were_offline_at_validation"] = all(
            node_snapshot.get(node_id) and node_snapshot[node_id].get("status") == "offline"
            for node_id in (ONEPLUS_ID, SAMSUNG_ID)
        )
        for name, passed in checks.items():
            print(("PASS" if passed else "FAIL") + " | " + name)
        self.report.update({
            "validation_checks": checks,
            "workflow_status": wf.get("status"),
            "workflow_error": wf.get("error"),
            "ocr_attempts": ocr_attempts,
            "summary_attempts": summary_attempts,
            "ocr_output_sha256": ocr.get("output_sha256") if ocr else None,
            "summary_output_sha256": summary.get("output_sha256") if summary else None,
            "summary_preview": output_summary[:1000] if isinstance(output_summary, str) else None,
        })
        if not all(checks.values()):
            raise RuntimeError("F9 SQLite acceptance checks did not all pass; see the recorded evidence")
        self.report["status"] = "PASS_CORE"
        self.report["workflow_finished_at"] = wf.get("finished_at")
        print("\n[M7] F9 core PASS — both phones offline; Windows executed OCR and summarization; workflow completed.")

    def restore_phones(self) -> None:
        for node_id in (ONEPLUS_ID, SAMSUNG_ID):
            if node_id not in self.stopped_nodes:
                continue
            try:
                result = self.remote_control(node_id, "start", timeout=170)
                if result.get("status") != "ready":
                    raise RuntimeError("worker helper did not return ready: " + repr(result))
                online = self.wait_node_status(node_id, "online", timeout=45)
                self.restored_nodes.add(node_id)
                self.report.setdefault("restoration", {})[node_id] = {
                    "status": "online",
                    "pid": result.get("pid"),
                    "incarnation": online.get("incarnation"),
                    "incarnation_number": online.get("incarnation_number"),
                }
                print(f"[F9] {node_id} restored and online as incarnation {online.get('incarnation_number')}")
            except Exception as error:
                self.report.setdefault("restoration_errors", {})[node_id] = type(error).__name__ + ": " + str(error)
                print(f"[F9] ERROR restoring {node_id}: {error}", file=sys.stderr)

    def restore_scheduler(self) -> None:
        if self.scheduler_original is None:
            try:
                self.scheduler_path.unlink()
            except FileNotFoundError:
                pass
        else:
            self.scheduler_path.write_bytes(self.scheduler_original)

    def finalize_report(self) -> None:
        self.report["restored_workers"] = sorted(self.restored_nodes)
        self.report["environment_restored"] = self.scheduler_path.exists() == (self.scheduler_original is not None) and (
            self.scheduler_original is None or self.scheduler_path.read_bytes() == self.scheduler_original
        )
        if self.report.get("status") == "PASS_CORE" and len(self.restored_nodes) == 2 and self.report["environment_restored"]:
            self.report["status"] = "PASS"
        self.report["finished_at"] = utc_text()
        write_json(self.report_path, self.report)
        print("[F9] Original scheduler state restored")
        print("[F9] Evidence:", self.run_dir)

    def run(self) -> None:
        self.preflight()
        self.backup_db()
        self.stop_phones()
        self.launch_workflow()
        self.wait_engine()
        self.validate_workflow()

    def cleanup(self) -> None:
        if self.engine and self.engine.poll() is None:
            self.engine.terminate()
            try:
                self.engine.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.engine.kill()
                self.engine.wait(timeout=5)
        if self.engine_handle:
            try:
                self.engine_handle.flush()
                self.engine_handle.close()
            except Exception:
                pass
            self.engine_handle = None
        self.restore_phones()
        self.restore_scheduler()
        self.finalize_report()


def main() -> int:
    root = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
    runner = F9Runner(root)
    error: Exception | None = None
    try:
        runner.run()
    except KeyboardInterrupt:
        error = RuntimeError("F9 interrupted by user")
    except Exception as exc:
        error = exc
    finally:
        try:
            runner.cleanup()
        except Exception as cleanup_error:
            print("[F9] Cleanup error:", type(cleanup_error).__name__, cleanup_error, file=sys.stderr)
            if error is None:
                error = cleanup_error
    if error:
        print("M7 F9 stopped:", type(error).__name__, str(error), file=sys.stderr)
        print("Do not count F9 PASS unless the report and SQLite acceptance checks confirm the expected result.", file=sys.stderr)
        return 1
    if runner.report.get("status") != "PASS":
        print("F9 core workflow may have passed, but device/environment restoration is incomplete. See report.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
