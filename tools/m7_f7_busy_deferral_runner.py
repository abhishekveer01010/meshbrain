from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

ONEPLUS_ID = "android-ocr-01"
WINDOWS_ID = "windows-llm-01"
SAMSUNG_ID = "android-ocr-02"
ONEPLUS_URL = "http://10.105.162.98:5001"
COORDINATOR_URL = "http://127.0.0.1:8000"
SSH_TARGET = "u0_a387@10.105.162.98"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_text(value: datetime | None = None) -> str:
    value = value or utc_now()
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str), encoding="utf-8")
    temporary.replace(path)


def slots_busy(value: Any) -> bool:
    if isinstance(value, dict):
        return value.get("is_processing") is True or any(slots_busy(x) for x in value.values())
    if isinstance(value, list):
        return any(slots_busy(x) for x in value)
    return False


def blocker_text() -> str:
    sentence = (
        "The regional operations team reviewed the quarterly inventory, delivery records, "+
        "warehouse movements, maintenance schedule, supplier notices, and customer orders. "+
        "Several departments submitted independent updates that must be reconciled before "+
        "the final report is issued. The operations lead asked the analyst to preserve dates, "+
        "quantities, locations, responsible teams, and unresolved discrepancies."
    )
    text = (sentence * 12).strip()
    return text[:2180]


class F7Runner:
    def __init__(self, root: Path, coordinator_url: str = COORDINATOR_URL):
        self.root = root.resolve()
        self.coordinator_url = coordinator_url.rstrip("/")
        self.config_path = self.root / "meshbrain_config.json"
        self.db_path = self.root / "data" / "state" / "meshbrain.db"
        self.scheduler_path = self.root / "runs" / "scheduler_state.json"
        self.evidence_root = self.root / "runs" / "m7_evidence"
        stamp = utc_now().strftime("%Y%m%dT%H%M%SZ")
        self.run_dir = self.evidence_root / f"F7-001_attempt_{stamp}_{uuid.uuid4().hex[:6]}"
        self.log_path = self.run_dir / "F7-001_console.log"
        self.report_path = self.run_dir / "F7-001_report.json"
        self.workflow_path = self.run_dir / "f7_busy_deferral_workflow.json"
        self.config = json.loads(self.config_path.read_text(encoding="utf-8-sig"))
        self.api_token = self.config["cluster"]["api_token"]
        self.scheduler_original = self.scheduler_path.read_bytes() if self.scheduler_path.exists() else None
        self.engine: subprocess.Popen[str] | None = None
        self.engine_log = None
        self.blocker_thread: threading.Thread | None = None
        self.blocker_result: dict[str, Any] = {}
        self.blocker_started = threading.Event()
        self.workflow_id: str | None = None
        self.report: dict[str, Any] = {
            "case": "F7",
            "run_id": "F7-001",
            "status": "starting",
            "started_at": utc_text(),
            "injection": "A direct, valid OnePlus summarization request occupies its single worker slot while the workflow submits its own summarization job.",
            "scheduler_seed": {"summarize": WINDOWS_ID},
        }
        self.ssh = [
            "ssh", "-p", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", SSH_TARGET
        ]

    def db_connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(str(self.db_path), timeout=15)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=15000")
        return connection

    def backup_database(self) -> Path:
        backup = self.run_dir / "meshbrain_pre_f7.sqlite"
        with self.db_connect() as source, sqlite3.connect(str(backup)) as destination:
            source.backup(destination)
        print(f"[F7] SQLite backup: {backup}")
        return backup

    def ssh_run(self, remote_command: str, timeout: int = 30) -> str:
        result = subprocess.run(self.ssh + [remote_command], capture_output=True, text=True, timeout=timeout)
        if result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip() or f"exit code {result.returncode}"
            raise RuntimeError("OnePlus SSH failed: " + detail)
        return result.stdout.strip()

    def read_slots(self) -> dict[str, Any]:
        output = self.ssh_run("curl -fsS --max-time 3 http://127.0.0.1:8080/slots", timeout=8)
        try:
            data = json.loads(output)
        except json.JSONDecodeError as error:
            raise RuntimeError("OnePlus llama-server /slots returned invalid JSON: " + output[:500]) from error
        if not isinstance(data, (dict, list)):
            raise RuntimeError("Unexpected OnePlus /slots response")
        return data if isinstance(data, dict) else {"slots": data}

    def nodes(self) -> dict[str, dict[str, Any]]:
        response = requests.get(self.coordinator_url + "/nodes", timeout=8)
        response.raise_for_status()
        raw = response.json().get("nodes")
        if not isinstance(raw, list):
            raise RuntimeError("Coordinator returned an invalid node list")
        return {node.get("node_id"): node for node in raw if isinstance(node, dict) and node.get("node_id")}

    def preflight(self) -> None:
        required = [
            self.root / "meshbrain_workflow_engine.py",
            self.config_path,
            self.db_path,
            self.root / "meshbrain_ocr_test.jpg",
        ]
        missing = [str(path) for path in required if not path.is_file()]
        if missing:
            raise FileNotFoundError("Missing required MeshBrain files: " + ", ".join(missing))
        with self.db_connect() as connection:
            active = connection.execute("SELECT workflow_id FROM workflows WHERE status='running'").fetchall()
            existing_ids = {row[0] for row in connection.execute("SELECT workflow_id FROM workflows")}
        if active:
            raise RuntimeError("Another workflow is marked running; refusing F7: " + repr([x[0] for x in active]))
        self.report["workflow_ids_before"] = sorted(existing_ids)

        nodes = self.nodes()
        for node_id in (ONEPLUS_ID, WINDOWS_ID):
            node = nodes.get(node_id)
            if not node or node.get("status") != "online" or "summarize" not in node.get("tasks", []):
                raise RuntimeError(f"Required summarization worker is not online: {node_id}: {node}")
        summarize_nodes = sorted(
            node_id for node_id, node in nodes.items()
            if node.get("status") == "online" and "summarize" in node.get("tasks", [])
        )
        if summarize_nodes != [ONEPLUS_ID, WINDOWS_ID]:
            raise RuntimeError(
                "F7 requires exactly OnePlus and Windows as online summarization candidates; "
                f"found {summarize_nodes}"
            )
        self.report["summarization_candidates"] = summarize_nodes

        health = requests.get(ONEPLUS_URL + "/health", timeout=5)
        health.raise_for_status()
        if health.json().get("node_id") != ONEPLUS_ID:
            raise RuntimeError("OnePlus health endpoint returned the wrong node identity")
        capabilities = requests.get(ONEPLUS_URL + "/capabilities", timeout=8)
        capabilities.raise_for_status()
        if "summarize" not in capabilities.json().get("tasks", []):
            raise RuntimeError("OnePlus does not advertise summarize capability")
        probe = self.read_slots()
        if slots_busy(probe):
            raise RuntimeError("OnePlus llama-server is already processing a request; refusing to inject F7")
        ssh_probe = self.ssh_run("echo M7_F7_SSH_OK", timeout=10)
        if ssh_probe != "M7_F7_SSH_OK":
            raise RuntimeError("OnePlus SSH preflight returned unexpected output")
        print("[F7] Preflight passed: no active workflow; OnePlus and Windows summarize workers online; OnePlus LLM idle")

    def create_workflow(self) -> None:
        workflow = {
            "workflow_version": "1.0",
            "workflow_name": "m7_f7_worker_busy_deferral",
            "description": "Single-stage summarization workflow used to verify HTTP 429 deferral without consuming an attempt.",
            "inputs": {},
            "tasks": [
                {
                    "id": "busy_summary",
                    "type": "summarize",
                    "depends_on": [],
                    "input": {
                        "text": (
                            "MeshBrain coordinates heterogeneous workers. A worker can temporarily be busy, "
                            "and the scheduler should defer that dispatch without treating the worker as failed. "
                            "The workflow must complete on an alternative worker while preserving attempt accounting."
                        )
                    },
                    "parameters": {"max_bullets": 3, "max_tokens": 96},
                }
            ],
            "output": {"summary": {"$ref": "tasks.busy_summary.output.summary"}},
        }
        write_json(self.workflow_path, workflow)

    def seed_scheduler(self) -> None:
        if self.scheduler_original is None:
            state: dict[str, Any] = {}
        else:
            try:
                state = json.loads(self.scheduler_original.decode("utf-8-sig"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                raise RuntimeError("Existing scheduler state is invalid; refusing to overwrite it") from error
            if not isinstance(state, dict):
                raise RuntimeError("Existing scheduler state is not a JSON object")
        state["summarize"] = WINDOWS_ID
        write_json(self.scheduler_path, state)

    def blocker_worker(self) -> None:
        text = blocker_text()
        if len(text) > 2200:
            self.blocker_result["error"] = f"Blocker text too long: {len(text)} characters"
            self.blocker_started.set()
            return
        payload = {
            "protocol_version": "1.0",
            "workflow_id": "m7-f7-blocker-" + uuid.uuid4().hex[:12],
            "task_id": "f7_blocker_" + uuid.uuid4().hex[:12],
            "task_type": "summarize",
            "input": {"text": text},
            "parameters": {"max_bullets": 10, "max_tokens": 256, "temperature": 0.2},
        }
        self.blocker_result["workflow_id"] = payload["workflow_id"]
        self.blocker_result["task_id"] = payload["task_id"]
        self.blocker_result["request_started_at"] = utc_text()
        self.blocker_started.set()
        try:
            response = requests.post(
                ONEPLUS_URL + "/execute",
                headers={"X-MeshBrain-Token": self.api_token},
                json=payload,
                timeout=(5, 100),
            )
            self.blocker_result["http_status"] = response.status_code
            try:
                self.blocker_result["response"] = response.json()
            except ValueError:
                self.blocker_result["response_text"] = response.text[:1000]
        except Exception as error:
            self.blocker_result["error"] = type(error).__name__ + ": " + str(error)
        finally:
            self.blocker_result["request_finished_at"] = utc_text()

    def wait_for_slot_busy(self, timeout: int = 30) -> dict[str, Any]:
        remote_code = r'''import json,time,urllib.request,sys

def busy(v):
 if isinstance(v,dict): return v.get("is_processing") is True or any(busy(x) for x in v.values())
 if isinstance(v,list): return any(busy(x) for x in v)
 return False
end=time.monotonic()+''' + str(timeout) + r'''
while time.monotonic()<end:
 try:
  with urllib.request.urlopen("http://127.0.0.1:8080/slots",timeout=2) as r: data=json.loads(r.read().decode())
  if busy(data):
   print(json.dumps({"busy":True,"observed_at":time.time(),"slots":data})); sys.exit(0)
 except Exception: pass
 time.sleep(0.05)
print(json.dumps({"busy":False})); sys.exit(2)
'''
        output = self.ssh_run("python -c " + __import__("shlex").quote(remote_code), timeout=timeout + 10)
        try:
            result = json.loads(output.splitlines()[-1])
        except Exception as error:
            raise RuntimeError("OnePlus busy-slot monitor returned unexpected output: " + output[-1000:]) from error
        if result.get("busy") is not True:
            raise TimeoutError("OnePlus llama-server never entered is_processing=true during blocker request")
        return result

    def launch_blocker_and_workflow(self) -> None:
        self.blocker_thread = threading.Thread(target=self.blocker_worker, name="f7-oneplus-slot-blocker", daemon=True)
        self.blocker_thread.start()
        if not self.blocker_started.wait(5):
            raise TimeoutError("Blocker request thread did not start")
        if self.blocker_result.get("error"):
            raise RuntimeError("Could not start blocker request: " + self.blocker_result["error"])
        slots = self.wait_for_slot_busy(timeout=30)
        self.report["blocker_slot_observed_at_epoch"] = slots["observed_at"]
        self.report["blocker_slot_snapshot"] = slots.get("slots")
        print("[F7] OnePlus direct summarization request is occupying its single worker slot")

        self.seed_scheduler()
        command = [
            sys.executable, "-u", "meshbrain_workflow_engine.py",
            "--workflow", str(self.workflow_path),
            "--image", str(self.root / "meshbrain_ocr_test.jpg"),
            "--scheduler", "round-robin", "--resilient",
        ]
        self.engine_log = self.log_path.open("w", encoding="utf-8")
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        self.engine = subprocess.Popen(
            command, cwd=self.root, stdout=self.engine_log, stderr=subprocess.STDOUT,
            text=True, env=env,
        )
        print("[F7] Launched single-stage summarization workflow while OnePlus slot is occupied")

    def wait_for_workflow_id(self, timeout: int = 30) -> str:
        known = set(self.report["workflow_ids_before"])
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            with self.db_connect() as connection:
                rows = connection.execute("SELECT workflow_id FROM workflows ORDER BY rowid DESC LIMIT 10").fetchall()
            new_ids = [row[0] for row in rows if row[0] not in known]
            if new_ids:
                self.workflow_id = new_ids[0]
                self.report["workflow_id"] = self.workflow_id
                print("[F7] Workflow identified from SQLite:", self.workflow_id)
                return self.workflow_id
            if self.engine and self.engine.poll() is not None:
                raise RuntimeError("Workflow engine exited before creating its SQLite workflow record; inspect " + str(self.log_path))
            time.sleep(0.1)
        raise TimeoutError("Workflow engine did not create a workflow row within 30 seconds")

    def wait_engine_and_blocker(self) -> None:
        if self.engine is None:
            raise RuntimeError("Workflow engine was not launched")
        try:
            exit_code = self.engine.wait(timeout=100)
        except subprocess.TimeoutExpired as error:
            raise TimeoutError("F7 workflow did not complete within 100 seconds") from error
        if self.engine_log:
            self.engine_log.flush()
            self.engine_log.close()
            self.engine_log = None
        if exit_code != 0:
            tail = self.log_path.read_text(encoding="utf-8", errors="replace")[-5000:]
            raise RuntimeError(f"F7 workflow engine exited with code {exit_code}. Log tail:\n{tail}")
        if self.blocker_thread:
            self.blocker_thread.join(timeout=110)
            if self.blocker_thread.is_alive():
                raise TimeoutError("OnePlus blocker request did not finish within 110 seconds")
        blocker = self.blocker_result
        response = blocker.get("response", {})
        if blocker.get("http_status") != 200 or response.get("status") != "completed" or response.get("node_id") != ONEPLUS_ID:
            raise RuntimeError("Direct OnePlus blocker task did not complete successfully: " + repr(blocker))
        self.report["blocker"] = {
            "workflow_id": blocker.get("workflow_id"),
            "task_id": blocker.get("task_id"),
            "http_status": blocker.get("http_status"),
            "status": response.get("status"),
            "node_id": response.get("node_id"),
            "request_started_at": blocker.get("request_started_at"),
            "request_finished_at": blocker.get("request_finished_at"),
            "execution_time_ms": response.get("metrics", {}).get("execution_time_ms"),
        }
        self.report["workflow_engine_exit_code"] = exit_code

    def validate_database(self) -> None:
        if not self.workflow_id:
            raise RuntimeError("No workflow ID available for F7 validation")
        with self.db_connect() as connection:
            workflow_row = connection.execute("SELECT * FROM workflows WHERE workflow_id=?", (self.workflow_id,)).fetchone()
            stage_row = connection.execute("SELECT * FROM stages WHERE workflow_id=?", (self.workflow_id,)).fetchone()
            if workflow_row is None or stage_row is None:
                raise RuntimeError("F7 workflow or stage row is missing")
            workflow = dict(workflow_row)
            stage = dict(stage_row)
            attempts = [dict(row) for row in connection.execute(
                "SELECT * FROM attempts WHERE logical_task_id=? ORDER BY rowid",
                (stage["logical_task_id"],),
            )]
        checks: dict[str, bool] = {
            "workflow_completed": workflow.get("status") == "completed",
            "stage_completed": stage.get("status") == "completed",
            "stage_output_committed": bool(stage.get("output_json")) and bool(stage.get("output_sha256")),
            "exactly_two_attempt_records": len(attempts) == 2,
        }
        deferred = next((row for row in attempts if row.get("status") == "deferred"), None)
        accepted = next((row for row in attempts if row.get("accepted") == 1), None)
        checks.update({
            "first_attempt_deferred_on_oneplus": bool(
                deferred and deferred.get("node_id") == ONEPLUS_ID
                and deferred.get("error_code") == "WORKER_BUSY"
                and deferred.get("accepted") == 0
                and deferred.get("attempt_id") == attempts[0].get("attempt_id")
            ),
            "busy_deferral_did_not_consume_attempt_number": bool(
                deferred and deferred.get("attempt_no") == 1
            ),
            "windows_replacement_completed_and_accepted": bool(
                accepted and accepted.get("node_id") == WINDOWS_ID
                and accepted.get("status") == "completed"
                and accepted.get("attempt_no") == 1
                and accepted.get("attempt_id") == stage.get("winning_attempt_id")
            ),
            "deferred_precedes_windows_replacement": bool(
                deferred and accepted and deferred.get("dispatched_at") < accepted.get("dispatched_at")
            ),
            "exactly_one_accepted_attempt": sum(int(row.get("accepted") or 0) for row in attempts) == 1,
            "no_consumed_retry_number": all(row.get("attempt_no") == 1 for row in attempts),
            "winning_summary_nonempty": False,
        })
        try:
            output = json.loads(stage["output_json"])
            summary = output.get("summary") if isinstance(output, dict) else None
            checks["winning_summary_nonempty"] = isinstance(summary, str) and bool(summary.strip())
        except Exception:
            summary = None
        nodes = self.nodes()
        checks["oneplus_still_online"] = bool(nodes.get(ONEPLUS_ID) and nodes[ONEPLUS_ID].get("status") == "online")
        checks["windows_still_online"] = bool(nodes.get(WINDOWS_ID) and nodes[WINDOWS_ID].get("status") == "online")

        for name, passed in checks.items():
            print(("PASS" if passed else "FAIL") + " | " + name)
        self.report.update({
            "workflow_status": workflow.get("status"),
            "workflow_error": workflow.get("error"),
            "stage": stage,
            "attempts": attempts,
            "checks": checks,
            "status": "PASS" if all(checks.values()) else "INCOMPLETE",
            "finished_at": utc_text(),
        })
        write_json(self.report_path, self.report)
        if not all(checks.values()):
            raise RuntimeError("F7 SQLite acceptance checks failed; evidence has been retained")
        print("\n[M7] F7-001 PASS — OnePlus HTTP 429 was deferred without consuming an attempt; Windows completed the workflow.")
        print("[F7] Evidence:", self.run_dir)

    def restore_scheduler(self) -> None:
        if self.scheduler_original is None:
            try:
                self.scheduler_path.unlink()
            except FileNotFoundError:
                pass
        else:
            self.scheduler_path.write_bytes(self.scheduler_original)
        self.report["scheduler_state_restored"] = True
        if self.report_path.exists():
            write_json(self.report_path, self.report)
        print("[F7] Original scheduler state restored")

    def restore(self) -> None:
        if self.engine is not None and self.engine.poll() is None:
            self.engine.terminate()
            try:
                self.engine.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.engine.kill()
                self.engine.wait(timeout=5)
        if self.engine_log:
            try:
                self.engine_log.flush()
                self.engine_log.close()
            except Exception:
                pass
            self.engine_log = None
        if self.blocker_thread and self.blocker_thread.is_alive():
            self.blocker_thread.join(timeout=110)
        self.restore_scheduler()

    def run(self) -> None:
        self.run_dir.mkdir(parents=True, exist_ok=False)
        self.preflight()
        self.backup_database()
        self.create_workflow()
        try:
            self.launch_blocker_and_workflow()
            self.wait_for_workflow_id()
            self.wait_engine_and_blocker()
            self.validate_database()
        finally:
            self.restore()
            if not self.report_path.exists():
                self.report["finished_at"] = utc_text()
                self.report["status"] = "INCOMPLETE"
                write_json(self.report_path, self.report)


def main() -> int:
    parser = argparse.ArgumentParser(description="M7 F7: verify a busy worker is deferred without consuming an attempt.")
    parser.add_argument("--project-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--coordinator-url", default=COORDINATOR_URL)
    args = parser.parse_args()
    runner = F7Runner(Path(args.project_root), args.coordinator_url)
    try:
        runner.run()
        return 0
    except KeyboardInterrupt:
        print("M7 F7 interrupted; preserving evidence and restoring scheduler state.", file=sys.stderr)
        runner.restore()
        return 130
    except Exception as error:
        print("M7 F7 stopped:", type(error).__name__, str(error), file=sys.stderr)
        print("Evidence retained; no PASS without the SQLite acceptance checks.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
