from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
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
ONEPLUS_ID = "android-ocr-01"
SAMSUNG_ID = "android-ocr-02"
WINDOWS_ID = "windows-llm-01"


# This hook pauses the engine's main workflow thread immediately after the OCR
# result has been durably committed and task state has been marked completed.
# It is inserted temporarily and the exact original source bytes are restored
# before the resume process is launched.
HOOK_ANCHOR = '''                            record.update({
                                "status": "completed",
                                "finished_at": _utc_now(),
                            })'''


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_text(value: datetime | None = None) -> str:
    value = value or utc_now()
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    temporary.replace(path)


def parse_db_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


class F8Runner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.root = Path(args.project_root).resolve()
        self.db = self.root / "data" / "state" / "meshbrain.db"
        self.config_path = self.root / "meshbrain_config.json"
        self.engine_path = self.root / "meshbrain_workflow_engine.py"
        self.resilience_path = self.root / "meshbrain_resilience.py"
        self.workflow_path = self.root / "workflows" / "image_to_summary.json"
        self.image_path = self.root / "meshbrain_ocr_test.jpg"
        self.scheduler_path = self.root / "runs" / "scheduler_state.json"
        self.evidence_root = self.root / "runs" / "m7_evidence"
        stamp = utc_now().strftime("%Y%m%dT%H%M%SZ")
        self.run_dir = self.evidence_root / f"F8-001_attempt_{stamp}_{uuid.uuid4().hex[:6]}"
        self.initial_log = self.run_dir / "F8-001_initial_engine.log"
        self.resume_log = self.run_dir / "F8-001_resume_engine.log"
        self.report_path = self.run_dir / "F8-001_report.json"
        self.pause_flag = self.run_dir / ".pause_after_ocr.flag"
        self.ready_marker = self.run_dir / "ocr_durably_completed.json"
        self.backup_db = self.run_dir / "meshbrain_pre_f8.sqlite"
        self.resilience_backup = self.run_dir / "meshbrain_resilience.py.pre_f8"
        self.config_original = self.config_path.read_bytes()
        self.scheduler_original = self.scheduler_path.read_bytes() if self.scheduler_path.exists() else None
        self.resilience_original: bytes | None = None
        self.resilience_patched = False
        self.engine: subprocess.Popen[str] | None = None
        self.resume_engine: subprocess.Popen[str] | None = None
        self.engine_log_handle = None
        self.resume_log_handle = None
        self.workflow_id: str | None = None
        self.report: dict[str, Any] = {
            "case": "F8",
            "run_id": "F8-001",
            "status": "starting",
            "started_at": utc_text(),
            "method": "terminate the engine after the OCR stage is durably committed, then resume the same workflow ID",
            "source_hook": "temporary pause hook inserted after OCR completion state is recorded; original source is restored before resume",
        }

    def db_connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(str(self.db), timeout=20)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=20000")
        return connection

    def db_backup(self) -> None:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        with self.db_connect() as source, sqlite3.connect(str(self.backup_db)) as destination:
            source.backup(destination)
        print("[F8] SQLite backup:", self.backup_db)

    def nodes(self) -> dict[str, dict[str, Any]]:
        response = requests.get(self.args.coordinator_url.rstrip("/") + "/nodes", timeout=8)
        response.raise_for_status()
        raw = response.json().get("nodes")
        if not isinstance(raw, list):
            raise RuntimeError("Coordinator returned an invalid worker registry")
        return {
            item["node_id"]: item
            for item in raw
            if isinstance(item, dict) and isinstance(item.get("node_id"), str)
        }

    def active_engine_processes(self) -> list[dict[str, Any]]:
        # Exclude this runner and PowerShell's own inspection process.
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
        if result.returncode != 0:
            raise RuntimeError("Could not inspect Windows workflow-engine processes: " + result.stderr.strip())
        output = result.stdout.strip()
        if not output:
            raise RuntimeError("Windows process inspection returned no result")
        data = json.loads(output)
        if isinstance(data, dict):
            return [data]
        if isinstance(data, list):
            return data
        raise RuntimeError("Unexpected workflow process inspection response")

    def preflight(self) -> tuple[list[str], list[str]]:
        required = [
            self.db, self.config_path, self.engine_path, self.resilience_path,
            self.workflow_path, self.image_path,
        ]
        missing = [str(path) for path in required if not path.is_file()]
        if missing:
            raise FileNotFoundError("Missing required MeshBrain files: " + ", ".join(missing))
        if self.active_engine_processes():
            raise RuntimeError("A MeshBrain workflow-engine process is already active; refusing F8")
        with self.db_connect() as connection:
            active = [row[0] for row in connection.execute("SELECT workflow_id FROM workflows WHERE status='running'")]
        if active:
            raise RuntimeError("Workflows are still marked running; refusing F8: " + repr(active))
        nodes = self.nodes()
        ocr_candidates = sorted(
            node_id for node_id, node in nodes.items()
            if node.get("status") == "online" and "ocr" in node.get("tasks", [])
        )
        summary_candidates = sorted(
            node_id for node_id, node in nodes.items()
            if node.get("status") == "online" and "summarize" in node.get("tasks", [])
        )
        if SAMSUNG_ID not in ocr_candidates:
            raise RuntimeError("Samsung must be online and advertise OCR; candidates=" + repr(ocr_candidates))
        if WINDOWS_ID not in summary_candidates:
            raise RuntimeError("Windows must be online and advertise summarize; candidates=" + repr(summary_candidates))
        if len(summary_candidates) < 2:
            raise RuntimeError("F8 requires at least two online summarization workers to choose the intended Windows resume placement")
        self.report["ocr_candidates"] = ocr_candidates
        self.report["summarize_candidates"] = summary_candidates
        self.report["coordinator_url"] = self.args.coordinator_url
        print("[F8] Preflight passed: no active engine/workflow; OCR candidates:", ocr_candidates)
        print("[F8] Summarization candidates:", summary_candidates)
        return ocr_candidates, summary_candidates

    def backup_and_patch(self) -> None:
        self.resilience_original = self.resilience_path.read_bytes()
        self.resilience_backup.write_bytes(self.resilience_original)
        text = self.resilience_original.decode("utf-8")
        if "M7_F8_TEMPORARY_PAUSE_HOOK" in text:
            raise RuntimeError("An F8 temporary hook is already present in meshbrain_resilience.py")
        if text.count(HOOK_ANCHOR) != 1:
            raise RuntimeError(
                "Expected exactly one OCR-completion insertion point in meshbrain_resilience.py; found "
                + str(text.count(HOOK_ANCHOR))
            )
        hook = HOOK_ANCHOR + f'''\n\n                            # M7_F8_TEMPORARY_PAUSE_HOOK\n                            if task_id == "extract_text":\n                                _m7_f8_pause_flag = Path({str(self.pause_flag)!r})\n                                _m7_f8_ready_marker = Path({str(self.ready_marker)!r})\n                                if _m7_f8_pause_flag.exists():\n                                    _m7_f8_ready_marker.write_text(\n                                        json.dumps({{"workflow_id": workflow_id, "stage_id": task_id, "durable_at": _utc_now()}}),\n                                        encoding="utf-8",\n                                    )\n                                    while _m7_f8_pause_flag.exists():\n                                        time.sleep(0.05)'''
        patched = text.replace(HOOK_ANCHOR, hook, 1)
        self.pause_flag.write_text("pause after durable OCR commit", encoding="utf-8")
        temporary_source = self.resilience_path.with_suffix(".py.f8tmp")
        temporary_source.write_text(patched, encoding="utf-8", newline="\n")
        os.replace(temporary_source, self.resilience_path)
        self.resilience_patched = True
        if "M7_F8_TEMPORARY_PAUSE_HOOK" not in self.resilience_path.read_text(encoding="utf-8"):
            raise RuntimeError("Temporary F8 hook verification failed")
        print("[F8] Temporary restart-test hook installed; original source backup saved")

    def restore_resilience_source(self) -> None:
        if self.resilience_patched and self.resilience_original is not None:
            temporary_source = self.resilience_path.with_suffix(".py.f8restore")
            temporary_source.write_bytes(self.resilience_original)
            os.replace(temporary_source, self.resilience_path)
            restored = sha256_bytes(self.resilience_path.read_bytes())
            original = sha256_bytes(self.resilience_original)
            if restored != original:
                raise RuntimeError("meshbrain_resilience.py did not restore byte-for-byte")
            self.resilience_patched = False
            print("[F8] Original meshbrain_resilience.py restored byte-for-byte")
            self.report["resilience_source_restored"] = True
            self.report["resilience_source_sha256"] = restored

    @staticmethod
    def previous_worker_for(target: str, ordered_candidates: list[str]) -> str:
        index = ordered_candidates.index(target)
        return ordered_candidates[(index - 1) % len(ordered_candidates)]

    def write_scheduler_seed(self, ocr_candidates: list[str], summary_candidates: list[str]) -> None:
        if self.scheduler_original is None:
            state: dict[str, Any] = {}
        else:
            state = json.loads(self.scheduler_original.decode("utf-8-sig"))
            if not isinstance(state, dict):
                raise RuntimeError("Original scheduler state is not a JSON object")
        state["ocr"] = self.previous_worker_for(SAMSUNG_ID, ocr_candidates)
        state["summarize"] = self.previous_worker_for(WINDOWS_ID, summary_candidates)
        write_json(self.scheduler_path, state)
        self.report["scheduler_seed"] = state

    def start_engine(self, resume: bool = False) -> subprocess.Popen[str]:
        command = [
            sys.executable, "-u", str(self.engine_path),
            "--workflow", str(self.workflow_path),
            "--image", str(self.image_path),
            "--scheduler", "round-robin", "--resilient",
        ]
        if resume:
            command.extend(["--resume", str(self.workflow_id)])
        log_path = self.resume_log if resume else self.initial_log
        log_handle = log_path.open("w", encoding="utf-8", buffering=1)
        if resume:
            self.resume_log_handle = log_handle
        else:
            self.engine_log_handle = log_handle
        process = subprocess.Popen(
            command, cwd=self.root, stdout=log_handle, stderr=subprocess.STDOUT,
            text=True, bufsize=1,
        )
        if resume:
            self.resume_engine = process
        else:
            self.engine = process
        print("[F8] Launched workflow resume" if resume else "[F8] Launched initial resilient workflow")
        return process

    def read_snapshot(self, workflow_id: str) -> dict[str, Any] | None:
        with self.db_connect() as connection:
            workflow_row = connection.execute("SELECT * FROM workflows WHERE workflow_id=?", (workflow_id,)).fetchone()
            if not workflow_row:
                return None
            stages = {
                row["stage_id"]: dict(row)
                for row in connection.execute("SELECT * FROM stages WHERE workflow_id=?", (workflow_id,)).fetchall()
            }
            attempts: dict[str, list[dict[str, Any]]] = {}
            for name, stage in stages.items():
                attempts[name] = [
                    dict(row) for row in connection.execute(
                        "SELECT * FROM attempts WHERE logical_task_id=? ORDER BY attempt_no",
                        (stage["logical_task_id"],),
                    ).fetchall()
                ]
            return {"workflow": dict(workflow_row), "stages": stages, "attempts": attempts}

    def find_new_workflow_id(self, known_ids: set[str]) -> str | None:
        with self.db_connect() as connection:
            rows = connection.execute("SELECT workflow_id FROM workflows ORDER BY rowid DESC LIMIT 8").fetchall()
        found = [row[0] for row in rows if row[0] not in known_ids]
        return found[0] if found else None

    def wait_for_initial_workflow(self, known_ids: set[str], timeout: int = 30) -> str:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            workflow_id = self.find_new_workflow_id(known_ids)
            if workflow_id:
                self.workflow_id = workflow_id
                self.report["workflow_id"] = workflow_id
                print("[F8] Workflow identified from SQLite:", workflow_id)
                return workflow_id
            if self.engine and self.engine.poll() is not None:
                raise RuntimeError("Initial engine exited before creating a workflow; see " + str(self.initial_log))
            time.sleep(0.1)
        raise TimeoutError("Initial engine did not create a workflow row")

    def wait_for_ocr_pause(self, timeout: int = 120) -> dict[str, Any]:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if self.ready_marker.exists():
                snap = self.read_snapshot(self.workflow_id)
                if not snap:
                    raise RuntimeError("Workflow disappeared after the F8 pause marker was written")
                ocr = snap["stages"].get("extract_text", {})
                summary = snap["stages"].get("summarize_text", {})
                ocr_attempts = snap["attempts"].get("extract_text", [])
                summary_attempts = snap["attempts"].get("summarize_text", [])
                if not (
                    snap["workflow"]["status"] == "running"
                    and ocr.get("status") == "completed"
                    and bool(ocr.get("output_json"))
                    and bool(ocr.get("output_sha256"))
                    and len(ocr_attempts) == 1
                    and ocr_attempts[0]["node_id"] == SAMSUNG_ID
                    and ocr_attempts[0]["status"] == "completed"
                    and ocr_attempts[0]["accepted"] == 1
                    and summary.get("status") == "pending"
                    and len(summary_attempts) == 0
                ):
                    raise RuntimeError("The durable OCR/pending summary checkpoint did not match expected F8 state")
                self.report["checkpoint_before_restart"] = {
                    "workflow_status": snap["workflow"]["status"],
                    "ocr_status": ocr["status"],
                    "ocr_attempt_id": ocr_attempts[0]["attempt_id"],
                    "ocr_worker": ocr_attempts[0]["node_id"],
                    "ocr_output_sha256": ocr["output_sha256"],
                    "summary_status": summary["status"],
                    "summary_attempt_count": len(summary_attempts),
                }
                print("[F8] OCR result durably committed on Samsung; summary remains pending; engine is paused at checkpoint")
                return snap
            if self.engine and self.engine.poll() is not None:
                tail = self.initial_log.read_text(encoding="utf-8", errors="replace")[-3000:]
                raise RuntimeError("Initial workflow exited before the F8 checkpoint. Log tail:\n" + tail)
            time.sleep(0.05)
        raise TimeoutError("Timed out waiting for the durable OCR checkpoint")

    def kill_initial_engine(self) -> None:
        if not self.engine:
            raise RuntimeError("Initial engine process handle is missing")
        self.engine.terminate()
        try:
            code = self.engine.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.engine.kill()
            code = self.engine.wait(timeout=5)
        if code == 0:
            raise RuntimeError("Initial engine unexpectedly exited cleanly; F8 requires interruption before summary")
        self.report["initial_engine_exit_code"] = code
        self.report["engine_terminated_after_checkpoint"] = True
        print(f"[F8] Initial workflow engine terminated at checkpoint (exit code {code})")

    def verify_interrupted_state(self) -> dict[str, Any]:
        snap = self.read_snapshot(self.workflow_id)
        if not snap:
            raise RuntimeError("Workflow missing after engine interruption")
        ocr = snap["stages"].get("extract_text", {})
        summary = snap["stages"].get("summarize_text", {})
        if snap["workflow"]["status"] != "running":
            raise RuntimeError("Workflow should remain running after abrupt engine termination")
        if ocr.get("status") != "completed" or not ocr.get("output_sha256"):
            raise RuntimeError("Completed OCR checkpoint was not preserved after engine termination")
        if summary.get("status") != "pending":
            raise RuntimeError("Summary stage should remain pending at the interruption checkpoint")
        if snap["attempts"].get("summarize_text"):
            raise RuntimeError("A summarization attempt unexpectedly started before the engine was interrupted")
        self.report["state_after_engine_termination"] = {
            "workflow_status": snap["workflow"]["status"],
            "ocr_status": ocr["status"],
            "ocr_output_sha256": ocr["output_sha256"],
            "summary_status": summary["status"],
            "summary_attempt_count": 0,
        }
        print("[F8] Database confirms interrupted workflow; completed OCR is intact and summary has not started")
        return snap

    def restore_scheduler(self) -> None:
        if self.scheduler_original is None:
            try:
                self.scheduler_path.unlink()
            except FileNotFoundError:
                pass
        else:
            self.scheduler_path.write_bytes(self.scheduler_original)
        print("[F8] Original scheduler state restored")

    def wait_resume_complete(self, timeout: int = 180) -> dict[str, Any]:
        if not self.resume_engine:
            raise RuntimeError("Resume engine process handle is missing")
        try:
            code = self.resume_engine.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.resume_engine.terminate()
            try:
                self.resume_engine.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.resume_engine.kill()
                self.resume_engine.wait(timeout=5)
            raise TimeoutError("Resumed workflow did not finish within the bounded timeout")
        if code != 0:
            tail = self.resume_log.read_text(encoding="utf-8", errors="replace")[-5000:]
            raise RuntimeError(f"Resumed workflow exited with code {code}. Log tail:\n{tail}")
        snap = self.read_snapshot(self.workflow_id)
        if not snap:
            raise RuntimeError("Workflow missing after resume")
        return snap

    def validate(self, final: dict[str, Any], before: dict[str, Any]) -> None:
        workflow = final["workflow"]
        ocr = final["stages"].get("extract_text", {})
        summary = final["stages"].get("summarize_text", {})
        ocr_attempts = final["attempts"].get("extract_text", [])
        summary_attempts = final["attempts"].get("summarize_text", [])
        before_ocr = before["stages"]["extract_text"]
        before_ocr_attempts = before["attempts"]["extract_text"]
        before_summary = before["stages"]["summarize_text"]

        resume_log = self.resume_log.read_text(encoding="utf-8", errors="replace")
        checks = {
            "same workflow ID resumed": f"Resuming workflow {self.workflow_id}" in resume_log,
            "workflow completed": workflow.get("status") == "completed",
            "OCR stage remains completed": ocr.get("status") == "completed",
            "OCR output hash unchanged": ocr.get("output_sha256") == before_ocr.get("output_sha256"),
            "OCR winning attempt unchanged": ocr.get("winning_attempt_id") == before_ocr.get("winning_attempt_id"),
            "exactly one OCR attempt": len(ocr_attempts) == 1,
            "OCR was not redispatched on resume": "Discovering workers for: ocr" not in resume_log,
            "original OCR attempt still accepted": (
                len(ocr_attempts) == 1
                and ocr_attempts[0]["node_id"] == SAMSUNG_ID
                and ocr_attempts[0]["status"] == "completed"
                and ocr_attempts[0]["accepted"] == 1
                and ocr_attempts[0]["attempt_id"] == before_ocr_attempts[0]["attempt_id"]
            ),
            "summary was pending before resume": before_summary.get("status") == "pending",
            "summary completed after resume": summary.get("status") == "completed",
            "exactly one summary attempt": len(summary_attempts) == 1,
            "summary executed on Windows": len(summary_attempts) == 1 and summary_attempts[0]["node_id"] == WINDOWS_ID,
            "Windows summary accepted": len(summary_attempts) == 1 and summary_attempts[0]["status"] == "completed" and summary_attempts[0]["accepted"] == 1,
            "summary output non-empty and committed": False,
        }
        try:
            summary_output = json.loads(summary.get("output_json") or "{}")
            summary_text = summary_output.get("summary")
            checks["summary output non-empty and committed"] = (
                isinstance(summary_text, str) and bool(summary_text.strip())
                and bool(summary.get("output_sha256"))
                and summary.get("winning_attempt_id") == summary_attempts[0]["attempt_id"]
            ) if len(summary_attempts) == 1 else False
        except (json.JSONDecodeError, TypeError, AttributeError):
            checks["summary output non-empty and committed"] = False

        for label, passed in checks.items():
            print(("PASS" if passed else "FAIL") + " | " + label)
        self.report["checks"] = checks
        if not all(checks.values()):
            raise RuntimeError("One or more F8 recovery acceptance checks failed")
        self.report.update({
            "status": "PASS",
            "workflow_status": workflow.get("status"),
            "ocr_worker": ocr_attempts[0]["node_id"],
            "ocr_attempt_id": ocr_attempts[0]["attempt_id"],
            "ocr_output_sha256_before_restart": before_ocr.get("output_sha256"),
            "ocr_output_sha256_after_resume": ocr.get("output_sha256"),
            "summary_worker": summary_attempts[0]["node_id"],
            "summary_attempt_id": summary_attempts[0]["attempt_id"],
            "summary_output_sha256": summary.get("output_sha256"),
            "finished_at": utc_text(),
        })
        write_json(self.report_path, self.report)
        print("\n[M7] F8-001 PASS — engine restarted; completed OCR was skipped; same workflow resumed and completed summarization.")
        print("[F8] Evidence:", self.run_dir)

    def cleanup(self) -> None:
        for process in (self.engine, self.resume_engine):
            if process and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
        for handle in (self.engine_log_handle, self.resume_log_handle):
            if handle:
                try:
                    handle.flush()
                    handle.close()
                except Exception:
                    pass
        self.restore_resilience_source()
        try:
            self.pause_flag.unlink()
        except FileNotFoundError:
            pass
        self.restore_scheduler()
        self.report["scheduler_state_restored"] = True
        self.report["environment_restored"] = (
            not self.resilience_patched
            and not self.pause_flag.exists()
            and self.report.get("scheduler_state_restored") is True
        )
        if self.report.get("status") == "PASS":
            self.report["finished_at"] = utc_text()
            write_json(self.report_path, self.report)
        else:
            self.report["status"] = "failed_or_incomplete"
            self.report["finished_at"] = utc_text()
            write_json(self.run_dir / "F8-001_failure_report.json", self.report)

    def run(self) -> None:
        try:
            self.run_dir.mkdir(parents=True, exist_ok=False)
            ocr_candidates, summary_candidates = self.preflight()
            known_ids: set[str]
            with self.db_connect() as connection:
                known_ids = {row[0] for row in connection.execute("SELECT workflow_id FROM workflows")}
            self.db_backup()
            self.write_scheduler_seed(ocr_candidates, summary_candidates)
            self.backup_and_patch()
            self.start_engine(resume=False)
            self.wait_for_initial_workflow(known_ids)
            before = self.wait_for_ocr_pause(timeout=self.args.checkpoint_timeout)
            self.kill_initial_engine()
            interrupted = self.verify_interrupted_state()
            self.report["initial_ocr_checkpoint"] = {
                "output_sha256": interrupted["stages"]["extract_text"]["output_sha256"],
                "winning_attempt_id": interrupted["stages"]["extract_text"]["winning_attempt_id"],
            }
            self.restore_resilience_source()
            try:
                self.pause_flag.unlink()
            except FileNotFoundError:
                pass
            # Resume stage should go to Windows. Seed round-robin state immediately before resume.
            state = json.loads(self.scheduler_path.read_text(encoding="utf-8"))
            state["summarize"] = self.previous_worker_for(WINDOWS_ID, summary_candidates)
            write_json(self.scheduler_path, state)
            self.start_engine(resume=True)
            final = self.wait_resume_complete(timeout=self.args.resume_timeout)
            self.validate(final, before)
        finally:
            self.cleanup()


def main() -> int:
    parser = argparse.ArgumentParser(description="M7 F8: interrupt a resilient workflow after a durable stage checkpoint and resume it by workflow ID.")
    parser.add_argument("--project-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--coordinator-url", default=COORDINATOR_URL)
    parser.add_argument("--checkpoint-timeout", type=int, default=150)
    parser.add_argument("--resume-timeout", type=int, default=180)
    args = parser.parse_args()
    if args.checkpoint_timeout < 30 or args.resume_timeout < 30:
        parser.error("timeouts must be at least 30 seconds")
    runner = F8Runner(args)
    try:
        runner.run()
        return 0
    except KeyboardInterrupt:
        print("[F8] Interrupted by user; restoring temporary hook, scheduler and stopping child engines", file=sys.stderr)
        try:
            runner.cleanup()
        except Exception as error:
            print("[F8] Cleanup warning:", error, file=sys.stderr)
        return 130
    except Exception as error:
        print("M7 F8 stopped:", type(error).__name__, str(error), file=sys.stderr)
        print("No PASS will be recorded unless the original OCR checkpoint survives and the resumed workflow completes.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
