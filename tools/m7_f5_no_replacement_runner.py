from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psutil
import requests

REMOTE_DIR = "/data/data/com.termux/files/home/meshbrain_worker/m7_evidence"
REMOTE_HELPER = REMOTE_DIR + "/m7_f5_worker_control.py"
ONEPLUS_URL = "http://10.105.162.98:5001"
COORDINATOR_DEFAULT = "http://127.0.0.1:8000"

REMOTE_HELPER_SOURCE = r'''import json,os,signal,subprocess,sys,time,urllib.request
from pathlib import Path
HOME=Path.home(); WD=(HOME/"meshbrain_worker").resolve(); LAUNCHER=HOME/".mb_SSHD_OnePlus_app.py.sh"
EVIDENCE=WD/"m7_evidence"; HEALTH="http://127.0.0.1:5001/health"; SLOTS="http://127.0.0.1:8080/slots"; NODE="android-ocr-01"

def proc_info(pid):
 b=Path("/proc")/str(pid)
 try:
  args=[x.decode("utf-8","replace") for x in (b/"cmdline").read_bytes().split(b"\0") if x]
  cwd=os.path.realpath(b/"cwd"); exe=os.path.realpath(b/"exe")
  return {"pid":int(pid),"cwd":cwd,"exe":exe,"args":args}
 except OSError: return None

def workers():
 out=[]
 for n in os.listdir("/proc"):
  if n.isdigit():
   p=proc_info(n)
   if p and p["cwd"]==str(WD) and "python" in os.path.basename(p["exe"]).lower() and any(os.path.basename(x)=="app.py" for x in p["args"]): out.append(p)
 return out

def health():
 try:
  with urllib.request.urlopen(HEALTH,timeout=2) as r: return json.loads(r.read().decode()).get("node_id")==NODE
 except Exception: return False

def read_slots():
 with urllib.request.urlopen(SLOTS,timeout=2) as r: return json.loads(r.read().decode())

def busy(value):
 if isinstance(value,dict):
  if value.get("is_processing") is True: return True
  return any(busy(v) for v in value.values())
 if isinstance(value,list): return any(busy(v) for v in value)
 return False

def write_status(path, data):
 path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
 tmp=path.with_suffix(path.suffix+".tmp"); tmp.write_text(json.dumps(data,indent=2),encoding="utf-8"); tmp.replace(path)

def watch(tag, timeout):
 status_path=EVIDENCE/("F5_"+tag+"_fault.json")
 cancel_path=EVIDENCE/("F5_"+tag+"_cancel")
 start=time.monotonic(); initial=read_slots()
 while time.monotonic()-start < timeout:
  if cancel_path.exists():
   print(json.dumps({"status":"cancelled","run_tag":tag}),flush=True); return 0
  ws=workers()
  if len(ws)!=1: raise RuntimeError("Expected exactly one OnePlus app.py before injection; found %d"%len(ws))
  slots=read_slots()
  if busy(slots):
   target=ws[0]; injected=time.time(); pid=target["pid"]
   os.kill(pid,signal.SIGTERM)
   end=time.monotonic()+6
   while time.monotonic()<end and any(x["pid"]==pid for x in workers()): time.sleep(.05)
   forced=False
   if any(x["pid"]==pid for x in workers()):
    current=next((x for x in workers() if x["pid"]==pid),None)
    if not current or current["cwd"]!=str(WD) or not any(os.path.basename(x)=="app.py" for x in current["args"]):
     raise RuntimeError("Target PID identity changed; refusing forced termination")
    os.kill(pid,signal.SIGKILL); forced=True
   event={"status":"injected","run_tag":tag,"injected_at_epoch":injected,"injected_at_utc":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime(injected)),"worker_pid":pid,"worker_cwd":target["cwd"],"worker_executable":target["exe"],"slots_snapshot":slots,"initial_slots_snapshot":initial,"forced_kill":forced,"llama_server_killed":False}
   write_status(status_path,event); print(json.dumps(event),flush=True); return 0
  time.sleep(.08)
 raise TimeoutError("OnePlus llama-server never entered is_processing=true before the F5 watcher timeout")

def restore():
 ws=workers()
 if len(ws)>1: raise RuntimeError("Multiple OnePlus app.py processes found; refusing recovery")
 if ws and health():
  print(json.dumps({"status":"already_ready","pid":ws[0]["pid"]}),flush=True); return 0
 if ws:
  pid=ws[0]["pid"]; os.kill(pid,signal.SIGTERM); end=time.monotonic()+8
  while time.monotonic()<end and any(x["pid"]==pid for x in workers()): time.sleep(.1)
  if any(x["pid"]==pid for x in workers()): raise TimeoutError("Unhealthy OnePlus app.py did not exit cleanly")
 if not LAUNCHER.is_file(): raise RuntimeError("Existing OnePlus launcher is missing")
 log=EVIDENCE/"F5_oneplus_restore.log"; log.parent.mkdir(parents=True,exist_ok=True)
 with open(log,"a") as f:
  subprocess.Popen(["bash",str(LAUNCHER)],cwd=str(WD),stdin=subprocess.DEVNULL,stdout=f,stderr=subprocess.STDOUT,start_new_session=True,close_fds=True)
 end=time.monotonic()+120
 while time.monotonic()<end:
  ws=workers()
  if len(ws)>1: raise RuntimeError("Multiple OnePlus app.py processes appeared during recovery")
  if len(ws)==1 and health():
   print(json.dumps({"status":"ready","pid":ws[0]["pid"]}),flush=True); return 0
  time.sleep(.3)
 raise TimeoutError("OnePlus worker did not become healthy within 120 seconds")

def main():
 if len(sys.argv)<2: raise RuntimeError("Usage: helper watch <tag> [timeout] | cancel <tag> | restore")
 if sys.argv[1]=="watch": return watch(sys.argv[2],int(sys.argv[3]) if len(sys.argv)>3 else 120)
 if sys.argv[1]=="cancel":
  p=EVIDENCE/("F5_"+sys.argv[2]+"_cancel"); p.parent.mkdir(parents=True,exist_ok=True); p.write_text("cancelled",encoding="utf-8"); print("cancel requested"); return 0
 if sys.argv[1]=="restore": return restore()
 raise RuntimeError("Unknown helper action")

if __name__=="__main__":
 try: sys.exit(main())
 except Exception as e:
  print(type(e).__name__+": "+str(e),file=sys.stderr,flush=True); sys.exit(1)
'''


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(value: datetime | None = None) -> str:
    value = value or utc_now()
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    temp.replace(path)


def parse_dt(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


class F5Runner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.root = Path(args.project_root).resolve()
        self.evidence_root = self.root / "runs" / "m7_evidence"
        self.tag = utc_now().strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
        self.run_dir = self.evidence_root / f"F5-001_attempt_{self.tag}"
        self.run_dir.mkdir(parents=True, exist_ok=False)
        self.db = self.root / "data" / "state" / "meshbrain.db"
        self.config_path = self.root / "meshbrain_config.json"
        self.scheduler_path = self.root / "runs" / "scheduler_state.json"
        self.workflow_path = self.root / "workflows" / "image_to_summary.json"
        self.image_path = self.root / "meshbrain_ocr_test.jpg"
        self.coordinator_url = args.coordinator_url.rstrip("/")
        self.oneplus_url = args.oneplus_url.rstrip("/")
        self.config_original = self.config_path.read_bytes()
        self.config = json.loads(self.config_original.decode("utf-8-sig"))
        self.api_token = self.config["cluster"]["api_token"]
        self.scheduler_original = self.scheduler_path.read_bytes() if self.scheduler_path.exists() else None
        self.scheduler_touched = False
        self.ssh = ["ssh", "-p", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "u0_a387@10.105.162.98"]
        self.scp = ["scp", "-P", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8"]
        self.remote_helper_local = self.run_dir / "m7_f5_worker_control.py"
        self.remote_log = self.run_dir / "F5-001_oneplus_fault_agent.log"
        self.console_log = self.run_dir / "F5-001_console.log"
        self.report_path = self.run_dir / "F5-001_report.json"
        self.db_backup = self.run_dir / "meshbrain_pre_f5.sqlite"
        self.remote_agent: subprocess.Popen | None = None
        self.remote_agent_log = None
        self.engine: subprocess.Popen | None = None
        self.engine_log = None
        self.workflow_id: str | None = None
        self.windows_process: psutil.Process | None = None
        self.windows_cmdline: list[str] | None = None
        self.windows_exe: str | None = None
        self.windows_cwd: str | None = None
        self.windows_env: dict[str, str] | None = None
        self.windows_stopped = False
        self.windows_restarted = False
        self.oneplus_killed = False
        self.oneplus_fault_agent_armed = False
        self.oneplus_restored = False
        self.original_nodes: dict[str, dict] = {}
        self.report: dict[str, Any] = {
            "case": "F5",
            "run_id": "F5-001",
            "execution_attempt": self.tag,
            "status": "starting",
            "started_at": iso(),
            "scenario": "Samsung completes OCR; Windows summarization worker is temporarily unavailable; OnePlus is the only summarize-capable node and is terminated while llama.cpp is processing; workflow must end partial while preserving OCR output.",
            "project_source_modified": False,
            "llama_server_terminated": False,
        }

    def http_nodes(self) -> list[dict]:
        response = requests.get(self.coordinator_url + "/nodes", timeout=5)
        response.raise_for_status()
        nodes = response.json().get("nodes")
        if not isinstance(nodes, list):
            raise RuntimeError("Coordinator returned an invalid node registry")
        return nodes

    def node(self, node_id: str) -> dict | None:
        return next((n for n in self.http_nodes() if n.get("node_id") == node_id), None)

    def db_running_workflows(self) -> list[str]:
        with sqlite3.connect(str(self.db), timeout=10) as con:
            return [row[0] for row in con.execute("SELECT workflow_id FROM workflows WHERE status='running'").fetchall()]

    def active_engines(self) -> list[dict]:
        found = []
        for proc in psutil.process_iter(["pid", "name", "cmdline"]):
            try:
                cmd = " ".join(proc.info.get("cmdline") or [])
                if "meshbrain_workflow_engine.py" in cmd:
                    found.append({"pid": proc.info["pid"], "name": proc.info.get("name"), "cmdline": cmd})
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        return found

    def find_windows_worker(self) -> psutil.Process:
        listeners = set()
        try:
            for conn in psutil.net_connections(kind="tcp"):
                if conn.status == psutil.CONN_LISTEN and conn.laddr and conn.laddr.port == 5002 and conn.pid:
                    listeners.add(conn.pid)
        except psutil.AccessDenied as error:
            raise RuntimeError("Cannot inspect port 5002 ownership; run PowerShell as the same Windows user that owns the worker") from error
        if len(listeners) != 1:
            raise RuntimeError(f"Expected exactly one process listening on TCP 5002; found PIDs {sorted(listeners)}")
        pid = next(iter(listeners))
        proc = psutil.Process(pid)
        cmdline = proc.cmdline()
        cwd = str(Path(proc.cwd()).resolve())
        script_args = []
        for item in cmdline[1:]:
            if item.lower().endswith("windows_worker.py"):
                path = Path(item)
                script_args.append((path if path.is_absolute() else Path(cwd) / path).resolve())
        expected = (self.root / "windows_worker.py").resolve()
        if cwd.casefold() != str(self.root).casefold() or expected not in script_args:
            raise RuntimeError(
                "Port 5002 is not owned by the expected project worker; refusing to stop it. "
                f"PID={pid}, cwd={cwd}, cmdline={cmdline}"
            )
        if len(script_args) != 1:
            raise RuntimeError(f"Expected one windows_worker.py command argument; got {script_args}")
        self.windows_process = proc
        self.windows_cmdline = [proc.exe(), *cmdline[1:]]
        self.windows_exe = proc.exe()
        self.windows_cwd = cwd
        try:
            self.windows_env = proc.environ()
        except (psutil.AccessDenied, psutil.NoSuchProcess):
            self.windows_env = os.environ.copy()
        return proc

    def backup_db(self) -> None:
        with sqlite3.connect(str(self.db), timeout=10) as source, sqlite3.connect(str(self.db_backup)) as dest:
            source.backup(dest)

    def check_preconditions(self) -> None:
        required = [self.root / "meshbrain_workflow_engine.py", self.root / "windows_worker.py", self.config_path, self.workflow_path, self.image_path, self.db]
        missing = [str(p) for p in required if not p.is_file()]
        if missing:
            raise FileNotFoundError("Missing project files: " + ", ".join(missing))
        engines = self.active_engines()
        if engines:
            raise RuntimeError("A workflow engine is already active; refusing F5: " + repr(engines))
        running = self.db_running_workflows()
        if running:
            raise RuntimeError("Workflows are still marked running in SQLite; refusing to modify cluster availability: " + repr(running))
        nodes = {n.get("node_id"): n for n in self.http_nodes()}
        self.original_nodes = nodes
        needed = {
            "android-ocr-01": {"ocr", "summarize"},
            "android-ocr-02": {"ocr"},
            "windows-llm-01": {"ocr", "summarize"},
        }
        for node_id, tasks in needed.items():
            node = nodes.get(node_id)
            if not node or node.get("status") != "online" or not tasks.issubset(set(node.get("tasks", []))):
                raise RuntimeError(f"Required worker {node_id} is not online with capabilities {sorted(tasks)}: {node}")
        # Verify OnePlus llama-server is idle before the fault agent is armed.
        slots = self.ssh_run("python -c \"import json,urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/slots',timeout=3).read().decode())\"", timeout=8)
        try:
            slots_data = json.loads(slots)
        except json.JSONDecodeError as error:
            raise RuntimeError("OnePlus llama-server /slots returned invalid JSON") from error
        if self.slots_busy(slots_data):
            raise RuntimeError("OnePlus llama-server is already processing another request; refusing F5")
        oneplus_health = requests.get(self.oneplus_url + "/health", timeout=5)
        oneplus_health.raise_for_status()
        if oneplus_health.json().get("node_id") != "android-ocr-01":
            raise RuntimeError("OnePlus health endpoint returned the wrong node identity")
        oneplus_capabilities = requests.get(self.oneplus_url + "/capabilities", timeout=5)
        oneplus_capabilities.raise_for_status()
        if "summarize" not in oneplus_capabilities.json().get("tasks", []):
            raise RuntimeError("OnePlus does not currently advertise summarize capability")
        self.find_windows_worker()
        print("[F5] Preflight passed: all workers online, no active workflows, Windows worker process identified, OnePlus LLM idle")

    @staticmethod
    def slots_busy(value: Any) -> bool:
        if isinstance(value, dict):
            return value.get("is_processing") is True or any(F5Runner.slots_busy(v) for v in value.values())
        if isinstance(value, list):
            return any(F5Runner.slots_busy(v) for v in value)
        return False

    def ssh_run(self, command: str, timeout: int = 20) -> str:
        result = subprocess.run(self.ssh + [command], text=True, capture_output=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError("OnePlus SSH failed: " + (result.stderr.strip() or result.stdout.strip()))
        return result.stdout.strip()

    def install_remote_helper(self) -> None:
        self.remote_helper_local.write_text(REMOTE_HELPER_SOURCE, encoding="utf-8")
        self.ssh_run("mkdir -p " + REMOTE_DIR)
        result = subprocess.run(self.scp + [str(self.remote_helper_local), f"u0_a387@10.105.162.98:{REMOTE_HELPER}"], text=True, capture_output=True, timeout=30)
        if result.returncode:
            raise RuntimeError("Could not upload OnePlus F5 helper: " + result.stderr.strip())
        compile_check = self.ssh_run("python -m py_compile " + REMOTE_HELPER, timeout=15)
        self.report["remote_helper_compiled"] = True

    def stop_windows_worker(self) -> None:
        proc = self.windows_process
        if proc is None or not proc.is_running():
            raise RuntimeError("Captured Windows worker process is no longer running")
        pid = proc.pid
        print(f"[F5] Temporarily stopping only windows_worker.py (PID {pid}); coordinator and Ollama remain running")
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except psutil.TimeoutExpired:
            current = psutil.Process(pid)
            cmd = " ".join(current.cmdline())
            if "windows_worker.py" not in cmd.lower() or str(self.root).casefold() not in str(Path(current.cwd()).resolve()).casefold():
                raise RuntimeError("Windows worker PID identity changed; refusing forced termination")
            current.kill()
            current.wait(timeout=5)
        self.windows_stopped = True
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            node = self.node("windows-llm-01")
            if node and node.get("status") == "offline":
                break
            time.sleep(0.5)
        else:
            raise TimeoutError("Coordinator did not mark Windows worker offline after its process stopped")
        active_summarizers = [n.get("node_id") for n in self.http_nodes() if n.get("status") == "online" and "summarize" in n.get("tasks", [])]
        if active_summarizers != ["android-ocr-01"]:
            raise RuntimeError("F5 topology is not isolated to OnePlus summarization: " + repr(active_summarizers))
        print("[F5] Windows worker is offline; only android-ocr-01 remains online with summarize capability")

    def seed_scheduler(self) -> None:
        seed = {"ocr": "android-ocr-01", "summarize": "windows-llm-01"}
        temp = self.scheduler_path.with_suffix(".f5tmp")
        temp.write_text(json.dumps(seed, indent=2), encoding="utf-8")
        temp.replace(self.scheduler_path)
        self.scheduler_touched = True

    def start_fault_agent(self) -> None:
        self.remote_agent_log = self.remote_log.open("w", encoding="utf-8")
        command = self.ssh + ["python " + REMOTE_HELPER + " watch " + self.tag + " 120"]
        self.oneplus_fault_agent_armed = True
        self.remote_agent = subprocess.Popen(command, stdout=self.remote_agent_log, stderr=subprocess.STDOUT, text=True)
        print("[F5] OnePlus fault agent armed; it will terminate only app.py when llama.cpp reports is_processing=true")

    def launch_workflow(self) -> None:
        self.engine_log = self.console_log.open("w", encoding="utf-8")
        command = [sys.executable, "-u", "meshbrain_workflow_engine.py", "--workflow", str(self.workflow_path), "--image", str(self.image_path), "--scheduler", "round-robin", "--resilient"]
        self.started_at = utc_now()
        self.engine = subprocess.Popen(command, cwd=self.root, stdout=self.engine_log, stderr=subprocess.STDOUT, text=True)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            with sqlite3.connect(str(self.db), timeout=5) as con:
                row = con.execute("SELECT workflow_id, started_at FROM workflows ORDER BY started_at DESC LIMIT 1").fetchone()
            if row and parse_dt(row[1]) >= self.started_at:
                self.workflow_id = row[0]
                self.report["workflow_id"] = self.workflow_id
                print("[F5] Workflow started:", self.workflow_id)
                return
            if self.engine.poll() is not None:
                raise RuntimeError("Workflow engine exited before creating its DB record; inspect " + str(self.console_log))
            time.sleep(0.1)
        raise TimeoutError("Workflow engine did not create its SQLite record within 30 seconds")

    def wait_for_summary_dispatch(self) -> dict:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            snap = self.snapshot()
            if snap:
                ocr = snap["stages"].get("extract_text")
                summary = snap["stages"].get("summarize_text")
                ocr_attempts = snap["attempts"].get("extract_text", [])
                summary_attempts = snap["attempts"].get("summarize_text", [])
                if ocr and ocr.get("status") == "completed" and summary and summary.get("status") == "running" and summary_attempts:
                    if len(ocr_attempts) != 1 or ocr_attempts[0]["node_id"] != "android-ocr-02" or ocr_attempts[0]["accepted"] != 1:
                        raise RuntimeError("OCR was not completed exactly once by Samsung; refusing fault injection")
                    if len(summary_attempts) != 1 or summary_attempts[0]["node_id"] != "android-ocr-01":
                        raise RuntimeError("Summarization was not dispatched to the only eligible OnePlus worker")
                    print("[F5] Samsung OCR is durably accepted; OnePlus is executing the only remaining stage")
                    return snap
                if snap["workflow"].get("status") in ("partial", "completed", "failed"):
                    raise RuntimeError("Workflow became terminal before controlled OnePlus failure: " + repr(snap["workflow"]))
            if self.engine and self.engine.poll() is not None:
                raise RuntimeError("Workflow engine exited before OnePlus summarization dispatch; inspect " + str(self.console_log))
            time.sleep(0.1)
        raise TimeoutError("Workflow did not dispatch summarization to OnePlus within 90 seconds")

    def snapshot(self) -> dict | None:
        if not self.workflow_id:
            return None
        with sqlite3.connect(str(self.db), timeout=10) as con:
            con.row_factory = sqlite3.Row
            workflow = con.execute("SELECT * FROM workflows WHERE workflow_id=?", (self.workflow_id,)).fetchone()
            if not workflow:
                return None
            stages = {row["stage_id"]: dict(row) for row in con.execute("SELECT * FROM stages WHERE workflow_id=?", (self.workflow_id,)).fetchall()}
            attempts = {}
            for stage in stages.values():
                attempts[stage["stage_id"]] = [dict(row) for row in con.execute("SELECT * FROM attempts WHERE logical_task_id=? ORDER BY attempt_no", (stage["logical_task_id"],)).fetchall()]
            return {"workflow": dict(workflow), "stages": stages, "attempts": attempts}

    def wait_fault_agent(self) -> dict:
        deadline = time.monotonic() + 125
        while time.monotonic() < deadline:
            code = self.remote_agent.poll() if self.remote_agent else 1
            if code is not None:
                if self.remote_agent_log:
                    self.remote_agent_log.flush()
                content = self.remote_log.read_text(encoding="utf-8", errors="replace") if self.remote_log.exists() else ""
                if code != 0:
                    raise RuntimeError("OnePlus F5 fault agent failed: " + content[-2000:])
                candidates = []
                for line in content.splitlines():
                    try:
                        value = json.loads(line)
                        if value.get("status") == "injected":
                            candidates.append(value)
                    except json.JSONDecodeError:
                        continue
                if len(candidates) != 1:
                    raise RuntimeError("Fault agent did not provide exactly one verified injection record: " + content[-2000:])
                self.oneplus_killed = True
                self.report["injection"] = candidates[0]
                print("[F5] OnePlus app.py terminated during active LLM processing; llama-server was left running")
                return candidates[0]
            if self.engine and self.engine.poll() is not None:
                raise RuntimeError("Workflow engine exited before fault agent recorded its injection")
            time.sleep(0.1)
        raise TimeoutError("Timed out waiting for OnePlus fault injection")

    def wait_workflow_terminal(self) -> dict:
        deadline = time.monotonic() + self.args.workflow_timeout
        while time.monotonic() < deadline:
            snap = self.snapshot()
            if snap and snap["workflow"].get("status") in ("partial", "completed", "failed"):
                break
            if self.engine and self.engine.poll() is not None and snap:
                break
            time.sleep(0.1)
        else:
            raise TimeoutError("F5 workflow did not reach a terminal state within the configured bound")
        if self.engine:
            try:
                self.engine.wait(timeout=5)
            except subprocess.TimeoutExpired:
                raise TimeoutError("Workflow DB reached terminal state but engine process did not exit")
        if self.engine_log:
            self.engine_log.flush()
            self.engine_log.close()
            self.engine_log = None
        snap = self.snapshot()
        if not snap:
            raise RuntimeError("Workflow record disappeared")
        return snap

    def validate(self, snap: dict, injection: dict) -> None:
        workflow = snap["workflow"]
        ocr = snap["stages"].get("extract_text")
        summary = snap["stages"].get("summarize_text")
        ocr_attempts = snap["attempts"].get("extract_text", [])
        summary_attempts = snap["attempts"].get("summarize_text", [])
        if workflow.get("status") != "partial":
            raise RuntimeError("Expected workflow status partial; got " + str(workflow.get("status")))
        if not workflow.get("error") or "Completed stages have been preserved" not in workflow["error"]:
            raise RuntimeError("Workflow did not record an explicit preservation error: " + repr(workflow.get("error")))
        if not ocr or ocr.get("status") != "completed" or not ocr.get("output_json") or not ocr.get("output_sha256") or not ocr.get("winning_attempt_id"):
            raise RuntimeError("Completed Samsung OCR output was not preserved in SQLite")
        if len(ocr_attempts) != 1 or ocr_attempts[0]["node_id"] != "android-ocr-02" or ocr_attempts[0]["status"] != "completed" or ocr_attempts[0]["accepted"] != 1 or ocr_attempts[0]["attempt_id"] != ocr["winning_attempt_id"]:
            raise RuntimeError("Samsung OCR acceptance record does not match the required invariant")
        if not summary or summary.get("status") != "failed" or summary.get("output_json") is not None or summary.get("winning_attempt_id") is not None:
            raise RuntimeError("Failed summary stage contains an output or incorrect status")
        if len(summary_attempts) != 1:
            raise RuntimeError("Expected exactly one failed OnePlus summary attempt; found " + str(len(summary_attempts)))
        attempt = summary_attempts[0]
        if attempt["node_id"] != "android-ocr-01" or attempt["status"] != "failed" or attempt["accepted"] != 0:
            raise RuntimeError("OnePlus summary attempt was not recorded as failed/unaccepted")
        if attempt.get("error_code") not in ("ConnectionError", "ConnectionResetError", "RemoteDisconnected", "ProtocolError", "ReadTimeout"):
            raise RuntimeError("Unexpected OnePlus failure code: " + str(attempt.get("error_code")))
        if summary.get("logical_task_id") == ocr.get("logical_task_id"):
            raise RuntimeError("Stage logical IDs unexpectedly collide")
        finished = parse_dt(workflow["finished_at"])
        injected = datetime.fromtimestamp(float(injection["injected_at_epoch"]), timezone.utc)
        attempt_dispatch = parse_dt(attempt["dispatched_at"])
        attempt_lease = (parse_dt(attempt["lease_expires_at"]) - attempt_dispatch).total_seconds()
        elapsed_fault_to_finish = (finished - injected).total_seconds()
        bound_seconds = attempt_lease * int(self.config.get("resilience", {}).get("max_attempts", 3)) + 10.0
        if elapsed_fault_to_finish > bound_seconds:
            raise RuntimeError(f"Workflow exceeded the F5 bounded-execution limit: {elapsed_fault_to_finish:.2f}s > {bound_seconds:.2f}s")
        if "could not complete after" not in workflow["error"]:
            raise RuntimeError("Workflow error does not state that the summary stage exhausted its bounded attempts")
        self.report.update({
            "status": "PASS",
            "workflow_status": workflow["status"],
            "workflow_error": workflow["error"],
            "workflow_started_at": workflow["started_at"],
            "workflow_finished_at": workflow["finished_at"],
            "fault_to_terminal_seconds": round(elapsed_fault_to_finish, 3),
            "summary_attempt_lease_seconds": round(attempt_lease, 3),
            "bounded_execution_limit_seconds": round(bound_seconds, 3),
            "only_online_summarizer_before_injection": "android-ocr-01",
            "windows_worker_temporarily_offline": True,
            "samsung_ocr_attempt_id": ocr_attempts[0]["attempt_id"],
            "samsung_ocr_accepted": True,
            "preserved_ocr_output_sha256": ocr["output_sha256"],
            "preserved_ocr_output_characters": len(json.loads(ocr["output_json"]).get("text", "")),
            "summary_attempt_id": attempt["attempt_id"],
            "summary_attempt_worker": attempt["node_id"],
            "summary_attempt_status": attempt["status"],
            "summary_attempt_error_code": attempt["error_code"],
            "summary_attempt_accepted": attempt["accepted"],
            "summary_stage_status": summary["status"],
            "summary_output_absent": summary["output_json"] is None,
            "completed_outputs_preserved": True,
            "finished_at": iso(),
        })
        print("\n[M7] F5-001 PASS — no eligible summarization replacement; workflow partial; Samsung OCR output preserved; bounded termination confirmed.")

    def stop_and_restart_windows_worker(self) -> None:
        proc = self.windows_process
        if proc is None:
            return
        try:
            if proc.is_running():
                current = psutil.Process(proc.pid)
                if "windows_worker.py" not in " ".join(current.cmdline()).lower():
                    raise RuntimeError("Captured Windows PID no longer identifies windows_worker.py; refusing restart handling")
                current.terminate()
                try:
                    current.wait(timeout=8)
                except psutil.TimeoutExpired:
                    current.kill()
                    current.wait(timeout=5)
        except psutil.NoSuchProcess:
            pass
        # Do not launch a duplicate if the worker has already recovered independently.
        current_node = self.node("windows-llm-01")
        if current_node and current_node.get("status") == "online" and "summarize" in current_node.get("tasks", []):
            self.windows_restarted = True
            return
        log_path = self.run_dir / "F5-001_windows_worker_restart.log"
        with log_path.open("a", encoding="utf-8") as log:
            creationflags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(subprocess, "DETACHED_PROCESS", 0)
            subprocess.Popen(self.windows_cmdline, cwd=self.windows_cwd, env=self.windows_env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, creationflags=creationflags)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            node = self.node("windows-llm-01")
            if node and node.get("status") == "online" and "summarize" in node.get("tasks", []):
                self.windows_restarted = True
                print("[F5] Windows worker restored with summarize capability")
                return
            time.sleep(0.5)
        raise TimeoutError("Restarted Windows worker did not re-register with summarize capability; see " + str(log_path))

    def restore_oneplus(self) -> None:
        if not self.oneplus_fault_agent_armed:
            return
        output = self.ssh_run("python " + REMOTE_HELPER + " restore", timeout=145)
        data = json.loads(output.splitlines()[-1])
        if data.get("status") not in ("ready", "already_ready"):
            raise RuntimeError("OnePlus restore helper did not report ready: " + output[-1000:])
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            node = self.node("android-ocr-01")
            if node and node.get("status") == "online" and "summarize" in node.get("tasks", []) and node.get("base_url", "").rstrip("/") == self.oneplus_url:
                self.oneplus_restored = True
                print("[F5] OnePlus worker restored and online")
                return
            time.sleep(0.5)
        raise TimeoutError("OnePlus worker did not re-register online after recovery")

    def restore_scheduler(self) -> None:
        if not self.scheduler_touched:
            return
        if self.scheduler_original is None:
            try:
                self.scheduler_path.unlink()
            except FileNotFoundError:
                pass
        else:
            self.scheduler_path.write_bytes(self.scheduler_original)
        self.scheduler_touched = False
        print("[F5] Original scheduler state restored")

    def run(self) -> None:
        self.backup_db()
        print("[F5] SQLite backup:", self.db_backup)
        self.check_preconditions()
        self.install_remote_helper()
        self.stop_windows_worker()
        self.seed_scheduler()
        self.launch_workflow()
        self.wait_for_summary_dispatch()
        self.start_fault_agent()
        injection = self.wait_fault_agent()
        snap = self.wait_workflow_terminal()
        self.validate(snap, injection)

    def cleanup(self) -> None:
        if self.engine and self.engine.poll() is None:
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
        if self.remote_agent and self.remote_agent.poll() is None:
            try:
                self.ssh_run("python " + REMOTE_HELPER + " cancel " + self.tag, timeout=8)
                self.remote_agent.wait(timeout=4)
            except Exception:
                try:
                    self.remote_agent.terminate()
                    self.remote_agent.wait(timeout=3)
                except Exception:
                    pass
        if self.remote_agent_log:
            try:
                self.remote_agent_log.flush()
                self.remote_agent_log.close()
            except Exception:
                pass
        restoration_errors = []
        try:
            if self.oneplus_fault_agent_armed:
                self.restore_oneplus()
        except Exception as error:
            restoration_errors.append("OnePlus restoration: " + str(error))
        try:
            if self.windows_stopped:
                self.stop_and_restart_windows_worker()
        except Exception as error:
            restoration_errors.append("Windows worker restoration: " + str(error))
        try:
            self.restore_scheduler()
        except Exception as error:
            restoration_errors.append("Scheduler restoration: " + str(error))
        self.report["environment_restored"] = not restoration_errors
        self.report["restoration_errors"] = restoration_errors
        self.report["oneplus_restored"] = self.oneplus_restored
        self.report["windows_worker_restored"] = self.windows_restarted or not self.windows_stopped
        self.report["finished_at"] = iso()
        if self.report.get("status") != "PASS":
            self.report["status"] = "NOT_VALIDATED"
        write_json(self.report_path, self.report)
        print("[F5] Evidence:", self.run_dir)
        if restoration_errors:
            print("[F5] RESTORATION WARNINGS:")
            for error in restoration_errors:
                print("  -", error)


def main() -> int:
    parser = argparse.ArgumentParser(description="M7 F5: no eligible replacement; preserve completed outputs and end partial within a bounded interval.")
    parser.add_argument("--project-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--coordinator-url", default=COORDINATOR_DEFAULT)
    parser.add_argument("--oneplus-url", default=ONEPLUS_URL)
    parser.add_argument("--workflow-timeout", type=int, default=75)
    args = parser.parse_args()
    runner = F5Runner(args)
    try:
        runner.run()
        return 0
    except KeyboardInterrupt:
        print("[F5] Interrupted; restoring workers and scheduler state.", file=sys.stderr)
        runner.report["failure"] = "Interrupted by user"
        return 130
    except Exception as error:
        runner.report["failure"] = type(error).__name__ + ": " + str(error)
        print("M7 F5 stopped:", runner.report["failure"], file=sys.stderr)
        print("F5 will not be counted PASS without the SQLite acceptance checks.", file=sys.stderr)
        return 1
    finally:
        runner.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
