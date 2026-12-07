from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import requests

MODES = ("http_503", "malformed_json", "empty_summary")
FAULT_ENV = "MESHBRAIN_M7_F6_FAULT_MODE"
REMOTE_DIR = "/data/data/com.termux/files/home/meshbrain_worker/m7_evidence"
REMOTE_HELPER = REMOTE_DIR + "/m7_f6_restart_worker.py"
REMOTE_HELPER_SOURCE = r'''import os,sys,time,signal,subprocess,json,urllib.request
from pathlib import Path
HOME=Path.home(); WD=(HOME/"meshbrain_worker").resolve(); LAUNCHER=HOME/".mb_SSHD_OnePlus_app.py.sh"
LOG=WD/"m7_evidence"/"m7_f6_restore.log"; HEALTH="http://127.0.0.1:5001/health"; NODE="android-ocr-01"
def info(pid):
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
   p=info(n)
   if p and p["cwd"]==str(WD) and "python" in os.path.basename(p["exe"]).lower() and any(os.path.basename(x)=="app.py" for x in p["args"]): out.append(p)
 return out
def health():
 try:
  with urllib.request.urlopen(HEALTH,timeout=2) as r: return json.loads(r.read().decode()).get("node_id")==NODE
 except Exception: return False
def main():
 ws=workers()
 if len(ws)>1: raise RuntimeError("Multiple OnePlus app.py processes found; refusing ambiguous restart")
 if ws:
  pid=ws[0]["pid"]; os.kill(pid,signal.SIGTERM); end=time.monotonic()+8
  while time.monotonic()<end and any(x["pid"]==pid for x in workers()): time.sleep(.1)
  if any(x["pid"]==pid for x in workers()):
   current=next((x for x in workers() if x["pid"]==pid),None)
   if not current or current["cwd"]!=str(WD) or not any(os.path.basename(x)=="app.py" for x in current["args"]): raise RuntimeError("PID identity changed; refusing SIGKILL")
   os.kill(pid,signal.SIGKILL)
 if workers(): raise RuntimeError("Old worker did not exit")
 if not LAUNCHER.is_file(): raise RuntimeError("Existing OnePlus launcher is missing")
 LOG.parent.mkdir(parents=True,exist_ok=True)
 with open(LOG,"a") as f: subprocess.Popen(["bash",str(LAUNCHER)],cwd=str(WD),stdin=subprocess.DEVNULL,stdout=f,stderr=subprocess.STDOUT,start_new_session=True,close_fds=True)
 end=time.monotonic()+120
 while time.monotonic()<end:
  ws=workers()
  if len(ws)>1: raise RuntimeError("Multiple workers appeared")
  if len(ws)==1 and health(): print(json.dumps({"status":"ready","pid":ws[0]["pid"]})); return 0
  time.sleep(.3)
 raise TimeoutError("OnePlus worker failed to become healthy")
if __name__=="__main__":
 try: sys.exit(main())
 except Exception as e: print(type(e).__name__+": "+str(e),file=sys.stderr); sys.exit(1)
'''


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(value: datetime | None = None) -> str:
    value = value or utc_now()
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def write_json(path: Path, payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
    tmp.replace(path)


def local_ip_for(url: str) -> str:
    host = urlsplit(url).hostname
    if not host:
        raise ValueError("Invalid OnePlus worker URL")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect((host, 80))
        return sock.getsockname()[0]
    finally:
        sock.close()


class ProxyState:
    def __init__(self, upstream: str):
        self.upstream = upstream.rstrip("/")
        self.lock = threading.Lock()
        self.events: list[dict] = []
        self.proxy_error: str | None = None


class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    @property
    def state(self) -> ProxyState:
        return self.server.proxy_state

    def send_payload(self, status: int, body: bytes, content_type: str = "application/json"):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        if body:
            self.wfile.write(body)
        self.close_connection = True

    def do_GET(self):
        if self.path not in ("/health", "/capabilities"):
            self.send_payload(404, b'{"error":"not_found"}')
            return
        try:
            upstream = requests.get(self.state.upstream + self.path, timeout=(3, 8))
            self.send_payload(upstream.status_code, upstream.content, upstream.headers.get("Content-Type", "application/json"))
        except Exception as error:
            self.send_payload(502, json.dumps({"error": "proxy_upstream_error", "detail": str(error)}).encode())

    def do_POST(self):
        if self.path != "/execute":
            self.send_payload(404, b'{"error":"not_found"}')
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 20 * 1024 * 1024:
                self.send_payload(413, b'{"error":"invalid_request_size"}')
                return
            body = self.rfile.read(length)
            content_type = self.headers.get("Content-Type", "application/octet-stream")
            token = self.headers.get("X-MeshBrain-Token", "")
            upstream = requests.post(
                self.state.upstream + "/execute",
                data=body,
                headers={"Content-Type": content_type, "X-MeshBrain-Token": token},
                timeout=(10, 300),
            )
            try:
                task_envelope = json.loads(body.decode("utf-8")) if "json" in content_type else json.loads(self._multipart_task(body))
            except Exception:
                task_envelope = {}
            task_type = task_envelope.get("task_type") if isinstance(task_envelope, dict) else None
            mode = os.environ.get(FAULT_ENV, "off").strip().lower()
            if task_type != "summarize" or mode not in MODES:
                self.send_payload(upstream.status_code, upstream.content, upstream.headers.get("Content-Type", "application/json"))
                return
            if upstream.status_code != 200:
                self.send_payload(upstream.status_code, upstream.content, upstream.headers.get("Content-Type", "application/json"))
                return

            event = {
                "mode": mode,
                "task_id": task_envelope.get("task_id"),
                "workflow_id": task_envelope.get("workflow_id"),
                "upstream_status": upstream.status_code,
                "injected_at": iso(),
                "upstream_body_sha256": hashlib.sha256(upstream.content).hexdigest(),
            }
            if mode == "http_503":
                response_status = 503
                response_body = json.dumps({"error": {"code": "M7_F6_INJECTED_503", "message": "Test-only invalid worker response."}}).encode()
                response_type = "application/json"
            elif mode == "malformed_json":
                response_status = 200
                response_body = b'{"protocol_version":"1.0","output":'
                response_type = "application/json"
            else:
                result = upstream.json()
                output = result.get("output")
                if not isinstance(output, dict) or not isinstance(output.get("summary"), str):
                    raise RuntimeError("Upstream OnePlus response did not contain a string summary to corrupt")
                result["output"]["summary"] = ""
                response_status = 200
                response_body = json.dumps(result, separators=(",", ":")).encode()
                response_type = "application/json"
            event.update({
                "injected_http_status": response_status,
                "injected_body_sha256": hashlib.sha256(response_body).hexdigest(),
            })
            with self.state.lock:
                self.state.events.append(event)
            self.send_payload(response_status, response_body, response_type)
        except Exception as error:
            with self.state.lock:
                self.state.proxy_error = type(error).__name__ + ": " + str(error)
            self.send_payload(502, json.dumps({"error": "f6_proxy_error", "detail": str(error)}).encode())

    @staticmethod
    def _multipart_task(body: bytes) -> str:
        # F6 routes OCR to Samsung; this parser is defensive and never used for injected summaries.
        marker = b'name="task"\r\n\r\n'
        start = body.find(marker)
        if start < 0:
            raise ValueError("multipart task field not found")
        start += len(marker)
        end = body.find(b"\r\n", start)
        return body[start:end].decode("utf-8")


class F6Runner:
    def __init__(self, project_root: Path):
        self.root = project_root.resolve()
        self.evidence_root = self.root / "runs" / "m7_evidence"
        self.run_tag = utc_now().strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
        self.run_dir = self.evidence_root / ("F6-001_attempt_" + self.run_tag)
        self.run_dir.mkdir(parents=True, exist_ok=False)
        self.db = self.root / "data" / "state" / "meshbrain.db"
        self.config_path = self.root / "meshbrain_config.json"
        self.scheduler_path = self.root / "runs" / "scheduler_state.json"
        self.workflow_path = self.root / "workflows" / "image_to_summary.json"
        self.image_path = self.root / "meshbrain_ocr_test.jpg"
        self.config = json.loads(self.config_path.read_text(encoding="utf-8-sig"))
        self.api_token = self.config["cluster"]["api_token"]
        self.coordinator_url = "http://127.0.0.1:8000"
        self.oneplus_url = "http://10.105.162.98:5001"
        self.proxy_host = local_ip_for(self.oneplus_url)
        self.ssh = ["ssh", "-p", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "u0_a387@10.105.162.98"]
        self.scp = ["scp", "-P", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8"]
        self.config_original = self.config_path.read_bytes()
        self.scheduler_original = self.scheduler_path.read_bytes() if self.scheduler_path.exists() else None
        self.scheduler_seed = {"ocr": "android-ocr-01", "summarize": "windows-llm-01"}
        self.server: ThreadingHTTPServer | None = None
        self.server_thread: threading.Thread | None = None
        self.proxy_state = ProxyState(self.oneplus_url)
        self.session_id: str | None = None
        self.incarnation: str | None = None
        self.heartbeat_stop = threading.Event()
        self.heartbeat_thread: threading.Thread | None = None
        self.registered_proxy = False
        self.oneplus_restored = False
        self.original_env = os.environ.get(FAULT_ENV)
        self.engine: subprocess.Popen | None = None
        self.report = {
            "case": "F6",
            "run_id": "F6-001",
            "execution_attempt": self.run_tag,
            "status": "starting",
            "started_at": iso(),
            "fault_modes": list(MODES),
            "fault_switch": FAULT_ENV,
            "fault_switch_default": "off",
            "fault_injection_location": "temporary Windows-side OnePlus response proxy; no worker/coordinator source modification",
            "project_source_modified": False,
            "results": [],
        }

    def ssh_run(self, command: str, timeout: int = 15) -> str:
        result = subprocess.run(self.ssh + [command], text=True, capture_output=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError("OnePlus SSH failed: " + (result.stderr.strip() or result.stdout.strip()))
        return result.stdout.strip()

    def active_engine_processes(self) -> list[dict]:
        script = r"""
$ErrorActionPreference='Stop'
$p=@(Get-CimInstance Win32_Process | Where-Object {$_.CommandLine -and $_.CommandLine -match '(?i)meshbrain_workflow_engine\.py'} | Select-Object ProcessId,CommandLine)
ConvertTo-Json -InputObject $p -Compress -Depth 3
"""
        r = subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script], text=True, capture_output=True, timeout=20)
        if r.returncode:
            raise RuntimeError("Could not inspect workflow-engine processes: " + r.stderr.strip())
        raw = r.stdout.strip()
        if not raw:
            raise RuntimeError("Workflow process inspection returned no data")
        data = json.loads(raw)
        if isinstance(data, dict):
            return [data]
        if isinstance(data, list):
            return data
        raise RuntimeError("Unexpected workflow-process inspection result")

    def nodes(self) -> list[dict]:
        r = requests.get(self.coordinator_url + "/nodes", timeout=5)
        r.raise_for_status()
        result = r.json().get("nodes")
        if not isinstance(result, list):
            raise RuntimeError("Coordinator returned invalid /nodes data")
        return result

    def find_node(self, node_id: str) -> dict | None:
        return next((n for n in self.nodes() if n.get("node_id") == node_id), None)

    def wait_node(self, node_id: str, predicate, timeout: int = 30) -> dict:
        end = time.monotonic() + timeout
        last = None
        while time.monotonic() < end:
            try:
                last = self.find_node(node_id)
                if last and predicate(last):
                    return last
            except Exception:
                pass
            time.sleep(0.25)
        raise TimeoutError(f"Timed out waiting for {node_id}; last={last!r}")

    def preflight(self):
        required = [self.root / "meshbrain_workflow_engine.py", self.root / "meshbrain_resilience.py", self.db, self.config_path, self.workflow_path, self.image_path]
        missing = [str(p) for p in required if not p.is_file()]
        if missing:
            raise FileNotFoundError("Missing required MeshBrain files: " + ", ".join(missing))
        source = (self.root / "meshbrain_workflow_engine.py").read_text(encoding="utf-8")
        marker = "Worker output summary must be a non-empty string."
        if marker not in source:
            raise RuntimeError(
                "The empty-summary contract check is not installed in meshbrain_workflow_engine.py. "
                "Apply the small validation patch provided with this runner before running F6."
            )
        if self.active_engine_processes():
            raise RuntimeError("Another workflow engine process is active; refusing F6")
        with sqlite3.connect(str(self.db), timeout=8) as con:
            running = con.execute("SELECT workflow_id FROM workflows WHERE status='running'").fetchall()
        if running:
            raise RuntimeError("Database contains running workflow records: " + repr(running))
        for node_id, required_task in (("android-ocr-01", "summarize"), ("android-ocr-02", "ocr"), ("windows-llm-01", "summarize")):
            node = self.find_node(node_id)
            if not node or node.get("status") != "online" or required_task not in node.get("tasks", []):
                raise RuntimeError(f"Required worker {node_id} is not online with capability {required_task}")
        for endpoint in ("/health", "/capabilities"):
            r = requests.get(self.oneplus_url + endpoint, timeout=5)
            r.raise_for_status()
        ssh_check = self.ssh_run("echo M7_F6_SSH_OK")
        if "M7_F6_SSH_OK" not in ssh_check:
            raise RuntimeError("OnePlus SSH preflight did not succeed")
        self.report["preflight"] = {"passed": True, "checked_at": iso(), "original_nodes": {n["node_id"]: {"base_url": n.get("base_url"), "incarnation": n.get("incarnation"), "status": n.get("status")} for n in self.nodes() if n.get("node_id") in ("android-ocr-01", "android-ocr-02", "windows-llm-01")}}
        print("[F6] Preflight passed: no active workflows; three workers online; summarization contract check installed")

    def start_proxy(self):
        handler = type("F6ProxyHandler", (ProxyHandler,), {})
        self.server = ThreadingHTTPServer((self.proxy_host, 0), handler)
        self.server.daemon_threads = True
        self.server.proxy_state = self.proxy_state
        self.server_thread = threading.Thread(target=self.server.serve_forever, name="meshbrain-f6-proxy", daemon=True)
        self.server_thread.start()
        self.proxy_url = f"http://{self.proxy_host}:{self.server.server_address[1]}"
        r = requests.get(self.proxy_url + "/capabilities", timeout=8)
        r.raise_for_status()
        if r.json().get("node_id") != "android-ocr-01":
            raise RuntimeError("F6 proxy did not correctly forward OnePlus capabilities")
        print(f"[F6] OnePlus response proxy listening at {self.proxy_url}")

    def register_proxy(self):
        self.session_id = "m7-f6-proxy-" + uuid.uuid4().hex
        r = requests.post(
            self.coordinator_url + "/register",
            headers={"X-MeshBrain-Token": self.api_token},
            json={"node_id": "android-ocr-01", "base_url": self.proxy_url, "session_id": self.session_id},
            timeout=12,
        )
        if r.status_code != 200:
            raise RuntimeError(f"F6 proxy registration failed ({r.status_code}): {r.text[:1000]}")
        self.registered_proxy = True
        data = r.json()
        self.incarnation = data.get("incarnation")
        if not self.incarnation:
            raise RuntimeError("Coordinator did not return the proxy incarnation")
        self.heartbeat_once()
        self.heartbeat_thread = threading.Thread(target=self.heartbeat_loop, daemon=True, name="meshbrain-f6-heartbeat")
        self.heartbeat_thread.start()
        self.wait_node("android-ocr-01", lambda n: n.get("status") == "online" and n.get("incarnation") == self.incarnation, 15)
        print(f"[F6] OnePlus test session registered as incarnation {data.get('incarnation_number')}")

    def heartbeat_once(self):
        capabilities = requests.get(self.oneplus_url + "/capabilities", timeout=5).json()
        body = {
            "node_id": "android-ocr-01",
            "metrics": {"metrics_sampled_at": time.time(), "m7_f6_test_proxy": True},
            "session_id": self.session_id,
            "incarnation": self.incarnation,
            "capabilities": capabilities,
        }
        r = requests.post(self.coordinator_url + "/heartbeat", headers={"X-MeshBrain-Token": self.api_token}, json=body, timeout=5)
        if r.status_code != 200:
            raise RuntimeError(f"F6 proxy heartbeat rejected ({r.status_code}): {r.text[:500]}")

    def heartbeat_loop(self):
        while not self.heartbeat_stop.wait(4.0):
            try:
                self.heartbeat_once()
            except Exception as error:
                print("[F6] Membership heartbeat warning:", str(error), flush=True)

    def backup_db(self):
        backup = self.run_dir / "meshbrain_pre_f6.sqlite"
        with sqlite3.connect(str(self.db), timeout=10) as source, sqlite3.connect(str(backup)) as target:
            source.backup(target)
        self.report["database_backup"] = str(backup)
        print("[F6] SQLite backup:", backup)

    def set_scheduler_seed(self):
        self.scheduler_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.scheduler_path.with_suffix(".f6tmp")
        tmp.write_text(json.dumps(self.scheduler_seed, indent=4), encoding="utf-8")
        tmp.replace(self.scheduler_path)

    def query_workflow(self, workflow_id: str) -> dict:
        with sqlite3.connect(str(self.db), timeout=10) as con:
            con.row_factory = sqlite3.Row
            workflow = con.execute("SELECT * FROM workflows WHERE workflow_id=?", (workflow_id,)).fetchone()
            if workflow is None:
                raise RuntimeError("Workflow missing from SQLite: " + workflow_id)
            stages = {x["stage_id"]: dict(x) for x in con.execute("SELECT * FROM stages WHERE workflow_id=?", (workflow_id,)).fetchall()}
            attempts = {}
            for name, stage in stages.items():
                attempts[name] = [dict(x) for x in con.execute("SELECT * FROM attempts WHERE logical_task_id=? ORDER BY attempt_no", (stage["logical_task_id"],)).fetchall()]
            return {"workflow": dict(workflow), "stages": stages, "attempts": attempts}

    def run_case(self, mode: str, index: int) -> dict:
        os.environ[FAULT_ENV] = mode
        self.set_scheduler_seed()
        log_path = self.run_dir / f"F6-{index:03d}_{mode}.engine.log"
        cmd = [sys.executable, "-u", "meshbrain_workflow_engine.py", "--workflow", "workflows/image_to_summary.json", "--image", "meshbrain_ocr_test.jpg", "--scheduler", "round-robin", "--resilient"]
        print(f"\n[F6] Starting {mode} invalid-result test")
        with log_path.open("w", encoding="utf-8") as log:
            self.engine = subprocess.Popen(cmd, cwd=self.root, stdout=log, stderr=subprocess.STDOUT, text=True)
            try:
                exit_code = self.engine.wait(timeout=120)
            except subprocess.TimeoutExpired:
                self.engine.terminate()
                try:
                    self.engine.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.engine.kill()
                    self.engine.wait(timeout=5)
                raise TimeoutError(f"Workflow exceeded 120 seconds for {mode}")
            finally:
                self.engine = None
        text = log_path.read_text(encoding="utf-8", errors="replace")
        match = re.search(r"Workflow ID:\s*(workflow-[0-9a-f]+)", text)
        if not match:
            raise RuntimeError(f"Could not identify workflow for {mode}; see {log_path}. Tail:\n{text[-2500:]}")
        workflow_id = match.group(1)
        if exit_code != 0:
            raise RuntimeError(f"Workflow engine exited {exit_code} for {mode}. Tail:\n{text[-2500:]}")

        snap = self.query_workflow(workflow_id)
        wf = snap["workflow"]
        stages = snap["stages"]
        ocr_stage = stages.get("extract_text", {})
        summary_stage = stages.get("summarize_text", {})
        ocr_attempts = snap["attempts"].get("extract_text", [])
        summary_attempts = snap["attempts"].get("summarize_text", [])
        with self.proxy_state.lock:
            events = [e for e in self.proxy_state.events if e.get("workflow_id") == workflow_id and e.get("mode") == mode]
        event = events[-1] if events else None

        ocr_output = json.loads(ocr_stage["output_json"]) if ocr_stage.get("output_json") else {}
        summary_output = json.loads(summary_stage["output_json"]) if summary_stage.get("output_json") else {}
        final_summary = summary_output.get("summary") if isinstance(summary_output, dict) else None
        oneplus_attempt = next((a for a in summary_attempts if a.get("node_id") == "android-ocr-01"), None)
        windows_attempt = next((a for a in summary_attempts if a.get("node_id") == "windows-llm-01"), None)
        checks = {
            "workflow_completed": wf.get("status") == "completed",
            "OCR_stage_won_on_Samsung": ocr_stage.get("status") == "completed" and len(ocr_attempts) == 1 and ocr_attempts[0].get("node_id") == "android-ocr-02" and ocr_attempts[0].get("status") == "completed" and ocr_attempts[0].get("accepted") == 1 and ocr_stage.get("winning_attempt_id") == ocr_attempts[0].get("attempt_id"),
            "OCR_output_persisted": bool(ocr_stage.get("output_json")) and bool(ocr_stage.get("output_sha256")) and isinstance(ocr_output.get("text"), str) and bool(ocr_output.get("text", "").strip()),
            "OnePlus_invalid_response_injected": event is not None and event.get("upstream_status") == 200,
            "OnePlus_attempt_failed_and_unaccepted": oneplus_attempt is not None and oneplus_attempt.get("status") == "failed" and oneplus_attempt.get("accepted") == 0,
            "Corrupt_attempt_has_no_committed_result_hash": oneplus_attempt is not None and oneplus_attempt.get("result_sha256") is None,
            "Windows_replacement_accepted": windows_attempt is not None and windows_attempt.get("status") == "completed" and windows_attempt.get("accepted") == 1 and summary_stage.get("winning_attempt_id") == windows_attempt.get("attempt_id"),
            "Exactly_two_summary_attempts": len(summary_attempts) == 2,
            "Only_nonempty_Windows_summary_committed": isinstance(final_summary, str) and bool(final_summary.strip()) and summary_stage.get("winning_attempt_id") == (windows_attempt or {}).get("attempt_id"),
        }
        if mode == "http_503":
            checks["HTTP_503_delivered"] = event is not None and event.get("injected_http_status") == 503
            checks["HTTP_503_recorded_as_worker_http_error"] = oneplus_attempt is not None and oneplus_attempt.get("error_code") == "WorkerHTTPError"
        elif mode == "malformed_json":
            checks["Malformed_JSON_delivered_as_HTTP_200"] = event is not None and event.get("injected_http_status") == 200
            checks["Malformed_JSON_rejected_by_response_parser"] = oneplus_attempt is not None and oneplus_attempt.get("error_code") == "RuntimeError"
        elif mode == "empty_summary":
            checks["Empty_summary_delivered_as_HTTP_200"] = event is not None and event.get("injected_http_status") == 200
            checks["Empty_summary_rejected_by_contract_validator"] = oneplus_attempt is not None and oneplus_attempt.get("error_code") == "RuntimeError"

        result = {
            "mode": mode,
            "workflow_id": workflow_id,
            "workflow_status": wf.get("status"),
            "oneplus_error_code": oneplus_attempt.get("error_code") if oneplus_attempt else None,
            "windows_attempt_id": windows_attempt.get("attempt_id") if windows_attempt else None,
            "committed_summary_sha256": summary_stage.get("output_sha256"),
            "proxy_event": event,
            "checks": checks,
            "status": "PASS" if all(checks.values()) else "NEEDS_REVIEW",
            "engine_log": str(log_path),
        }
        self.report["results"].append(result)
        write_json(self.run_dir / "F6-001_progress.json", self.report)
        for name, passed in checks.items():
            print(("PASS" if passed else "FAIL") + " | " + name)
        print(f"[F6] {mode}: {result['status']} — workflow {workflow_id}")
        if not all(checks.values()):
            raise RuntimeError(f"F6 acceptance checks failed for {mode}; evidence retained at {self.run_dir}")
        return result

    def restore_oneplus(self):
        helper_local = self.run_dir / "m7_f6_restart_worker.py"
        helper_local.write_text(REMOTE_HELPER_SOURCE, encoding="utf-8")
        upload = subprocess.run(self.scp + [str(helper_local), f"u0_a387@10.105.162.98:{REMOTE_HELPER}"], text=True, capture_output=True, timeout=30)
        if upload.returncode:
            raise RuntimeError("Could not upload OnePlus restore helper: " + upload.stderr.strip())
        output = self.ssh_run("python " + shlex.quote(REMOTE_HELPER), timeout=150)
        try:
            result = json.loads(output.splitlines()[-1])
        except Exception as error:
            raise RuntimeError("OnePlus restore helper returned unexpected output: " + output[-1000:]) from error
        if result.get("status") != "ready":
            raise RuntimeError("OnePlus restore helper did not report ready")
        node = self.wait_node("android-ocr-01", lambda n: n.get("status") == "online" and n.get("base_url", "").rstrip("/") == self.oneplus_url and n.get("incarnation") != self.incarnation, 120)
        self.oneplus_restored = True
        self.report["oneplus_restore"] = {"status": "ready", "pid": result.get("pid"), "incarnation_number": node.get("incarnation_number")}
        print(f"[F6] OnePlus restored and online as incarnation {node.get('incarnation_number')}")

    def restore(self):
        try:
            os.environ[FAULT_ENV] = "off"
            if self.engine is not None and self.engine.poll() is None:
                self.engine.terminate()
                try:
                    self.engine.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.engine.kill()
            self.heartbeat_stop.set()
            if self.heartbeat_thread and self.heartbeat_thread.is_alive():
                self.heartbeat_thread.join(timeout=3)
            if self.server:
                self.server.shutdown()
                self.server.server_close()
                if self.server_thread:
                    self.server_thread.join(timeout=2)
            if self.registered_proxy and not self.oneplus_restored:
                try:
                    self.restore_oneplus()
                    self.report["oneplus_restored"] = True
                except Exception as error:
                    self.report["oneplus_restored"] = False
                    self.report["restore_warning"] = str(error)
                    print("[F6] WARNING: OnePlus automatic restoration failed:", error, file=sys.stderr)
        finally:
            self.scheduler_path.parent.mkdir(parents=True, exist_ok=True)
            if self.scheduler_original is None:
                try:
                    self.scheduler_path.unlink()
                except FileNotFoundError:
                    pass
            else:
                self.scheduler_path.write_bytes(self.scheduler_original)
            if self.original_env is None:
                os.environ.pop(FAULT_ENV, None)
            else:
                os.environ[FAULT_ENV] = self.original_env
            print("[F6] Original scheduler state and fault-switch environment restored")

    def run(self):
        self.preflight()
        self.backup_db()
        try:
            self.start_proxy()
            self.register_proxy()
            for index, mode in enumerate(MODES, start=1):
                self.run_case(mode, index)
            self.report["status"] = "PASS"
        finally:
            self.restore()
            self.report["finished_at"] = iso()
            if self.report.get("status") == "starting":
                self.report["status"] = "INCOMPLETE"
            if self.registered_proxy and not self.oneplus_restored:
                self.report["status"] = "INCOMPLETE"
            write_json(self.run_dir / "F6-001_report.json", self.report)
            print("[F6] Evidence:", self.run_dir)
        if self.report["status"] != "PASS":
            raise RuntimeError("F6 did not complete all invalid-result cases")
        print("\n[M7] F6 PASS — HTTP 5xx, malformed JSON and empty summary were rejected; corrupt output was never committed.")


def main():
    if os.environ.get(FAULT_ENV) not in (None, "", "off"):
        print(f"[F6] WARNING: {FAULT_ENV} was already enabled in this shell; runner will control its own per-case values")
    root = Path(__file__).resolve().parents[1]
    if len(sys.argv) > 1:
        root = Path(sys.argv[1]).resolve()
    runner = F6Runner(root)
    try:
        runner.run()
    except KeyboardInterrupt:
        print("M7 F6 interrupted; restoring scheduler, proxy and OnePlus.", file=sys.stderr)
        runner.restore()
        return 130
    except Exception as error:
        print("M7 F6 stopped:", type(error).__name__, str(error), file=sys.stderr)
        print("Evidence retained; no PASS will be recorded without the full SQLite acceptance checks.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
