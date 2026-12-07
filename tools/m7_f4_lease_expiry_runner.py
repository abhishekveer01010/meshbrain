import argparse
import hashlib
import json
import math
import os
import re
import shlex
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

REMOTE_DIR = "/data/data/com.termux/files/home/meshbrain_worker/m7_evidence"
REMOTE_HELPER = REMOTE_DIR + "/m7_f4_worker_control.py"
REMOTE_HELPER_SOURCE = r'''import json,os,signal,subprocess,sys,time,urllib.request,shutil
from pathlib import Path
HOME=Path.home(); WD=(HOME/"meshbrain_worker").resolve(); LAUNCHER=HOME/".mb_SSHD_OnePlus_app.py.sh"
TEST_DIR=HOME/".meshbrain_m7_f4"; BIN=TEST_DIR/"bin"; TAG=os.environ.get("M7_F4_RUN_TAG","unknown"); LOG=WD/"m7_evidence"/("F4_tesseract_wrapper_"+TAG+".log")
HEALTH="http://127.0.0.1:5001/health"; NODE="android-ocr-01"

def proc_info(pid):
 b=Path("/proc")/str(pid)
 try:
  args=[x.decode("utf-8","replace") for x in (b/"cmdline").read_bytes().split(b"\0") if x]
  cwd=os.path.realpath(b/"cwd"); exe=os.path.realpath(b/"exe")
  env={}
  try:
   for item in (b/"environ").read_bytes().split(b"\0"):
    if item.startswith(b"PATH="): env["PATH"]=item[5:].decode("utf-8","replace")
  except OSError: pass
  return {"pid":int(pid),"cwd":cwd,"exe":exe,"args":args,"path":env.get("PATH","")}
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

def stop_worker():
 ws=workers()
 if len(ws)>1: raise RuntimeError("Multiple OnePlus app.py processes found; refusing ambiguous stop")
 if ws:
  pid=ws[0]["pid"]
  os.kill(pid,signal.SIGTERM)
  end=time.monotonic()+12
  while time.monotonic()<end and any(x["pid"]==pid for x in workers()): time.sleep(.1)
  if any(x["pid"]==pid for x in workers()):
   raise TimeoutError("OnePlus app.py did not exit after SIGTERM; no SIGKILL was issued")
 if workers(): raise RuntimeError("OnePlus worker process remains after stop")

def launch(test_mode, delay):
 if not LAUNCHER.is_file(): raise RuntimeError("Existing OnePlus launcher is missing")
 LOG.parent.mkdir(parents=True,exist_ok=True)
 env=os.environ.copy()
 if test_mode:
  BIN.mkdir(parents=True,exist_ok=True)
  real=shutil.which("tesseract")
  if not real or str((BIN/"tesseract").resolve())==real: raise RuntimeError("Could not resolve the original Tesseract executable")
  wrapper=(
   "#!/data/data/com.termux/files/usr/bin/bash\n"
   "printf 'M7_F4_TESSERACT\\t%s\\t%s\\n' \"$(date +%s)\" \"$*\" >> \"+str(LOG)+\"\n"
   "sleep "+str(float(delay))+"\n"
   "exec "+shlex_quote(real)+" \"$@\"\n"
  )
  (BIN/"tesseract").write_text(wrapper,encoding="utf-8")
  os.chmod(BIN/"tesseract",0o700)
  env["PATH"]=str(BIN)+os.pathsep+env.get("PATH","")
 else:
  current=env.get("PATH","").split(os.pathsep)
  env["PATH"]=os.pathsep.join(x for x in current if x and os.path.realpath(x)!=str(BIN.resolve()))
 with open(LOG,"a") as log:
  subprocess.Popen(["bash",str(LAUNCHER)],cwd=str(WD),env=env,stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True,close_fds=True)
 end=time.monotonic()+120
 while time.monotonic()<end:
  ws=workers()
  if len(ws)>1: raise RuntimeError("Multiple OnePlus app.py processes appeared during launch")
  if len(ws)==1 and health():
   path_parts=ws[0]["path"].split(os.pathsep) if ws[0]["path"] else []
   has_shim=bool(path_parts and os.path.realpath(path_parts[0])==str(BIN.resolve()))
   if test_mode and path_parts and not has_shim: raise RuntimeError("OnePlus worker PATH does not contain the F4 Tesseract wrapper first")
   if not test_mode and has_shim: raise RuntimeError("Normal OnePlus worker unexpectedly retained the F4 Tesseract wrapper PATH")
   return {"status":"ready","node_id":NODE,"pid":ws[0]["pid"],"tesseract_wrapper_active":bool(test_mode),"process_path_verified":bool(has_shim) if path_parts else None,"tesseract_real_path":shutil.which("tesseract")}
  time.sleep(.3)
 raise TimeoutError("OnePlus worker did not become healthy within 120 seconds")

def shlex_quote(value):
 import shlex
 return shlex.quote(value)

def main():
 if len(sys.argv)<2 or sys.argv[1] not in ("prepare","restore"):
  raise RuntimeError("Usage: m7_f4_worker_control.py prepare|restore [delay_seconds]")
 action=sys.argv[1]
 delay=float(sys.argv[2]) if len(sys.argv)>2 else 8.0
 stop_worker()
 if action=="prepare":
  result=launch(True,delay)
 else:
  result=launch(False,0)
  try:
   import shutil as _shutil
   _shutil.rmtree(TEST_DIR)
  except OSError: pass
 print(json.dumps(result))
 return 0

if __name__=="__main__":
 try: sys.exit(main())
 except Exception as e:
  print(type(e).__name__+": "+str(e),file=sys.stderr); sys.exit(1)
'''


def utc_now():
    return datetime.now(timezone.utc)


def iso(value=None):
    value = value or utc_now()
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_time(value):
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def write_json(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def local_ip_for(remote_url):
    host = urlsplit(remote_url).hostname
    if not host:
        raise ValueError("Invalid upstream worker URL")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect((host, 80))
        return sock.getsockname()[0]
    finally:
        sock.close()


class ProxyState:
    def __init__(self, upstream_url):
        self.upstream_url = upstream_url.rstrip("/")
        self.captured = threading.Event()
        self.release = threading.Event()
        self.delivered = threading.Event()
        self.lock = threading.Lock()
        self.response = None
        self.capture_at = None
        self.delivered_at = None
        self.error = None
        self.delivery_error = None
        self.request_count = 0


class WorkerProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    @property
    def state(self):
        return self.server.proxy_state

    def _send(self, status, body, content_type="application/json"):
        body = body or b""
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
            self._send(404, b'{"error":"not_found"}')
            return
        try:
            response = requests.get(self.state.upstream_url + self.path, timeout=(3, 8))
            self._send(response.status_code, response.content, response.headers.get("Content-Type", "application/json"))
        except Exception as error:
            self._send(502, json.dumps({"error": "upstream_unavailable", "detail": str(error)}).encode())

    def do_POST(self):
        if self.path != "/execute":
            self._send(404, b'{"error":"not_found"}')
            return
        with self.state.lock:
            self.state.request_count += 1
            request_number = self.state.request_count
        if request_number != 1:
            self._send(409, b'{"error":"f4_proxy_supports_one_delayed_oneplus_execution"}')
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 20 * 1024 * 1024:
                self._send(413, b'{"error":"invalid_request_size"}')
                return
            body = self.rfile.read(length)
            headers = {
                "Content-Type": self.headers.get("Content-Type", "application/octet-stream"),
                "X-MeshBrain-Token": self.headers.get("X-MeshBrain-Token", ""),
            }
            upstream = requests.post(
                self.state.upstream_url + "/execute",
                data=body,
                headers=headers,
                timeout=(10, 90),
            )
            captured = {
                "status_code": upstream.status_code,
                "content_type": upstream.headers.get("Content-Type", "application/json"),
                "body": upstream.content,
                "body_sha256": hashlib.sha256(upstream.content).hexdigest(),
            }
            with self.state.lock:
                self.state.response = captured
                self.state.capture_at = utc_now()
            self.state.captured.set()
            if not self.state.release.wait(150):
                self._send(504, b'{"error":"f4_proxy_release_timeout"}')
                return
            try:
                self._send(captured["status_code"], captured["body"], captured["content_type"])
                with self.state.lock:
                    self.state.delivered_at = utc_now()
                self.state.delivered.set()
            except Exception as delivery_error:
                with self.state.lock:
                    self.state.delivery_error = type(delivery_error).__name__ + ": " + str(delivery_error)
                self.state.delivered.set()
                raise
        except Exception as error:
            with self.state.lock:
                self.state.error = type(error).__name__ + ": " + str(error)
            self.state.captured.set()
            self._send(502, json.dumps({"error": "f4_proxy_execution_failed", "detail": str(error)}).encode())


class F4Runner:
    def __init__(self, args):
        self.args = args
        self.root = Path(args.project_root).resolve()
        self.evidence = self.root / "runs" / "m7_evidence"
        self.db = self.root / "data" / "state" / "meshbrain.db"
        self.config_path = self.root / "meshbrain_config.json"
        self.scheduler_path = self.root / "runs" / "scheduler_state.json"
        self.scheduler_seed_path = self.root / "runs" / "scheduler_state.pre-m7-f2.json"
        self.workflow_path = self.root / "workflows" / "image_to_summary.json"
        self.image_path = self.root / "meshbrain_ocr_test.jpg"
        self.evidence.mkdir(parents=True, exist_ok=True)
        self.run_id = "F4-001"
        self.attempt_tag = utc_now().strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
        self.run_evidence = self.evidence / f"{self.run_id}_attempt_{self.attempt_tag}"
        self.run_evidence.mkdir(parents=True, exist_ok=False)
        self.report_path = self.run_evidence / f"{self.run_id}_report.json"
        self.log_path = self.run_evidence / f"{self.run_id}_console.log"
        self.old_response_path = self.run_evidence / f"{self.run_id}_old_response.json"
        self.config_original = self.config_path.read_bytes()
        self.scheduler_original = self.scheduler_path.read_bytes() if self.scheduler_path.exists() else None
        self.config = json.loads(self.config_original.decode("utf-8-sig"))
        self.api_token = self.config["cluster"]["api_token"]
        self.coordinator_url = args.coordinator_url.rstrip("/")
        self.upstream_url = args.oneplus_url.rstrip("/")
        self.proxy_host = args.proxy_host or local_ip_for(self.upstream_url)
        self.remote = ["ssh", "-p", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "u0_a387@10.105.162.98"]
        self.remote_wrapper_log_path = REMOTE_DIR + "/F4_tesseract_wrapper_" + self.attempt_tag + ".log"
        self.server = None
        self.server_thread = None
        self.proxy_state = ProxyState(self.upstream_url)
        self.heartbeat_stop = threading.Event()
        self.heartbeat_thread = None
        self.proxy_session_id = None
        self.proxy_incarnation = None
        self.proxy_incarnation_number = None
        self.proxy_registered = False
        self.oneplus_test_worker_started = False
        self.oneplus_restored = False
        self.engine = None
        self.engine_log_handle = None
        self.workflow_id = None
        self.started_at = utc_now()
        self.success = False
        self.test_lease_factor = None
        self.test_lease_min_seconds = None
        self.effective_tesseract_delay_seconds = float(args.tesseract_delay_seconds)
        self.lease_plan = None
        self.report = {
            "case": "F4",
            "run_id": self.run_id,
            "execution_attempt": self.attempt_tag,
            "evidence_directory": str(self.run_evidence),
            "previous_attempt_evidence_preserved": True,
            "status": "starting",
            "started_at": iso(self.started_at),
            "injection_mode": "OnePlus-only Tesseract execution delay; coordinator membership stays online; response held until Samsung retry is accepted",
            "lease_min_seconds_for_test": args.lease_seconds,
            "requested_oneplus_tesseract_delay_seconds": args.tesseract_delay_seconds,
        }

    def ssh(self, command, timeout=20):
        result = subprocess.run(self.remote + [command], text=True, capture_output=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError("OnePlus SSH failed: " + (result.stderr.strip() or result.stdout.strip()))
        return result.stdout.strip()

    def get_nodes(self):
        response = requests.get(self.coordinator_url + "/nodes", timeout=5)
        response.raise_for_status()
        nodes = response.json().get("nodes")
        if not isinstance(nodes, list):
            raise RuntimeError("Coordinator returned an invalid membership snapshot")
        return nodes

    def find_node(self, node_id):
        return next((x for x in self.get_nodes() if x.get("node_id") == node_id), None)

    def wait_node(self, node_id, predicate, description, timeout=90):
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
        raise TimeoutError("Timed out waiting for " + description + "; last node snapshot=" + repr(last))

    def active_engine_processes(self):
        ps_script = r"""
$ErrorActionPreference = 'Stop'
$engineProcesses = @(Get-CimInstance -ClassName Win32_Process | Where-Object {
    $_.CommandLine -and $_.CommandLine -match '(?i)meshbrain_workflow_engine\.py'
} | Select-Object ProcessId, ParentProcessId, CommandLine)
ConvertTo-Json -InputObject $engineProcesses -Compress -Depth 4
"""
        result = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", ps_script],
            text=True,
            capture_output=True,
            timeout=20,
        )
        if result.returncode != 0:
            raise RuntimeError("Could not inspect Windows workflow-engine processes: " + result.stderr.strip())
        output = result.stdout.strip()
        if not output:
            raise RuntimeError("Windows process inspection returned no result; refusing recovery")
        data = json.loads(output)
        if isinstance(data, dict):
            return [data]
        if isinstance(data, list):
            return data
        raise RuntimeError("Unexpected Windows process inspection result")

    def reconcile_orphaned_workflows(self):
        processes = self.active_engine_processes()
        if processes:
            raise RuntimeError("A workflow engine is already active; refusing to start F4: " + repr(processes))
        now = utc_now()
        now_text = iso(now)
        with sqlite3.connect(str(self.db), timeout=10) as connection:
            connection.row_factory = sqlite3.Row
            running = connection.execute("SELECT workflow_id, started_at FROM workflows WHERE status='running'").fetchall()
            candidates = []
            for workflow in running:
                wid = workflow["workflow_id"]
                age_seconds = (now - parse_time(workflow["started_at"])).total_seconds()
                if age_seconds < 60:
                    raise RuntimeError(
                        f"Workflow {wid} is only {age_seconds:.1f}s old; refusing to classify a recent workflow as orphaned"
                    )
                attempts = connection.execute(
                    """SELECT a.attempt_id, a.status, a.lease_expires_at, a.node_id
                       FROM attempts a JOIN stages s ON s.logical_task_id=a.logical_task_id
                       WHERE s.workflow_id=? AND a.status='dispatched'""", (wid,)
                ).fetchall()
                live = [dict(a) for a in attempts if parse_time(a["lease_expires_at"]) > now]
                if live:
                    raise RuntimeError(f"Workflow {wid} has unexpired attempts; refusing to recover: {live}")
                candidates.append({"workflow_id": wid, "started_at": workflow["started_at"], "attempts": [dict(a) for a in attempts]})
        if not candidates:
            return
        if self.active_engine_processes():
            raise RuntimeError("A workflow engine appeared during orphan recovery; refusing database mutation")
        backup = self.evidence / f"meshbrain_pre_f4_recovery_{now.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}.db"
        with sqlite3.connect(str(self.db), timeout=10) as source, sqlite3.connect(str(backup)) as destination:
            source.backup(destination)
        try:
            with sqlite3.connect(str(self.db), timeout=10) as connection:
                connection.execute("PRAGMA busy_timeout=30000")
                connection.execute("BEGIN IMMEDIATE")
                for item in candidates:
                    wid = item["workflow_id"]
                    remaining = connection.execute(
                        """SELECT attempt_id, lease_expires_at FROM attempts
                           WHERE status='dispatched' AND logical_task_id IN
                           (SELECT logical_task_id FROM stages WHERE workflow_id=?)""", (wid,)
                    ).fetchall()
                    if any(parse_time(row[1]) > utc_now() for row in remaining):
                        raise RuntimeError(f"Workflow {wid} acquired a live attempt during recovery")
                    connection.execute(
                        """UPDATE attempts SET status='expired', error_code='ORPHANED_ENGINE_EXIT',
                               finished_at=COALESCE(finished_at, ?)
                           WHERE status='dispatched' AND logical_task_id IN
                           (SELECT logical_task_id FROM stages WHERE workflow_id=?)""", (now_text, wid)
                    )
                    connection.execute("UPDATE stages SET status='failed' WHERE workflow_id=? AND status='running'", (wid,))
                    cur = connection.execute(
                        """UPDATE workflows SET status='failed', error='Recovered as orphaned before M7 F4',
                               finished_at=? WHERE workflow_id=? AND status='running'""", (now_text, wid)
                    )
                    if cur.rowcount != 1:
                        raise RuntimeError(f"Workflow {wid} changed during recovery")
                connection.commit()
        except Exception:
            try:
                backup.unlink()
            except OSError:
                pass
            raise
        record = {
            "recovered_at": now_text,
            "database_backup": str(backup),
            "workflows_marked_failed": [x["workflow_id"] for x in candidates],
            "reason": "No workflow engine process existed and all dispatched leases were expired.",
            "details": candidates,
        }
        path = self.evidence / f"F4_preflight_recovery_{now.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}.json"
        write_json(path, record)
        print("[F4] Recovered orphaned workflow records; evidence preserved.")
        print("[F4] Database backup:", backup)

    @staticmethod
    def p95(values):
        clean = sorted(float(value) for value in values if value is not None)
        if not clean:
            return None
        index = max(0, math.ceil(0.95 * len(clean)) - 1)
        return clean[index]

    def performance_profile(self, task_type, node_id):
        with sqlite3.connect(str(self.db), timeout=10) as connection:
            rows = connection.execute(
                """SELECT a.execution_ms, a.roundtrip_ms
                   FROM attempts a JOIN stages s ON s.logical_task_id=a.logical_task_id
                   WHERE s.task_type=? AND a.node_id=?
                     AND a.status IN ('completed','superseded')
                     AND a.execution_ms IS NOT NULL
                   ORDER BY a.finished_at DESC""",
                (task_type, node_id),
            ).fetchall()
        executions = [row[0] for row in rows if row[0] is not None]
        rtts = [row[1] for row in rows if row[1] is not None]
        return {
            "samples": len(executions),
            "execution_p95_ms": self.p95(executions),
            "roundtrip_p95_ms": self.p95(rtts),
        }

    def compute_lease_plan(self):
        resilience = dict(self.config.get("resilience", {}))
        fallback = dict(resilience.get("fallback_execution_seconds", {}))
        self.test_lease_factor = (
            float(resilience.get("lease_factor", 1.5))
            if self.args.lease_factor is None
            else float(self.args.lease_factor)
        )
        base_min = float(self.args.lease_seconds)
        lease_max = float(resilience.get("lease_max_seconds", 600.0))
        if self.test_lease_factor <= 0 or lease_max < base_min:
            raise RuntimeError("Invalid F4 lease-factor or lease maximum configuration")

        # Keep task-specific history-based lease estimation intact. Only OCR's fallback
        # is reduced to a conservative OnePlus OCR baseline because this test deliberately
        # delays its Tesseract subprocess. Per-worker histories remain authoritative when present.
        fallback_ocr = 1.5
        profiles = {
            "oneplus_ocr": self.performance_profile("ocr", "android-ocr-01"),
            "samsung_ocr": self.performance_profile("ocr", "android-ocr-02"),
            "windows_summarize": self.performance_profile("summarize", "windows-llm-01"),
        }

        def estimate(profile, fallback_seconds, floor):
            predicted = (profile["execution_p95_ms"] / 1000.0) if profile["execution_p95_ms"] is not None else float(fallback_seconds)
            rtt = (profile["roundtrip_p95_ms"] / 1000.0) if profile["roundtrip_p95_ms"] is not None else 0.0
            value = min(lease_max, max(floor, self.test_lease_factor * predicted + rtt))
            return value, predicted, rtt

        # Leave Samsung a measured P95 execution allowance plus 1.5 seconds,
        # with the requested floor as a lower bound. The same global floor is
        # applied by MeshBrain to all tasks, while history retains larger
        # leases for Windows summarization and any slower worker/task pair.
        _, samsung_predicted, samsung_rtt = estimate(
            profiles["samsung_ocr"], fallback_ocr, base_min
        )
        test_min = max(base_min, self.test_lease_factor * samsung_predicted + samsung_rtt + 1.5)
        if test_min > lease_max:
            raise RuntimeError(f"F4 calculated Samsung-safe lease floor {test_min:.2f}s exceeds configured max {lease_max:.2f}s")

        samsung_lease, _, _ = estimate(profiles["samsung_ocr"], fallback_ocr, test_min)
        oneplus_lease, oneplus_predicted, oneplus_rtt = estimate(
            profiles["oneplus_ocr"], fallback_ocr, test_min
        )
        windows_lease, windows_predicted, windows_rtt = estimate(
            profiles["windows_summarize"], fallback.get("summarize", 300.0), test_min
        )
        target_overrun_seconds = 2.5
        effective_delay = max(
            float(self.args.tesseract_delay_seconds),
            oneplus_lease + target_overrun_seconds - oneplus_predicted,
        )
        if effective_delay + 15.0 >= 60.0:
            raise RuntimeError(
                f"F4 would require a {effective_delay:.2f}s OnePlus Tesseract delay, too close to the worker's 60s OCR timeout. "
                "The historical OnePlus OCR lease estimate is unusually high; refusing an invalid experiment."
            )

        self.test_lease_min_seconds = test_min
        self.effective_tesseract_delay_seconds = effective_delay
        self.lease_plan = {
            "lease_factor": self.test_lease_factor,
            "lease_floor_seconds": test_min,
            "lease_max_seconds": lease_max,
            "oneplus_expected_lease_seconds": oneplus_lease,
            "samsung_expected_lease_seconds": samsung_lease,
            "windows_summarize_expected_lease_seconds": windows_lease,
            "oneplus_tesseract_delay_seconds": effective_delay,
            "target_oneplus_overrun_seconds": target_overrun_seconds,
            "profiles": profiles,
            "predictions_seconds": {
                "oneplus_ocr": {"execution_p95": oneplus_predicted, "roundtrip_p95": oneplus_rtt},
                "samsung_ocr": {"execution_p95": samsung_predicted, "roundtrip_p95": samsung_rtt},
                "windows_summarize": {"execution_p95": windows_predicted, "roundtrip_p95": windows_rtt},
            },
        }
        self.report["lease_plan"] = self.lease_plan
        self.report["oneplus_tesseract_delay_seconds"] = effective_delay
        print(
            f"[F4] Lease plan from existing DB history: floor={test_min:.2f}s, "
            f"OnePlus OCR lease≈{oneplus_lease:.2f}s, Samsung OCR lease≈{samsung_lease:.2f}s, "
            f"Windows summarize lease≈{windows_lease:.2f}s"
        )
        print(
            f"[F4] OnePlus Tesseract delay set to {effective_delay:.2f}s to target a "
            f"{target_overrun_seconds:.2f}s overrun while capturing the late response before Samsung wins"
        )

    def check_preconditions(self):
        required = [
            self.root / "meshbrain_workflow_engine.py",
            self.root / "meshbrain_resilience.py",
            self.root / "coordinator.py",
            self.config_path,
            self.workflow_path,
            self.image_path,
            self.db,
            self.scheduler_seed_path,
        ]
        missing = [str(x) for x in required if not x.is_file()]
        if missing:
            raise FileNotFoundError("Missing MeshBrain files: " + ", ".join(missing))
        seed = json.loads(self.scheduler_seed_path.read_text(encoding="utf-8"))
        if seed.get("ocr") != "windows-llm-01" or seed.get("summarize") != "android-ocr-01":
            raise RuntimeError("F4 scheduler seed must route initial OCR to OnePlus and summary to Windows")
        self.reconcile_orphaned_workflows()
        with sqlite3.connect(str(self.db), timeout=8) as connection:
            running = connection.execute("SELECT workflow_id FROM workflows WHERE status='running'").fetchall()
        if running:
            raise RuntimeError("Workflow rows remain running after orphan recovery: " + repr(running))
        self.compute_lease_plan()
        oneplus = requests.get(self.upstream_url + "/health", timeout=5)
        oneplus.raise_for_status()
        if oneplus.json().get("node_id") != "android-ocr-01":
            raise RuntimeError("OnePlus health endpoint returned the wrong node identity")
        capabilities = requests.get(self.upstream_url + "/capabilities", timeout=5)
        capabilities.raise_for_status()
        if "ocr" not in capabilities.json().get("tasks", []):
            raise RuntimeError("OnePlus does not advertise OCR")
        nodes = {x.get("node_id"): x for x in self.get_nodes()}
        for node_id, capability in (("android-ocr-01", "ocr"), ("android-ocr-02", "ocr"), ("windows-llm-01", "summarize")):
            node = nodes.get(node_id)
            if not node or node.get("status") != "online" or capability not in node.get("tasks", []):
                raise RuntimeError(f"Required worker {node_id} is not online with capability {capability}: {node}")
        print("[F4] Preflight passed: no active workflow; OnePlus, Samsung and Windows required capabilities are online")

    def upload_remote_helper(self):
        self.ssh("mkdir -p " + shlex.quote(REMOTE_DIR))
        local_path = self.run_evidence / "m7_f4_worker_control.py"
        local_path.write_text(REMOTE_HELPER_SOURCE, encoding="utf-8")
        upload = subprocess.run(
            ["scp", "-P", "8022", "-o", "BatchMode=yes", str(local_path), f"u0_a387@10.105.162.98:{REMOTE_HELPER}"],
            text=True,
            capture_output=True,
            timeout=30,
        )
        if upload.returncode:
            raise RuntimeError("Could not upload OnePlus F4 helper: " + upload.stderr.strip())

    def run_remote_helper(self, action, timeout=160):
        cmd = "M7_F4_RUN_TAG=" + shlex.quote(self.attempt_tag) + " python " + shlex.quote(REMOTE_HELPER) + " " + shlex.quote(action)
        if action == "prepare":
            cmd += " " + shlex.quote(str(self.effective_tesseract_delay_seconds))
        output = self.ssh(cmd, timeout=timeout)
        try:
            result = json.loads(output.splitlines()[-1])
        except Exception as error:
            raise RuntimeError("OnePlus F4 helper returned unexpected output: " + output[-1500:]) from error
        if result.get("status") != "ready":
            raise RuntimeError("OnePlus helper did not report ready: " + repr(result))
        return result

    def prepare_oneplus(self):
        self.upload_remote_helper()
        self.oneplus_test_worker_started = True
        result = self.run_remote_helper("prepare")
        if not result.get("tesseract_wrapper_active"):
            raise RuntimeError("OnePlus test worker started without the F4 Tesseract wrapper")
        self.report["oneplus_test_worker_pid"] = result.get("pid")
        self.report["oneplus_tesseract_real_path"] = result.get("tesseract_real_path")
        self.report["oneplus_process_path_verified"] = result.get("process_path_verified")
        node = self.wait_node(
            "android-ocr-01",
            lambda n: n.get("status") == "online" and n.get("base_url", "").rstrip("/") == self.upstream_url,
            "OnePlus test worker registration",
            45,
        )
        self.report["pre_proxy_incarnation"] = node.get("incarnation")
        print(f"[F4] OnePlus test worker ready (PID {result.get('pid')}); Tesseract delay shim active")

    def start_proxy(self):
        handler = type("F4ProxyHandler", (WorkerProxyHandler,), {})
        self.server = ThreadingHTTPServer((self.proxy_host, self.args.proxy_port), handler)
        self.server.daemon_threads = True
        self.server.proxy_state = self.proxy_state
        self.server_thread = threading.Thread(target=self.server.serve_forever, name="meshbrain-f4-proxy", daemon=True)
        self.server_thread.start()
        port = self.server.server_address[1]
        self.proxy_url = f"http://{self.proxy_host}:{port}"
        response = requests.get(self.proxy_url + "/capabilities", timeout=8)
        response.raise_for_status()
        if response.json().get("node_id") != "android-ocr-01":
            raise RuntimeError("F4 proxy did not correctly forward OnePlus capabilities")
        print(f"[F4] OnePlus execution proxy listening at {self.proxy_url}")

    def register_proxy_session(self):
        self.proxy_session_id = "m7-f4-proxy-" + os.urandom(12).hex()
        response = requests.post(
            self.coordinator_url + "/register",
            headers={"X-MeshBrain-Token": self.api_token},
            json={"node_id": "android-ocr-01", "base_url": self.proxy_url, "session_id": self.proxy_session_id},
            timeout=12,
        )
        if response.status_code != 200:
            raise RuntimeError(f"F4 proxy registration failed ({response.status_code}): {response.text[:1000]}")
        data = response.json()
        self.proxy_incarnation = data.get("incarnation")
        self.proxy_incarnation_number = data.get("incarnation_number")
        if not self.proxy_incarnation:
            raise RuntimeError("Coordinator omitted F4 proxy incarnation")
        self.proxy_registered = True
        self.send_heartbeat_once()
        self.heartbeat_thread = threading.Thread(target=self.heartbeat_loop, name="f4-membership-heartbeat", daemon=True)
        self.heartbeat_thread.start()
        self.wait_node(
            "android-ocr-01",
            lambda n: n.get("status") == "online" and n.get("incarnation") == self.proxy_incarnation and n.get("base_url", "").rstrip("/") == self.proxy_url,
            "F4 proxy incarnation to become online",
            15,
        )
        self.report["proxy_incarnation"] = self.proxy_incarnation
        self.report["proxy_incarnation_number"] = self.proxy_incarnation_number
        print(f"[F4] Proxy registered as OnePlus incarnation {self.proxy_incarnation_number}; membership heartbeats will remain active")

    def heartbeat_payload(self):
        response = requests.get(self.upstream_url + "/capabilities", timeout=5)
        response.raise_for_status()
        return {
            "node_id": "android-ocr-01",
            "metrics": {"metrics_sampled_at": time.time(), "m7_f4_test_heartbeat": True},
            "session_id": self.proxy_session_id,
            "incarnation": self.proxy_incarnation,
            "capabilities": response.json(),
        }

    def send_heartbeat_once(self):
        response = requests.post(
            self.coordinator_url + "/heartbeat",
            headers={"X-MeshBrain-Token": self.api_token},
            json=self.heartbeat_payload(),
            timeout=5,
        )
        if response.status_code != 200:
            raise RuntimeError(f"F4 proxy heartbeat rejected ({response.status_code}): {response.text[:500]}")

    def heartbeat_loop(self):
        while not self.heartbeat_stop.is_set():
            try:
                self.send_heartbeat_once()
            except Exception as error:
                print("[F4] Proxy membership heartbeat error:", str(error))
            self.heartbeat_stop.wait(self.args.heartbeat_interval)

    def configure_short_lease(self):
        updated = dict(self.config)
        resilience = dict(updated.get("resilience", {}))
        fallback = dict(resilience.get("fallback_execution_seconds", {}))
        original = {
            "lease_factor": resilience.get("lease_factor"),
            "lease_min_seconds": resilience.get("lease_min_seconds"),
            "lease_max_seconds": resilience.get("lease_max_seconds"),
            "fallback_execution_seconds": dict(fallback),
        }
        if self.test_lease_factor is None or self.test_lease_min_seconds is None:
            raise RuntimeError("F4 lease plan was not computed during preflight")
        resilience["lease_factor"] = self.test_lease_factor
        resilience["lease_min_seconds"] = self.test_lease_min_seconds
        resilience["lease_max_seconds"] = max(float(resilience.get("lease_max_seconds", 600.0)), self.test_lease_min_seconds)
        fallback["ocr"] = 1.5
        resilience["fallback_execution_seconds"] = fallback
        updated["resilience"] = resilience
        self.config_path.write_text(json.dumps(updated, indent=4), encoding="utf-8")
        self.report["original_lease_config"] = original
        self.report["test_lease_config"] = {
            "lease_factor": resilience["lease_factor"],
            "lease_min_seconds": resilience["lease_min_seconds"],
            "lease_max_seconds": resilience["lease_max_seconds"],
            "fallback_execution_seconds": resilience["fallback_execution_seconds"],
        }
        print(
            f"[F4] Temporary lease settings: floor={self.test_lease_min_seconds:.2f}s, "
            f"factor={self.test_lease_factor:.3f}; historical P95 retained for each worker/task"
        )

    def seed_scheduler(self):
        seed = json.loads(self.scheduler_seed_path.read_text(encoding="utf-8"))
        tmp = self.scheduler_path.with_suffix(".f4tmp")
        tmp.write_text(json.dumps(seed, indent=4), encoding="utf-8")
        tmp.replace(self.scheduler_path)

    def launch_workflow(self):
        cmd = [
            sys.executable, "-u", "meshbrain_workflow_engine.py",
            "--workflow", "workflows/image_to_summary.json",
            "--image", "meshbrain_ocr_test.jpg",
            "--scheduler", "round-robin", "--resilient",
        ]
        self.engine_log_handle = self.log_path.open("w", encoding="utf-8")
        self.engine = subprocess.Popen(cmd, cwd=self.root, stdout=self.engine_log_handle, stderr=subprocess.STDOUT, text=True, bufsize=1)
        print("[F4] Launched resilient image_to_summary workflow")
        end = time.monotonic() + 45
        while time.monotonic() < end:
            with sqlite3.connect(str(self.db), timeout=5) as connection:
                rows = connection.execute(
                    "SELECT workflow_id FROM workflows WHERE status='running' AND started_at >= ? ORDER BY started_at DESC",
                    (self.started_at.isoformat(),),
                ).fetchall()
            if len(rows) == 1:
                self.workflow_id = rows[0][0]
                self.report["workflow_id"] = self.workflow_id
                print("[F4] Workflow identified from SQLite:", self.workflow_id)
                return
            if len(rows) > 1:
                raise RuntimeError("Multiple new running workflows appeared: " + repr(rows))
            if self.engine.poll() is not None:
                tail = self.log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
                raise RuntimeError("Workflow engine exited before creating a running workflow row. Tail:\n" + tail)
            time.sleep(0.1)
        raise TimeoutError("Workflow was not created in SQLite within 45 seconds")

    def snapshot(self):
        with sqlite3.connect(str(self.db), timeout=10) as connection:
            connection.row_factory = sqlite3.Row
            workflow = connection.execute("SELECT * FROM workflows WHERE workflow_id=?", (self.workflow_id,)).fetchone()
            if workflow is None:
                return None
            stages = {row["stage_id"]: dict(row) for row in connection.execute("SELECT * FROM stages WHERE workflow_id=?", (self.workflow_id,)).fetchall()}
            attempts = {}
            for stage in stages.values():
                attempts[stage["stage_id"]] = [dict(row) for row in connection.execute(
                    "SELECT * FROM attempts WHERE logical_task_id=? ORDER BY attempt_no", (stage["logical_task_id"],)
                ).fetchall()]
            return {"workflow": dict(workflow), "stages": stages, "attempts": attempts}

    def wait_attempts(self):
        deadline = time.monotonic() + self.args.retry_timeout
        old = None
        retry = None
        while time.monotonic() < deadline:
            snap = self.snapshot()
            if snap:
                attempts = snap["attempts"].get("extract_text", [])
                old = next((a for a in attempts if a["attempt_no"] == 1), None)
                retry = next((a for a in attempts if a["attempt_no"] == 2), None)
                if old and old["status"] == "expired" and old["error_code"] == "LEASE_EXPIRED" and retry:
                    self.report["first_attempt_lease_expires_at"] = old["lease_expires_at"]
                    self.report["first_attempt_expired_at"] = old["finished_at"]
                    self.report["replacement_attempt_id"] = retry["attempt_id"]
                    self.report["replacement_worker"] = retry["node_id"]
                    if retry["node_id"] != "android-ocr-02":
                        raise RuntimeError("Expected Samsung to receive retry; got " + str(retry["node_id"]))
                    if retry["status"] == "completed" and retry["accepted"] == 1:
                        self.report["replacement_attempt_accepted_at"] = retry["finished_at"]
                        print("[F4] Lease expired on OnePlus; Samsung replacement completed and was accepted")
                        return old, retry
            if self.engine and self.engine.poll() is not None:
                tail = self.log_path.read_text(encoding="utf-8", errors="replace")[-3000:]
                raise RuntimeError("Workflow engine exited before Samsung retry was accepted. Tail:\n" + tail)
            time.sleep(0.05)
        raise TimeoutError("Samsung replacement did not complete and become the accepted OCR result")

    def wait_proxy_capture(self):
        deadline = time.monotonic() + self.args.capture_timeout
        while time.monotonic() < deadline:
            if self.proxy_state.captured.wait(0.1):
                if self.proxy_state.error:
                    raise RuntimeError("OnePlus proxy failed: " + self.proxy_state.error)
                captured = self.proxy_state.response
                if not captured or captured["status_code"] != 200:
                    raise RuntimeError("OnePlus did not return HTTP 200: " + repr(captured and captured["status_code"]))
                try:
                    body = json.loads(captured["body"].decode("utf-8"))
                except Exception as error:
                    raise RuntimeError("OnePlus captured response was not valid JSON") from error
                if body.get("status") != "completed" or body.get("node_id") != "android-ocr-01" or body.get("task_type") != "ocr":
                    raise RuntimeError("Captured OnePlus OCR response violates the worker result contract")
                metrics = body.get("metrics", {})
                execution_ms = metrics.get("execution_time_ms")
                engine_execution_ms = metrics.get("engine_execution_time_ms")
                if not isinstance(execution_ms, (int, float)) or not isinstance(engine_execution_ms, (int, float)):
                    raise RuntimeError("OnePlus response did not include numeric execution metrics")
                self.report["oneplus_response_captured_at"] = iso(self.proxy_state.capture_at)
                self.report["oneplus_execution_time_ms"] = float(execution_ms)
                self.report["oneplus_tesseract_engine_time_ms"] = float(engine_execution_ms)
                self.report["oneplus_response_sha256"] = captured["body_sha256"]
                write_json(self.old_response_path, {
                    "http_status": captured["status_code"],
                    "body_sha256": captured["body_sha256"],
                    "response": body,
                })
                print(f"[F4] OnePlus returned after {execution_ms:.1f}ms worker execution; proxy is holding the completed response")
                return body
            if self.engine and self.engine.poll() is not None:
                raise RuntimeError("Workflow engine exited before the delayed OnePlus response was captured")
        raise TimeoutError("Timed out waiting for the OnePlus delayed OCR response")

    def release_old_response(self):
        if not self.proxy_state.captured.is_set():
            raise RuntimeError("Cannot release OnePlus response before proxy capture")
        snap = self.snapshot()
        ocr_attempts = snap["attempts"].get("extract_text", []) if snap else []
        retry = next((a for a in ocr_attempts if a["attempt_no"] == 2), None)
        if not retry or retry["status"] != "completed" or retry["accepted"] != 1:
            raise RuntimeError("Refusing to release the old OnePlus result before Samsung wins")
        if self.proxy_state.capture_at is None or parse_time(self.proxy_state.capture_at) >= parse_time(retry["finished_at"]):
            raise RuntimeError(
                "OnePlus response was not captured before Samsung's replacement committed; "
                "refusing to deliver a late result after the workflow may have advanced"
            )
        current = self.find_node("android-ocr-01")
        if not current or current.get("status") != "online" or current.get("incarnation") != self.proxy_incarnation:
            raise RuntimeError("OnePlus proxy membership changed during F4; this would confound lease-only testing")
        self.proxy_state.release.set()
        self.report["late_oneplus_response_released_at"] = iso()
        print("[F4] Releasing the late OnePlus response only after Samsung's accepted result is durable")
        if not self.proxy_state.delivered.wait(15):
            raise TimeoutError("Proxy did not complete forwarding the late OnePlus response")
        if self.proxy_state.delivery_error:
            raise RuntimeError("Could not forward late OnePlus response: " + self.proxy_state.delivery_error)
        self.report["late_oneplus_response_delivered_at"] = iso(self.proxy_state.delivered_at)
        self.report["late_response_delivered_to_engine"] = True
        print("[F4] Proxy confirms late OnePlus HTTP response was delivered to the workflow engine")

    def wait_superseded(self):
        deadline = time.monotonic() + self.args.stale_result_timeout
        while time.monotonic() < deadline:
            snap = self.snapshot()
            if snap:
                attempts = snap["attempts"].get("extract_text", [])
                old = next((a for a in attempts if a["attempt_no"] == 1), None)
                retry = next((a for a in attempts if a["attempt_no"] == 2), None)
                if old and old["status"] == "superseded" and old["accepted"] == 0 and old["error_code"] == "LEASE_EXPIRED":
                    self.report["old_attempt_superseded_at"] = iso()
                    self.report["old_attempt_consistency"] = old.get("consistency")
                    print("[F4] Late OnePlus result processed as superseded; accepted=0")
                    return old, retry
            if self.engine and self.engine.poll() is not None:
                snap = self.snapshot()
                if snap:
                    attempts = snap["attempts"].get("extract_text", [])
                    old = next((a for a in attempts if a["attempt_no"] == 1), None)
                    if old and old["status"] == "superseded" and old["accepted"] == 0:
                        return old, next((a for a in attempts if a["attempt_no"] == 2), None)
                break
            time.sleep(0.05)
        raise TimeoutError("Late OnePlus result did not become superseded/accepted=0")

    def wait_workflow_complete(self):
        deadline = time.monotonic() + self.args.workflow_timeout
        while time.monotonic() < deadline:
            snap = self.snapshot()
            if snap and snap["workflow"]["status"] in ("completed", "failed"):
                if snap["workflow"]["status"] != "completed":
                    raise RuntimeError("Workflow failed after F4 response release: " + str(snap["workflow"].get("error")))
                return snap
            if self.engine and self.engine.poll() is not None and snap and snap["workflow"]["status"] != "completed":
                break
            time.sleep(0.1)
        raise TimeoutError("Workflow did not complete within the expected time")

    def validate_final(self, old_attempt, retry_attempt, snap):
        if self.engine:
            exit_code = self.engine.wait(timeout=self.args.workflow_timeout)
        else:
            exit_code = 1
        if self.engine_log_handle:
            self.engine_log_handle.flush()
            self.engine_log_handle.close()
            self.engine_log_handle = None
        if exit_code != 0:
            tail = self.log_path.read_text(encoding="utf-8", errors="replace")[-5000:]
            raise RuntimeError(f"Workflow engine exited with code {exit_code}. Tail:\n{tail}")

        workflow = snap["workflow"]
        ocr_stage = snap["stages"].get("extract_text")
        summary_stage = snap["stages"].get("summarize_text")
        ocr_attempts = snap["attempts"].get("extract_text", [])
        summary_attempts = snap["attempts"].get("summarize_text", [])
        if workflow["status"] != "completed" or not ocr_stage or ocr_stage["status"] != "completed" or not summary_stage or summary_stage["status"] != "completed":
            raise RuntimeError("Workflow/stage terminal states are not completed")
        if len(ocr_attempts) != 2:
            raise RuntimeError(f"Expected exactly two OCR attempts; found {len(ocr_attempts)}")
        first, second = ocr_attempts
        if not (
            first["node_id"] == "android-ocr-01"
            and first["node_incarnation"] == self.proxy_incarnation
            and first["status"] == "superseded"
            and first["error_code"] == "LEASE_EXPIRED"
            and first["accepted"] == 0
            and second["node_id"] == "android-ocr-02"
            and second["status"] == "completed"
            and second["accepted"] == 1
            and ocr_stage["winning_attempt_id"] == second["attempt_id"]
        ):
            raise RuntimeError("F4 late-result fencing evidence does not match the expected attempt state")
        if not summary_attempts or len(summary_attempts) != 1 or summary_attempts[0]["node_id"] != "windows-llm-01" or summary_attempts[0]["accepted"] != 1 or summary_attempts[0]["status"] != "completed":
            raise RuntimeError("Expected exactly one accepted Windows summarization attempt")
        if not self.proxy_state.delivered.is_set() or self.proxy_state.delivery_error:
            raise RuntimeError("Late OnePlus response delivery was not confirmed")
        if old_attempt["accepted"] != 0 or retry_attempt["accepted"] != 1:
            raise RuntimeError("Attempt acceptance invariant failed")

        captured = self.proxy_state.response
        response_body = json.loads(captured["body"].decode("utf-8"))
        reported_execution_ms = float(response_body["metrics"]["execution_time_ms"])
        engine_execution_ms = float(response_body["metrics"]["engine_execution_time_ms"])
        persisted_execution_ms = float(first["execution_ms"] or 0.0)
        if abs(persisted_execution_ms - reported_execution_ms) > 5.0:
            raise RuntimeError(
                f"Worker response execution metric ({reported_execution_ms:.1f}ms) does not match "
                f"the persisted attempt metric ({persisted_execution_ms:.1f}ms)"
            )
        wrapper_log = self.ssh(
            "grep '^M7_F4_TESSERACT' " + shlex.quote(self.remote_wrapper_log_path),
            timeout=12,
        )
        wrapper_lines = [line for line in wrapper_log.splitlines() if line.startswith("M7_F4_TESSERACT")]
        if len(wrapper_lines) != 1:
            raise RuntimeError(f"Expected exactly one OnePlus Tesseract shim invocation; found {len(wrapper_lines)}")
        self.report["oneplus_tesseract_wrapper_invocation"] = wrapper_lines[0]
        self.report["oneplus_tesseract_wrapper_log"] = self.remote_wrapper_log_path
        lease_seconds = (parse_time(first["lease_expires_at"]) - parse_time(first["dispatched_at"])).total_seconds()
        retry_lease_seconds = (parse_time(second["lease_expires_at"]) - parse_time(second["dispatched_at"])).total_seconds()
        replacement_execution_ms = float(second["execution_ms"] or 0.0)
        if replacement_execution_ms >= retry_lease_seconds * 1000:
            raise RuntimeError(
                f"Samsung replacement did not finish inside its own lease: "
                f"execution={replacement_execution_ms:.1f}ms, lease={retry_lease_seconds:.3f}s"
            )
        overrun_ms = reported_execution_ms - lease_seconds * 1000
        if reported_execution_ms <= lease_seconds * 1000 + 500 or engine_execution_ms <= lease_seconds * 1000 + 500:
            raise RuntimeError(
                f"The real OnePlus execution did not exceed its lease: worker={reported_execution_ms:.1f}ms, "
                f"tesseract={engine_execution_ms:.1f}ms, lease={lease_seconds:.3f}s"
            )
        if parse_time(self.proxy_state.delivered_at) <= parse_time(retry_attempt["finished_at"]):
            raise RuntimeError("Late OnePlus response was delivered before Samsung's accepted completion")

        current = self.find_node("android-ocr-01")
        if not current or current.get("status") != "online" or current.get("incarnation") != self.proxy_incarnation:
            raise RuntimeError("OnePlus membership did not remain online under the same F4 incarnation")
        self.report.update({
            "status": "PASS",
            "workflow_status": workflow["status"],
            "workflow_finished_at": workflow.get("finished_at"),
            "first_attempt_id": first["attempt_id"],
            "first_attempt_node": first["node_id"],
            "first_attempt_incarnation": first["node_incarnation"],
            "first_attempt_status_after_late_response": first["status"],
            "first_attempt_error_code": first["error_code"],
            "first_attempt_accepted": first["accepted"],
            "first_attempt_dispatched_at": first["dispatched_at"],
            "first_attempt_lease_expires_at": first["lease_expires_at"],
            "first_attempt_finished_at": first["finished_at"],
            "first_attempt_lease_seconds": round(lease_seconds, 4),
            "oneplus_worker_execution_ms": round(reported_execution_ms, 2),
            "oneplus_persisted_execution_ms": round(persisted_execution_ms, 2),
            "oneplus_tesseract_execution_ms": round(engine_execution_ms, 2),
            "oneplus_execution_over_lease_ms": round(overrun_ms, 2),
            "replacement_attempt_id": second["attempt_id"],
            "replacement_worker": second["node_id"],
            "replacement_attempt_status": second["status"],
            "replacement_attempt_accepted": second["accepted"],
            "replacement_attempt_dispatched_at": second["dispatched_at"],
            "replacement_attempt_finished_at": second["finished_at"],
            "replacement_lease_seconds": round(retry_lease_seconds, 4),
            "replacement_worker_execution_ms": round(replacement_execution_ms, 2),
            "winning_ocr_attempt_id": ocr_stage["winning_attempt_id"],
            "old_attempt_consistency": first.get("consistency"),
            "late_response_sha256": captured["body_sha256"],
            "late_response_delivered_at": iso(self.proxy_state.delivered_at),
            "late_response_delivered_after_replacement_ms": round((parse_time(self.proxy_state.delivered_at) - parse_time(second["finished_at"])).total_seconds() * 1000, 2),
            "summary_worker": summary_attempts[0]["node_id"],
            "summary_accepted": summary_attempts[0]["accepted"],
            "proxy_membership_incarnation": self.proxy_incarnation,
            "membership_remained_online": True,
            "finished_at": iso(),
        })
        self.success = True
        write_json(self.report_path, self.report)
        print("\n[M7] F4-001 PASS — OnePlus execution exceeded its lease; Samsung won; late OnePlus result was superseded and rejected.")
        print("Evidence:", self.run_evidence)

    def restore_oneplus(self):
        if not self.oneplus_test_worker_started or self.oneplus_restored:
            return
        print("[F4] Restoring OnePlus to its normal worker launcher (without the Tesseract delay shim)...")
        result = self.run_remote_helper("restore", timeout=160)
        self.oneplus_restored = True
        self.report["oneplus_normal_worker_pid"] = result.get("pid")
        node = self.wait_node(
            "android-ocr-01",
            lambda n: n.get("status") == "online" and n.get("base_url", "").rstrip("/") == self.upstream_url and n.get("incarnation") != self.proxy_incarnation,
            "normal OnePlus worker to re-register",
            45,
        )
        self.report["normal_oneplus_incarnation_after_restore"] = node.get("incarnation_number")
        print(f"[F4] OnePlus restored and online as incarnation {node.get('incarnation_number')}")

    def restore(self):
        # If the expected winner has not committed, terminate the engine before releasing a held
        # response; otherwise an expired first attempt could still win an incomplete stage.
        if not self.success and self.engine and self.engine.poll() is None:
            self.engine.terminate()
            try:
                self.engine.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.engine.kill()
                self.engine.wait(timeout=5)
        if self.proxy_state and not self.success:
            self.proxy_state.release.set()
        self.heartbeat_stop.set()
        if self.heartbeat_thread and self.heartbeat_thread.is_alive():
            self.heartbeat_thread.join(timeout=3)
        if self.oneplus_test_worker_started:
            try:
                self.restore_oneplus()
            except Exception as error:
                print("[F4] WARNING: Could not automatically restore normal OnePlus worker:", error, file=sys.stderr)
                print("[F4] Keep the Tesseract test shim inactive; OnePlus may need the existing launcher restarted.", file=sys.stderr)
        if self.server:
            self.server.shutdown()
            self.server.server_close()
            if self.server_thread:
                self.server_thread.join(timeout=2)
        self.config_path.write_bytes(self.config_original)
        if self.scheduler_original is None:
            try:
                self.scheduler_path.unlink()
            except FileNotFoundError:
                pass
        else:
            self.scheduler_path.write_bytes(self.scheduler_original)
        if self.engine_log_handle:
            try:
                self.engine_log_handle.flush()
                self.engine_log_handle.close()
            except Exception:
                pass
            self.engine_log_handle = None
        self.report["configuration_restored"] = True
        self.report["scheduler_state_restored"] = True
        self.report["oneplus_normal_worker_restored"] = self.oneplus_restored if self.oneplus_test_worker_started else None
        self.report["cleanup_finished_at"] = iso()
        try:
            write_json(self.report_path, self.report)
        except Exception as error:
            print("[F4] Could not update final cleanup report:", error, file=sys.stderr)
        print("[F4] Original MeshBrain config and scheduler state restored.")

    def run(self):
        try:
            self.check_preconditions()
            self.prepare_oneplus()
            self.start_proxy()
            self.register_proxy_session()
            self.configure_short_lease()
            self.seed_scheduler()
            self.launch_workflow()
            self.wait_proxy_capture()
            old, retry = self.wait_attempts()
            self.release_old_response()
            old, retry = self.wait_superseded()
            snap = self.wait_workflow_complete()
            self.validate_final(old, retry, snap)
        except Exception as error:
            self.report["status"] = "FAILED"
            self.report["failure"] = type(error).__name__ + ": " + str(error)
            self.report["failed_at"] = iso()
            try:
                write_json(self.report_path, self.report)
            except Exception as report_error:
                print("[F4] Could not write failure report:", report_error, file=sys.stderr)
            raise
        finally:
            self.restore()


def main():
    parser = argparse.ArgumentParser(description="M7 F4 short-lease expiry, replacement winner, and late-result suppression test.")
    parser.add_argument("--project-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--coordinator-url", default="http://127.0.0.1:8000")
    parser.add_argument("--oneplus-url", default="http://10.105.162.98:5001")
    parser.add_argument("--proxy-host", default=None)
    parser.add_argument("--proxy-port", type=int, default=0)
    parser.add_argument("--heartbeat-interval", type=float, default=4.0)
    parser.add_argument("--lease-seconds", type=float, default=6.0)
    parser.add_argument("--lease-factor", type=float, default=None)
    parser.add_argument("--tesseract-delay-seconds", type=float, default=0.25)
    parser.add_argument("--capture-timeout", type=int, default=60)
    parser.add_argument("--retry-timeout", type=int, default=75)
    parser.add_argument("--stale-result-timeout", type=int, default=15)
    parser.add_argument("--workflow-timeout", type=int, default=45)
    args = parser.parse_args()
    if (
        args.heartbeat_interval <= 0
        or args.lease_seconds <= 0
        or args.tesseract_delay_seconds <= 0
        or (args.lease_factor is not None and args.lease_factor <= 0)
    ):
        parser.error("heartbeat interval, lease seconds, Tesseract delay, and any explicit lease factor must be positive")
    runner = F4Runner(args)
    try:
        runner.run()
    except KeyboardInterrupt:
        print("M7 F4 interrupted; restoring OnePlus and original configuration.", file=sys.stderr)
        runner.restore()
        return 130
    except Exception as error:
        print("M7 F4 stopped:", type(error).__name__, str(error), file=sys.stderr)
        print("No PASS will be recorded unless the real OnePlus execution exceeds its lease and its late result is rejected.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
