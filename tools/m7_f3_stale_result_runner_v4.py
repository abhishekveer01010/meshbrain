import argparse
import json
import os
import re
import shlex
import socket
import sqlite3
import statistics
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
REMOTE_RESTART_SCRIPT = REMOTE_DIR + "/m7_f3_restart_worker.py"
REMOTE_RESTART_SOURCE = r'''import os,sys,json,time,signal,subprocess,urllib.request
from pathlib import Path
HOME=Path.home(); WD=(HOME/"meshbrain_worker").resolve(); LAUNCHER=HOME/".mb_SSHD_OnePlus_app.py.sh"
LOG=WD/"m7_evidence"/"m7_f3_restart.log"; HEALTH="http://127.0.0.1:5001/health"; NODE="android-ocr-01"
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
  pid=ws[0]["pid"]
  os.kill(pid,signal.SIGTERM)
  end=time.monotonic()+8
  while time.monotonic()<end and any(x["pid"]==pid for x in workers()): time.sleep(.1)
  if any(x["pid"]==pid for x in workers()):
   os.kill(pid,signal.SIGKILL)
   time.sleep(.5)
 if workers(): raise RuntimeError("Old OnePlus worker process did not exit")
 if not LAUNCHER.is_file(): raise RuntimeError("Existing OnePlus launcher is missing")
 LOG.parent.mkdir(parents=True,exist_ok=True)
 with open(LOG,"a") as log:
  subprocess.Popen(["bash",str(LAUNCHER)],cwd=str(WD),stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True,close_fds=True)
 end=time.monotonic()+120
 while time.monotonic()<end:
  ws=workers()
  if len(ws)>1: raise RuntimeError("Multiple OnePlus app.py processes appeared during restart")
  if len(ws)==1 and health():
   print(json.dumps({"status":"ready","node_id":NODE,"pid":ws[0]["pid"]}))
   return 0
  time.sleep(.3)
 raise TimeoutError("OnePlus worker did not become healthy within 120 seconds")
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


def write_json(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    temp.replace(path)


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
        self.lock = threading.Lock()
        self.response = None
        self.capture_at = None
        self.error = None
        self.delivered = threading.Event()
        self.delivered_at = None
        self.delivery_error = None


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
        if self.path not in ("/capabilities", "/health"):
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
        if self.state.captured.is_set():
            self._send(409, b'{"error":"only_one_f3_execution_is_supported"}')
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
                timeout=(10, 120),
            )
            captured = {
                "status_code": upstream.status_code,
                "content_type": upstream.headers.get("Content-Type", "application/json"),
                "body": upstream.content,
                "body_sha256": __import__("hashlib").sha256(upstream.content).hexdigest(),
            }
            with self.state.lock:
                self.state.response = captured
                self.state.capture_at = utc_now()
            self.state.captured.set()
            if not self.state.release.wait(150):
                self._send(504, b'{"error":"f3_proxy_release_timeout"}')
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
            self._send(502, json.dumps({"error": "proxy_execution_failed", "detail": str(error)}).encode())


class F3Runner:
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
        self.run_id = "F3-001"
        self.attempt_tag = utc_now().strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
        self.run_evidence = self.evidence / f"{self.run_id}_attempt_{self.attempt_tag}"
        self.run_evidence.mkdir(parents=True, exist_ok=False)
        self.config_original = self.config_path.read_bytes()
        self.scheduler_original = self.scheduler_path.read_bytes() if self.scheduler_path.exists() else None
        self.config = json.loads(self.config_original.decode("utf-8-sig"))
        self.api_token = self.config["cluster"]["api_token"]
        self.coordinator_url = args.coordinator_url.rstrip("/")
        self.upstream_url = args.oneplus_url.rstrip("/")
        self.proxy_host = args.proxy_host or local_ip_for(self.upstream_url)
        self.remote = ["ssh", "-p", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "u0_a387@10.105.162.98"]
        self.server = None
        self.server_thread = None
        self.proxy_state = ProxyState(self.upstream_url)
        self.heartbeat_stop = threading.Event()
        self.heartbeat_thread = None
        self.proxy_session_id = None
        self.proxy_incarnation = None
        self.proxy_incarnation_number = None
        self.return_incarnation = None
        self.return_incarnation_number = None
        self.registered_proxy = False
        self.worker_restarted = False
        self.engine = None
        self.engine_log_handle = None
        self.engine_log_path = self.run_evidence / f"{self.run_id}_console.log"
        self.workflow_id = None
        self.start_at = utc_now()
        self.report = {
            "case": "F3",
            "run_id": self.run_id,
            "execution_attempt": self.attempt_tag,
            "evidence_directory": str(self.run_evidence),
            "previous_attempt_evidence_preserved": True,
            "status": "starting",
            "started_at": iso(self.start_at),
            "injection_mode": "coordinator-visible heartbeat loss; OnePlus Wi-Fi remains enabled; local proxy buffers the completed old response until after rejoin",
        }

    def ssh(self, command, timeout=15):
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

    def find_node(self):
        return next((x for x in self.get_nodes() if x.get("node_id") == "android-ocr-01"), None)

    def wait_node(self, predicate, description, timeout=90):
        end = time.monotonic() + timeout
        last = None
        while time.monotonic() < end:
            try:
                last = self.find_node()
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
            raise RuntimeError("Could not safely inspect Windows workflow-engine processes: " + result.stderr.strip())
        output = result.stdout.strip()
        if not output:
            raise RuntimeError("Windows process inspection returned no result; refusing stale-workflow recovery")
        try:
            data = json.loads(output)
        except json.JSONDecodeError as error:
            raise RuntimeError("Windows process inspection returned invalid JSON: " + output[:500]) from error
        if isinstance(data, dict):
            return [data]
        if isinstance(data, list):
            return data
        raise RuntimeError("Windows process inspection returned an unexpected data type")

    @staticmethod
    def parse_db_time(value):
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    def reconcile_orphaned_workflows(self):
        processes = self.active_engine_processes()
        if processes:
            raise RuntimeError("A MeshBrain workflow engine process is active; refusing to recover database records: " + repr(processes))

        now = utc_now()
        now_text = iso(now)
        with sqlite3.connect(str(self.db), timeout=10) as connection:
            connection.row_factory = sqlite3.Row
            running = connection.execute(
                "SELECT workflow_id, started_at FROM workflows WHERE status='running'"
            ).fetchall()
            if not running:
                return

            candidates = []
            for workflow in running:
                workflow_id = workflow["workflow_id"]
                started_at = self.parse_db_time(workflow["started_at"])
                age_seconds = (now - started_at).total_seconds()
                attempts = connection.execute(
                    """SELECT a.attempt_id, a.status, a.lease_expires_at, a.node_id
                       FROM attempts a JOIN stages s ON s.logical_task_id=a.logical_task_id
                       WHERE s.workflow_id=? AND a.status='dispatched'""",
                    (workflow_id,),
                ).fetchall()
                live_attempts = []
                for attempt in attempts:
                    lease_expiry = self.parse_db_time(attempt["lease_expires_at"])
                    if lease_expiry > now:
                        live_attempts.append({
                            "attempt_id": attempt["attempt_id"],
                            "node_id": attempt["node_id"],
                            "lease_expires_at": attempt["lease_expires_at"],
                        })
                if live_attempts:
                    raise RuntimeError(
                        f"Workflow {workflow_id} still has unexpired dispatched attempts; refusing recovery: {live_attempts}"
                    )
                candidates.append({
                    "workflow_id": workflow_id,
                    "started_at": workflow["started_at"],
                    "age_seconds": round(age_seconds, 2),
                    "expired_dispatched_attempts": [dict(x) for x in attempts],
                })

        # Recheck immediately before the database mutation to avoid racing a newly launched engine.
        processes = self.active_engine_processes()
        if processes:
            raise RuntimeError("A workflow engine appeared during orphan verification; refusing database recovery: " + repr(processes))

        backup_path = self.evidence / f"meshbrain_pre_f3_recovery_{now.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}.db"
        with sqlite3.connect(str(self.db), timeout=10) as source, sqlite3.connect(str(backup_path)) as backup:
            source.backup(backup)

        recovered = []
        try:
            with sqlite3.connect(str(self.db), timeout=10) as connection:
                connection.execute("PRAGMA busy_timeout=30000")
                connection.execute("BEGIN IMMEDIATE")
                for candidate in candidates:
                    workflow_id = candidate["workflow_id"]
                    active = connection.execute(
                        """SELECT a.attempt_id, a.lease_expires_at
                           FROM attempts a JOIN stages s ON s.logical_task_id=a.logical_task_id
                           WHERE s.workflow_id=? AND a.status='dispatched'""",
                        (workflow_id,),
                    ).fetchall()
                    still_live = [
                        {"attempt_id": row[0], "lease_expires_at": row[1]}
                        for row in active
                        if self.parse_db_time(row[1]) > utc_now()
                    ]
                    if still_live:
                        raise RuntimeError(
                            f"Workflow {workflow_id} acquired an unexpired attempt during recovery; transaction aborted: {still_live}"
                        )
                    connection.execute(
                        """UPDATE attempts SET status='expired', error_code='ORPHANED_ENGINE_EXIT',
                               finished_at=COALESCE(finished_at, ?)
                           WHERE status='dispatched' AND logical_task_id IN
                               (SELECT logical_task_id FROM stages WHERE workflow_id=?)""",
                        (now_text, workflow_id),
                    )
                    connection.execute(
                        "UPDATE stages SET status='failed' WHERE workflow_id=? AND status='running'",
                        (workflow_id,),
                    )
                    cursor = connection.execute(
                        """UPDATE workflows SET status='failed',
                               error='Recovered as orphaned before M7 F3: no engine process and no unexpired attempt',
                               finished_at=?
                           WHERE workflow_id=? AND status='running'""",
                        (now_text, workflow_id),
                    )
                    if cursor.rowcount != 1:
                        raise RuntimeError(f"Workflow {workflow_id} changed during recovery; transaction aborted")
                    recovered.append(workflow_id)
                connection.commit()
        except Exception:
            try:
                backup_path.unlink()
            except OSError:
                pass
            raise

        recovery_record = {
            "recovered_at": now_text,
            "reason": "No Windows workflow-engine process was found and each running workflow had no unexpired dispatched attempt. A recent timestamp alone is not treated as evidence of a live engine.",
            "database_backup": str(backup_path),
            "workflows_marked_failed": recovered,
            "details": candidates,
        }
        record_path = self.evidence / f"F3_preflight_orphan_recovery_{now.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}.json"
        write_json(record_path, recovery_record)
        print("[F3] Reconciled stale workflow rows as failed; original evidence preserved.")
        print("[F3] SQLite backup:", backup_path)
        print("[F3] Recovery record:", record_path)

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
        evidence_files = [
            self.report_path(),
            self.run_evidence / f"{self.run_id}_old_response.json",
            self.engine_log_path,
        ]
        existing = [str(path) for path in evidence_files if path.exists()]
        if existing:
            raise FileExistsError("Refusing to overwrite existing F3 evidence: " + ", ".join(existing))
        seed = json.loads(self.scheduler_seed_path.read_text(encoding="utf-8"))
        if seed.get("ocr") != "windows-llm-01" or seed.get("summarize") != "android-ocr-01":
            raise RuntimeError("Required round-robin seed is incorrect; expected OCR after windows and summary after OnePlus")
        self.reconcile_orphaned_workflows()
        with sqlite3.connect(str(self.db), timeout=8) as connection:
            active = connection.execute("SELECT workflow_id FROM workflows WHERE status='running'").fetchall()
        if active:
            raise RuntimeError("Workflow records remain running after safe recovery: " + repr(active))
        check = requests.get(self.upstream_url + "/health", timeout=5)
        check.raise_for_status()
        if check.json().get("node_id") != "android-ocr-01":
            raise RuntimeError("OnePlus upstream health endpoint returned the wrong node identity")
        capability_check = requests.get(self.upstream_url + "/capabilities", timeout=5)
        capability_check.raise_for_status()
        if "ocr" not in capability_check.json().get("tasks", []):
            raise RuntimeError("OnePlus capabilities endpoint does not advertise OCR")
        current = self.find_node()
        if not current or current.get("status") != "online" or "ocr" not in current.get("tasks", []):
            raise RuntimeError("OnePlus must be online and advertise OCR before F3 starts")

    def report_path(self):
        return self.run_evidence / f"{self.run_id}_report.json"

    def start_proxy(self):
        handler = type("F3ProxyHandler", (WorkerProxyHandler,), {})
        self.server = ThreadingHTTPServer((self.proxy_host, self.args.proxy_port), handler)
        self.server.daemon_threads = True
        self.server.proxy_state = self.proxy_state
        self.server_thread = threading.Thread(target=self.server.serve_forever, name="meshbrain-f3-proxy", daemon=True)
        self.server_thread.start()
        port = self.server.server_address[1]
        self.proxy_url = f"http://{self.proxy_host}:{port}"
        response = requests.get(self.proxy_url + "/capabilities", timeout=8)
        response.raise_for_status()
        if response.json().get("node_id") != "android-ocr-01":
            raise RuntimeError("F3 proxy did not correctly forward OnePlus capabilities")
        print(f"[F3] Late-response proxy listening at {self.proxy_url}")
        print("[F3] Injection mode: coordinator-visible heartbeat outage with a buffered in-flight response; phone Wi-Fi radio is not toggled")

    def register_proxy_session(self):
        self.proxy_session_id = "m7-f3-proxy-" + os.urandom(12).hex()
        payload = {
            "node_id": "android-ocr-01",
            "base_url": self.proxy_url,
            "session_id": self.proxy_session_id,
        }
        response = requests.post(
            self.coordinator_url + "/register",
            headers={"X-MeshBrain-Token": self.api_token},
            json=payload,
            timeout=12,
        )
        if response.status_code != 200:
            raise RuntimeError(f"F3 proxy-session registration failed ({response.status_code}): {response.text[:1000]}")
        data = response.json()
        self.proxy_incarnation = data.get("incarnation")
        self.proxy_incarnation_number = data.get("incarnation_number")
        if not self.proxy_incarnation:
            raise RuntimeError("Coordinator omitted F3 proxy-session incarnation")
        self.registered_proxy = True
        print(f"[F3] Test session registered as incarnation {self.proxy_incarnation_number}")
        self.send_heartbeat_once()
        self.heartbeat_thread = threading.Thread(target=self.heartbeat_loop, name="f3-membership-heartbeat", daemon=True)
        self.heartbeat_thread.start()
        self.wait_node(
            lambda n: n.get("status") == "online" and n.get("incarnation") == self.proxy_incarnation,
            "proxy test session to become online",
            15,
        )

    def heartbeat_payload(self):
        response = requests.get(self.upstream_url + "/capabilities", timeout=5)
        response.raise_for_status()
        return {
            "node_id": "android-ocr-01",
            "metrics": {"metrics_sampled_at": time.time(), "m7_f3_test_heartbeat": True},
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
            raise RuntimeError(f"F3 test heartbeat rejected ({response.status_code}): {response.text[:500]}")

    def heartbeat_loop(self):
        while not self.heartbeat_stop.is_set():
            try:
                self.send_heartbeat_once()
            except Exception as error:
                print("[F3] Test membership heartbeat error:", str(error))
            self.heartbeat_stop.wait(self.args.heartbeat_interval)

    def stop_heartbeat(self):
        self.heartbeat_stop.set()
        if self.heartbeat_thread and self.heartbeat_thread.is_alive():
            self.heartbeat_thread.join(timeout=3)
        self.report["heartbeat_loss_injected_at"] = iso()
        print("[F3] Membership heartbeats paused — coordinator will observe the worker as unavailable")

    def configure_test_poll(self):
        updated = dict(self.config)
        resilience = dict(updated.get("resilience", {}))
        poll_seconds = float(self.args.membership_poll_seconds)
        heartbeat_timeout = float(self.config.get("coordinator", {}).get("heartbeat_timeout_seconds", 15.0))
        lease_min = float(resilience.get("lease_min_seconds", 30.0))
        lease_max = float(resilience.get("lease_max_seconds", 600.0))
        if poll_seconds <= heartbeat_timeout + 2.0:
            raise RuntimeError(
                f"Membership poll ({poll_seconds}s) must exceed coordinator heartbeat timeout ({heartbeat_timeout}s) by at least 2s"
            )
        test_lease_min = max(lease_min, poll_seconds + 20.0)
        if test_lease_min > lease_max:
            lease_max = test_lease_min
            resilience["lease_max_seconds"] = lease_max
        resilience["membership_poll_seconds"] = poll_seconds
        resilience["lease_min_seconds"] = test_lease_min
        self.report["membership_poll_seconds_for_test"] = poll_seconds
        self.report["lease_min_seconds_for_test"] = test_lease_min
        self.report["coordinator_heartbeat_timeout_seconds"] = heartbeat_timeout
        updated["resilience"] = resilience
        self.config_path.write_text(json.dumps(updated, indent=4), encoding="utf-8")
        print(
            f"[F3] Temporary membership poll: {poll_seconds:.1f}s; "
            f"minimum OCR lease: {test_lease_min:.1f}s; coordinator heartbeat timeout: {heartbeat_timeout:.1f}s"
        )

    def seed_scheduler(self):
        seed = json.loads(self.scheduler_seed_path.read_text(encoding="utf-8"))
        temp = self.scheduler_path.with_suffix(".f3tmp")
        temp.write_text(json.dumps(seed, indent=4), encoding="utf-8")
        temp.replace(self.scheduler_path)

    def launch_workflow(self):
        cmd = [
            sys.executable,
            "-u",
            "meshbrain_workflow_engine.py",
            "--workflow",
            "workflows/image_to_summary.json",
            "--image",
            "meshbrain_ocr_test.jpg",
            "--scheduler",
            "round-robin",
            "--resilient",
        ]
        with sqlite3.connect(str(self.db), timeout=10) as connection:
            before_ids = {row[0] for row in connection.execute("SELECT workflow_id FROM workflows")}

        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        self.engine_log_handle = self.engine_log_path.open("w", encoding="utf-8", buffering=1)
        self.engine = subprocess.Popen(
            cmd,
            cwd=self.root,
            stdout=self.engine_log_handle,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
        )
        self.report["engine_pid"] = self.engine.pid
        print("[F3] Launched resilient image_to_summary workflow (unbuffered output)")

        # The workflow row is committed before the CLI prints its ID. Use SQLite as
        # the source of truth; do not make orchestration depend on stdout buffering.
        end = time.monotonic() + 60
        while time.monotonic() < end:
            with sqlite3.connect(str(self.db), timeout=10) as connection:
                rows = connection.execute(
                    "SELECT workflow_id, started_at, status FROM workflows ORDER BY started_at DESC"
                ).fetchall()
            created = [row for row in rows if row[0] not in before_ids]
            if len(created) == 1:
                self.workflow_id = created[0][0]
                self.report["workflow_id"] = self.workflow_id
                self.report["workflow_created_at"] = created[0][1]
                print(f"[F3] Workflow identified from SQLite: {self.workflow_id}")
                return
            if len(created) > 1:
                raise RuntimeError(
                    "More than one new workflow appeared during F3 launch; refusing ambiguous evidence: "
                    + repr(created)
                )
            if self.engine.poll() is not None:
                self.engine_log_handle.flush()
                tail = self.engine_log_path.read_text(encoding="utf-8", errors="replace")[-6000:]
                raise RuntimeError(
                    f"Workflow engine exited with code {self.engine.returncode} before creating a workflow row. Log tail:\n{tail}"
                )
            time.sleep(0.2)

        self.engine_log_handle.flush()
        tail = self.engine_log_path.read_text(encoding="utf-8", errors="replace")[-6000:]
        raise TimeoutError(
            "Workflow engine did not create a SQLite workflow row within 60 seconds. "
            f"PID={self.engine.pid}; log tail:\n{tail}"
        )

    def db_snapshot(self):
        with sqlite3.connect(str(self.db), timeout=10) as connection:
            connection.row_factory = sqlite3.Row
            workflow = connection.execute("SELECT * FROM workflows WHERE workflow_id=?", (self.workflow_id,)).fetchone()
            if workflow is None:
                return None
            stages = {x["stage_id"]: dict(x) for x in connection.execute("SELECT * FROM stages WHERE workflow_id=?", (self.workflow_id,)).fetchall()}
            attempts = {}
            for stage in stages.values():
                attempts[stage["stage_id"]] = [dict(x) for x in connection.execute(
                    "SELECT * FROM attempts WHERE logical_task_id=? ORDER BY attempt_no",
                    (stage["logical_task_id"],),
                ).fetchall()]
            return {"workflow": dict(workflow), "stages": stages, "attempts": attempts}

    def wait_proxy_capture(self):
        end = time.monotonic() + self.args.capture_timeout
        while time.monotonic() < end:
            if self.proxy_state.captured.wait(0.2):
                if self.proxy_state.error:
                    raise RuntimeError("Proxy failed while forwarding the OnePlus task: " + self.proxy_state.error)
                capture = self.proxy_state.response
                if not capture or capture["status_code"] != 200:
                    raise RuntimeError("OnePlus task did not return HTTP 200 through the proxy")
                body = json.loads(capture["body"].decode("utf-8"))
                if body.get("status") != "completed" or body.get("node_id") != "android-ocr-01":
                    raise RuntimeError("Captured OnePlus result did not satisfy the worker response contract")
                self.report["old_response_captured_at"] = iso(self.proxy_state.capture_at)
                self.report["old_response_sha256"] = capture["body_sha256"]
                self.report["old_response_http_status"] = capture["status_code"]
                write_json(self.run_evidence / f"{self.run_id}_old_response.json", {
                    "status_code": capture["status_code"],
                    "content_type": capture["content_type"],
                    "body_sha256": capture["body_sha256"],
                    "response": body,
                })
                print("[F3] OnePlus completed OCR; the proxy has captured and is withholding the old result")
                return
            if self.engine and self.engine.poll() is not None:
                raise RuntimeError("Workflow engine exited before the OnePlus response was captured")
        raise TimeoutError("No OnePlus result was captured by the F3 proxy")

    def wait_node_offline(self):
        node = self.wait_node(lambda n: n.get("status") == "offline", "OnePlus membership to become offline", self.args.offline_timeout)
        self.report["offline_observed_at"] = iso()
        self.report["offline_incarnation"] = node.get("incarnation")
        print("[F3] Coordinator now reports android-ocr-01 offline")

    def restart_oneplus(self):
        remote_path = self.run_evidence / "m7_f3_restart_worker.py"
        remote_path.write_text(REMOTE_RESTART_SOURCE, encoding="utf-8")
        upload = subprocess.run(
            ["scp", "-P", "8022", "-o", "BatchMode=yes", str(remote_path), f"u0_a387@10.105.162.98:{REMOTE_RESTART_SCRIPT}"],
            text=True,
            capture_output=True,
            timeout=30,
        )
        if upload.returncode:
            raise RuntimeError("Could not upload OnePlus restart helper: " + upload.stderr.strip())
        output = self.ssh("python " + shlex.quote(REMOTE_RESTART_SCRIPT), timeout=150)
        try:
            result = json.loads(output.splitlines()[-1])
        except Exception as error:
            raise RuntimeError("OnePlus restart helper returned unexpected output: " + output[-1000:]) from error
        if result.get("status") != "ready":
            raise RuntimeError("OnePlus restart helper did not report ready")
        self.worker_restarted = True
        print(f"[F3] OnePlus worker restarted (PID {result.get('pid')}); waiting for a fresh incarnation")
        node = self.wait_node(
            lambda n: n.get("status") == "online"
            and n.get("incarnation") != self.proxy_incarnation
            and n.get("base_url", "").rstrip("/") == self.upstream_url,
            "OnePlus to re-register online under a new incarnation",
            120,
        )
        self.return_incarnation = node.get("incarnation")
        self.return_incarnation_number = node.get("incarnation_number")
        self.report["rejoin_registered_at"] = iso()
        self.report["old_incarnation"] = self.proxy_incarnation
        self.report["old_incarnation_number"] = self.proxy_incarnation_number
        self.report["new_incarnation"] = self.return_incarnation
        self.report["new_incarnation_number"] = self.return_incarnation_number
        self.report["rejoined_base_url"] = node.get("base_url")
        print(f"[F3] OnePlus returned online as incarnation {self.return_incarnation_number}")

    def release_old_response_after_rejoin(self):
        snap = self.db_snapshot()
        if not snap:
            raise RuntimeError("Workflow disappeared before the buffered response could be released")
        ocr_attempts = snap["attempts"].get("extract_text", [])
        old = next((x for x in ocr_attempts if x["attempt_no"] == 1), None)
        if not old:
            raise RuntimeError("Original OnePlus OCR attempt is missing from SQLite")

        dispatched_at = self.parse_db_time(old["dispatched_at"])
        elapsed = (utc_now() - dispatched_at).total_seconds()
        poll_seconds = float(self.args.membership_poll_seconds)
        # The old response must reach worker_call before its supervisor's next
        # membership poll. Otherwise an earlier supervisor fence could mask whether
        # the late HTTP response itself was processed.
        if elapsed >= poll_seconds - 5.0:
            raise RuntimeError(
                f"OnePlus rejoined too late to test response-path fencing: {elapsed:.1f}s elapsed "
                f"of a {poll_seconds:.1f}s membership-poll interval. No response released."
            )

        self.proxy_state.release.set()
        self.report["late_response_released_at"] = iso()
        self.report["late_response_release_elapsed_since_dispatch_ms"] = round(elapsed * 1000, 2)
        print("[F3] OnePlus has rejoined under a new incarnation; releasing old buffered response before supervisor poll")

        if not self.proxy_state.delivered.wait(15):
            raise TimeoutError("Proxy did not finish forwarding the old response to the workflow engine")
        if self.proxy_state.delivery_error:
            raise RuntimeError("Proxy could not forward old response: " + self.proxy_state.delivery_error)
        self.report["late_response_delivered_at"] = iso(self.proxy_state.delivered_at)
        self.report["late_response_delivered_to_engine"] = True
        print("[F3] Proxy confirms the buffered OnePlus HTTP response was forwarded to the engine")

    def wait_for_old_attempt_fence_after_delivery(self):
        end = time.monotonic() + self.args.stale_fence_timeout
        while time.monotonic() < end:
            snap = self.db_snapshot()
            if snap:
                attempts = snap["attempts"].get("extract_text", [])
                old = next((x for x in attempts if x["attempt_no"] == 1), None)
                if old and old.get("error_code") == "INCARNATION_CHANGED" and old.get("accepted") == 0:
                    self.report["stale_result_fenced_at"] = iso()
                    self.report["old_attempt_final_status"] = old.get("status")
                    self.report["old_attempt_error_after_response_delivery"] = old.get("error_code")
                    print("[F3] Old result rejected by the post-response incarnation check")
                    return old
            if self.engine and self.engine.poll() is not None:
                break
            time.sleep(0.05)
        raise TimeoutError(
            "After the proxy forwarded the late response, SQLite did not record "
            "INCARNATION_CHANGED/accepted=0 on the original attempt"
        )

    def wait_samsung_retry_complete(self):
        end = time.monotonic() + self.args.retry_timeout
        while time.monotonic() < end:
            snap = self.db_snapshot()
            if snap:
                ocr_attempts = snap["attempts"].get("extract_text", [])
                summary = snap["stages"].get("summarize_text", {})
                retry = next((x for x in ocr_attempts if x["attempt_no"] == 2), None)
                if retry and retry["node_id"] == "android-ocr-02" and retry["status"] == "completed" and retry["accepted"] == 1:
                    self.report["samsung_retry_attempt_id"] = retry["attempt_id"]
                    print("[F3] Samsung retry completed and its result was accepted")
                    return
            if self.engine and self.engine.poll() is not None:
                break
            time.sleep(0.05)
        raise TimeoutError("Samsung did not complete and win the retry after the old response was fenced")

    def wait_for_stale_fence(self):
        end = time.monotonic() + self.args.stale_fence_timeout
        while time.monotonic() < end:
            snap = self.db_snapshot()
            if snap:
                attempts = snap["attempts"].get("extract_text", [])
                old = next((x for x in attempts if x["attempt_no"] == 1), None)
                if old and old.get("error_code") == "INCARNATION_CHANGED" and old.get("accepted") == 0:
                    self.report["stale_result_fenced_at"] = iso()
                    self.report["old_attempt_final_status"] = old.get("status")
                    print("[F3] PASS condition reached: late old-incarnation response rejected")
                    return old
            if self.engine and self.engine.poll() is not None:
                break
            time.sleep(0.05)
        raise TimeoutError("Old attempt was not marked INCARNATION_CHANGED/accepted=0 after its late response")

    def validate_final(self, old_attempt):
        if self.engine:
            try:
                exit_code = self.engine.wait(timeout=self.args.workflow_timeout)
            except subprocess.TimeoutExpired as error:
                self.engine.terminate()
                try:
                    self.engine.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.engine.kill()
                raise TimeoutError("Workflow engine did not finish after releasing the old response") from error
        else:
            exit_code = 1
        if self.engine_log_handle:
            self.engine_log_handle.flush()
            self.engine_log_handle.close()
            self.engine_log_handle = None
        if exit_code != 0:
            log = self.engine_log_path.read_text(encoding="utf-8", errors="replace")[-5000:]
            raise RuntimeError(f"Workflow engine exited with code {exit_code}. Tail:\n{log}")
        snap = self.db_snapshot()
        workflow = snap["workflow"]
        ocr = snap["stages"].get("extract_text")
        summary = snap["stages"].get("summarize_text")
        ocr_attempts = snap["attempts"].get("extract_text", [])
        summary_attempts = snap["attempts"].get("summarize_text", [])
        if workflow["status"] != "completed" or not ocr or ocr["status"] != "completed" or not summary or summary["status"] != "completed":
            raise RuntimeError("Workflow/stage completion state is invalid")
        if len(ocr_attempts) != 2:
            raise RuntimeError("Expected exactly two OCR attempts; got " + str(len(ocr_attempts)))
        first, second = ocr_attempts
        if not (
            first["node_id"] == "android-ocr-01"
            and first["node_incarnation"] == self.proxy_incarnation
            and first["status"] == "expired"
            and first["error_code"] == "INCARNATION_CHANGED"
            and first["accepted"] == 0
            and second["node_id"] == "android-ocr-02"
            and second["status"] == "completed"
            and second["accepted"] == 1
            and ocr["winning_attempt_id"] == second["attempt_id"]
        ):
            raise RuntimeError("F3 OCR attempt/fencing evidence does not match the expected state")
        if not (
            len(summary_attempts) == 1
            and summary_attempts[0]["node_id"] == "windows-llm-01"
            and summary_attempts[0]["status"] == "completed"
            and summary_attempts[0]["accepted"] == 1
            and summary["winning_attempt_id"] == summary_attempts[0]["attempt_id"]
        ):
            raise RuntimeError("Windows summarization acceptance did not validate")
        if first["attempt_id"] == second["attempt_id"] or first["accepted"] or second["accepted"] != 1:
            raise RuntimeError("Duplicate or incorrect attempt acceptance detected")
        current = self.find_node()
        if not current or current.get("incarnation") != self.return_incarnation or current.get("status") != "online":
            raise RuntimeError("OnePlus did not remain online under the new incarnation after recovery")
        self.report.update({
            "status": "PASS",
            "workflow_status": workflow["status"],
            "workflow_finished_at": workflow.get("finished_at"),
            "old_attempt_dispatched_at": first.get("dispatched_at"),
            "old_attempt_lease_expires_at": first.get("lease_expires_at"),
            "old_attempt_finished_at": first.get("finished_at"),
            "replacement_attempt_dispatched_at": second.get("dispatched_at"),
            "replacement_attempt_finished_at": second.get("finished_at"),
            "coordinator_offline_detection_ms": round((datetime.fromisoformat(self.report["offline_observed_at"].replace("Z", "+00:00")) - datetime.fromisoformat(self.report["heartbeat_loss_injected_at"].replace("Z", "+00:00"))).total_seconds() * 1000, 2),
            "worker_rejoin_latency_ms": round((datetime.fromisoformat(self.report["rejoin_registered_at"].replace("Z", "+00:00")) - datetime.fromisoformat(self.report["heartbeat_loss_injected_at"].replace("Z", "+00:00"))).total_seconds() * 1000, 2),
            "old_attempt_id": first["attempt_id"],
            "old_attempt_node_incarnation": first["node_incarnation"],
            "old_attempt_final_error_code": first["error_code"],
            "old_attempt_accepted": first["accepted"],
            "replacement_attempt_id": second["attempt_id"],
            "replacement_worker": second["node_id"],
            "replacement_accepted": second["accepted"],
            "winning_ocr_attempt_id": ocr["winning_attempt_id"],
            "summary_worker": summary_attempts[0]["node_id"],
            "summary_accepted": summary_attempts[0]["accepted"],
            "final_oneplus_status": current["status"],
            "final_oneplus_incarnation_number": current["incarnation_number"],
            "finished_at": iso(),
        })
        write_json(self.report_path(), self.report)
        print(f"\n[M7] {self.run_id} PASS — lease expired, Samsung retry accepted, OnePlus rejoined with a new incarnation, late old result rejected.")
        print("Evidence:", self.run_evidence)

    def restore(self):
        self.heartbeat_stop.set()
        if self.heartbeat_thread and self.heartbeat_thread.is_alive():
            self.heartbeat_thread.join(timeout=2)
        if self.proxy_state:
            self.proxy_state.release.set()
        if self.engine and self.engine.poll() is None:
            self.engine.terminate()
            try:
                self.engine.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.engine.kill()
        if self.engine_log_handle:
            try:
                self.engine_log_handle.flush()
                self.engine_log_handle.close()
            except Exception:
                pass
            self.engine_log_handle = None
        if self.registered_proxy and not self.worker_restarted:
            print("[F3] Restoring OnePlus worker registration after interrupted setup...")
            try:
                self.restart_oneplus()
            except Exception as error:
                print("[F3] WARNING: automatic OnePlus restoration failed:", str(error), file=sys.stderr)
                print("[F3] OnePlus may need its existing launcher restarted manually.", file=sys.stderr)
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
        print("[F3] Original MeshBrain config and scheduler state restored.")

    def run(self):
        try:
            self.check_preconditions()
            self.configure_test_poll()
            self.start_proxy()
            self.register_proxy_session()
            self.seed_scheduler()
            self.launch_workflow()
            self.wait_proxy_capture()
            self.stop_heartbeat()
            self.wait_node_offline()
            self.restart_oneplus()
            self.release_old_response_after_rejoin()
            old = self.wait_for_old_attempt_fence_after_delivery()
            self.wait_samsung_retry_complete()
            self.validate_final(old)
        except Exception as error:
            self.report["status"] = "FAILED"
            self.report["failure"] = type(error).__name__ + ": " + str(error)
            self.report["failed_at"] = iso()
            try:
                write_json(self.report_path(), self.report)
            except Exception as report_error:
                print("[F3] Could not persist failure report:", report_error, file=sys.stderr)
            raise
        finally:
            self.restore()


def main():
    parser = argparse.ArgumentParser(description="M7 F3 controlled network-loss/rejoin and stale-result suppression test.")
    parser.add_argument("--project-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--coordinator-url", default="http://127.0.0.1:8000")
    parser.add_argument("--oneplus-url", default="http://10.105.162.98:5001")
    parser.add_argument("--proxy-host", default=None, help="Defaults to the Windows LAN IP used to reach OnePlus")
    parser.add_argument("--proxy-port", type=int, default=0, help="0 selects an unused local port")
    parser.add_argument("--heartbeat-interval", type=float, default=4.0)
    parser.add_argument("--membership-poll-seconds", type=float, default=60.0)
    parser.add_argument("--capture-timeout", type=int, default=90)
    parser.add_argument("--offline-timeout", type=int, default=35)
    parser.add_argument("--retry-timeout", type=int, default=100)
    parser.add_argument("--stale-fence-timeout", type=int, default=15)
    parser.add_argument("--workflow-timeout", type=int, default=60)
    args = parser.parse_args()
    if args.heartbeat_interval <= 0 or args.membership_poll_seconds <= 0:
        parser.error("heartbeat interval and membership poll interval must be positive")
    runner = F3Runner(args)
    try:
        runner.run()
    except KeyboardInterrupt:
        print("M7 F3 interrupted; releasing the proxy and restoring configuration.", file=sys.stderr)
        runner.restore()
        return 130
    except Exception as error:
        print("M7 F3 stopped:", type(error).__name__, str(error), file=sys.stderr)
        print("No PASS will be recorded unless the database confirms stale-incarnation rejection.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
