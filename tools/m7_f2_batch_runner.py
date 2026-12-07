import argparse
import csv
import json
import re
import shlex
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

REMOTE_DIR = "/data/data/com.termux/files/home/meshbrain_worker/m7_evidence"
REMOTE_AGENT = REMOTE_DIR + "/m7_f2_fault_agent.py"
REMOTE_STATUS = REMOTE_DIR + "/m7_f2_status.json"
REMOTE_CANCEL = REMOTE_DIR + "/m7_f2_cancel"
REMOTE_LOCK = REMOTE_DIR + "/m7_f2_lock"
RUN_IDS = ["F2-002R", "F2-003", "F2-004", "F2-005", "F2-006", "F2-007", "F2-008", "F2-009", "F2-010"]
REMOTE_SOURCE = r'''import os,sys,json,time,signal,argparse,subprocess,urllib.request
from pathlib import Path
from datetime import datetime,timezone,timedelta
HOME=Path.home(); WD=(HOME/"meshbrain_worker").resolve(); ED=WD/"m7_evidence"
STATUS=ED/"m7_f2_status.json"; CANCEL=ED/"m7_f2_cancel"; LOCK=ED/"m7_f2_lock"; LOG=ED/"m7_f2_agent.log"
HEALTH="http://127.0.0.1:5001/health"; NODE="android-ocr-01"
def now(): return datetime.now(timezone.utc)
def stamp(x): return x.isoformat(timespec="milliseconds").replace("+00:00","Z")
def save(p,x):
 t=p.with_suffix(p.suffix+".tmp")
 with open(t,"w") as f: json.dump(x,f,indent=2); f.flush(); os.fsync(f.fileno())
 os.replace(t,p)
def info(pid):
 b=Path(f"/proc/{pid}")
 try:
  args=[x.decode("utf-8","replace") for x in (b/"cmdline").read_bytes().split(b"\0") if x]
  st=(b/"status").read_text(); pp=int(next(x.split()[1] for x in st.splitlines() if x.startswith("PPid:")))
  stat=(b/"stat").read_text(); state=stat[stat.rfind(")")+2:].split()[0]
  return {"pid":int(pid),"ppid":pp,"cwd":os.path.realpath(b/"cwd"),"executable":os.path.realpath(b/"exe"),"cmdline":args,"state":state}
 except (OSError,StopIteration,ValueError): return None
def workers():
 out=[]
 for n in os.listdir("/proc"):
  if n.isdigit():
   p=info(n)
   if p and p["cwd"]==str(WD) and any(os.path.basename(a)=="app.py" for a in p["cmdline"]) and "python" in os.path.basename(p["executable"]).lower(): out.append(p)
 return out
def children(pid):
 out=[]
 for n in os.listdir("/proc"):
  if n.isdigit():
   p=info(n)
   if p and p["ppid"]==pid and ("tesseract" in os.path.basename(p["executable"]).lower() or any("tesseract" in os.path.basename(a).lower() for a in p["cmdline"])): out.append(p)
 return out
def alive(pid):
 p=info(pid); return bool(p and p.get("state")!="Z")
def health():
 try:
  with urllib.request.urlopen(HEALTH,timeout=2) as r: return json.loads(r.read().decode()).get("node_id")==NODE
 except Exception: return False
def status(state,**kw):
 S.update(kw); S["state"]=state; S["updated_at"]=stamp(now()); save(STATUS,S); print("F2_AGENT",state,S.get("current_run_id"),flush=True)
def start_worker():
 if not (HOME/".mb_SSHD_OnePlus_app.py.sh").is_file(): raise RuntimeError("Existing OnePlus launcher missing")
 with open(LOG,"a") as log: subprocess.Popen(["bash",str(HOME/".mb_SSHD_OnePlus_app.py.sh")],cwd=str(WD),stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True,close_fds=True)
def wait_worker(timeout=120,launch=True):
 end=time.monotonic()+timeout; started=False
 while time.monotonic()<end:
  ws=workers()
  if len(ws)>1: raise RuntimeError("Multiple OnePlus app.py workers found")
  if len(ws)==1 and health(): return ws[0]
  if not ws and launch and not started: start_worker(); started=True
  time.sleep(.4)
 raise TimeoutError("OnePlus worker failed to become healthy")
def main():
 global S
 ap=argparse.ArgumentParser(); ap.add_argument("--runs",required=True); ap.add_argument("--offset-ms",type=float,default=-78.39); a=ap.parse_args()
 ids=[x.strip() for x in a.runs.split(",") if x.strip()]
 ED.mkdir(parents=True,exist_ok=True)
 fd=os.open(str(LOCK),os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
 os.write(fd,str(os.getpid()).encode()); os.fsync(fd)
 S={"case":"F2","run_ids":ids,"state":"starting","current_run_id":None,"completed_runs":[],"last_event":None,"error":None}
 try:
  for rid in ids:
   if (ED/(rid.replace("-","_")+"_injection.json")).exists(): raise RuntimeError("Refusing to overwrite evidence for "+rid)
  try: CANCEL.unlink()
  except FileNotFoundError: pass
  w=wait_worker(45,True)
  for i,rid in enumerate(ids):
   if CANCEL.exists(): status("cancelled",error="cancel requested"); return 0
   w=wait_worker(45,True); wp=w["pid"]
   status("armed",current_run_id=rid,index=i+1,total=len(ids))
   deadline=time.monotonic()+150; cs=[]
   while time.monotonic()<deadline:
    if CANCEL.exists(): status("cancelled",error="cancel requested"); return 0
    current=workers()
    if len(current)!=1 or current[0]["pid"]!=wp: raise RuntimeError("worker identity changed before OCR trigger")
    cs=children(wp)
    if len(cs)>1: raise RuntimeError("multiple Tesseract children; ambiguous injection")
    if len(cs)==1: break
    time.sleep(.02)
   if len(cs)!=1: raise TimeoutError("no active Tesseract child within 150 seconds")
   t=cs[0]; phone=now(); pc=phone-timedelta(milliseconds=a.offset_ms)
   ev={"case":"F2","run_id":rid,"node_id":NODE,"worker":w,"active_tesseract_processes":cs,"phone_injection_utc":stamp(phone),"estimated_windows_injection_utc":stamp(pc),"phone_minus_windows_clock_offset_ms":a.offset_ms,"signals":[],"worker_exited":None,"tesseract_children_exited":None}
   path=ED/(rid.replace("-","_")+"_injection.json")
   cur=workers(); ch=children(wp)
   if len(cur)!=1 or cur[0]["pid"]!=wp or not any(x["pid"]==t["pid"] for x in ch): raise RuntimeError("target identity changed at injection boundary")
   save(path,ev)
   os.kill(wp,signal.SIGTERM); ev["signals"].append({"target":"worker","pid":wp,"signal":"SIGTERM","issued_phone_utc":stamp(now())}); save(path,ev)
   try: os.kill(t["pid"],signal.SIGTERM); ev["signals"].append({"target":"tesseract","pid":t["pid"],"signal":"SIGTERM","issued_phone_utc":stamp(now())}); save(path,ev)
   except ProcessLookupError: pass
   end=time.monotonic()+5
   while time.monotonic()<end and (alive(wp) or alive(t["pid"])): time.sleep(.05)
   ev["worker_exited"]=not alive(wp); ev["tesseract_children_exited"]=not alive(t["pid"]); ev["worker_exit_observed_phone_utc"]=stamp(now()); save(path,ev)
   if not ev["worker_exited"] or not ev["tesseract_children_exited"]: raise RuntimeError("worker/Tesseract did not exit cleanly")
   S["last_event"]=ev; status("injected",current_run_id=rid)
   status("restarting",current_run_id=rid)
   w=wait_worker(120,True)
   S["completed_runs"].append(rid); status("worker_ready",current_run_id=rid,worker_pid=w["pid"])
  status("completed",current_run_id=None); return 0
 except Exception as e:
  status("error",error=type(e).__name__+": "+str(e)); print("F2_AGENT_ERROR",repr(e),file=sys.stderr,flush=True); return 1
 finally:
  os.close(fd)
  try: LOCK.unlink()
  except FileNotFoundError: pass
if __name__=="__main__": sys.exit(main())
'''


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def parse_time(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def write_json(path, data):
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    temp.replace(path)


class Runner:
    def __init__(self, a):
        self.a = a
        self.root = Path(a.project_root).resolve()
        self.evidence = self.root / "runs" / "m7_evidence"
        self.scheduler = self.root / "runs" / "scheduler_state.json"
        self.template = self.root / "runs" / "scheduler_state.pre-m7-f2.json"
        self.db = self.root / "data" / "state" / "meshbrain.db"
        self.rows = []
        self.old_state = self.scheduler.read_bytes() if self.scheduler.exists() else None
        self.started = False
        self.completed = False
        self.sshbase = ["ssh", "-p", "8022", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "u0_a387@10.105.162.98"]

    def ssh(self, cmd, timeout=15, check=True):
        r = subprocess.run(self.sshbase + [cmd], text=True, capture_output=True, timeout=timeout)
        if check and r.returncode: raise RuntimeError("OnePlus SSH failed: " + (r.stderr.strip() or r.stdout.strip()))
        return r.stdout.strip()

    def status(self):
        raw = self.ssh("cat " + shlex.quote(REMOTE_STATUS) + " 2>/dev/null || true", 12, False)
        return json.loads(raw) if raw else None

    def wait_status(self, state, run_id=None, timeout=150):
        end=time.monotonic()+timeout
        while time.monotonic()<end:
            s=self.status()
            if s:
                if s.get("state")=="error": raise RuntimeError("OnePlus fault agent: "+str(s.get("error")))
                if s.get("state")=="cancelled": raise RuntimeError("OnePlus fault agent cancelled")
                if s.get("state")==state and (run_id is None or s.get("current_run_id")==run_id): return s
            time.sleep(.5)
        raise TimeoutError(f"OnePlus agent did not reach {state} for {run_id}")

    def wait_node_online(self, timeout=45):
        end=time.monotonic()+timeout
        while time.monotonic()<end:
            try:
                with urllib.request.urlopen(self.a.coordinator_url.rstrip("/")+"/nodes", timeout=5) as r: data=json.loads(r.read().decode())
                node=next((x for x in data.get("nodes",[]) if x.get("node_id")=="android-ocr-01"),None)
                if node and node.get("status")=="online" and "ocr" in node.get("tasks",[]): return
            except Exception: pass
            time.sleep(.5)
        raise TimeoutError("OnePlus did not register as online with OCR capability")

    def start_agent(self):
        self.evidence.mkdir(parents=True,exist_ok=True)
        self.ssh(f"set -e; mkdir -p {REMOTE_DIR}; test ! -e {REMOTE_LOCK}; rm -f {REMOTE_STATUS} {REMOTE_CANCEL}")
        # The remote agent source is embedded in this single runner file.
        source=Path(__file__).read_text(encoding="utf-8")
        marker="REMOTE_SOURCE = r'''"
        start=source.index(marker)+len(marker)
        end=source.index("'''\n\n\ndef now_iso",start)
        agent_source=source[start:end]
        temp=self.evidence/"m7_f2_fault_agent.py"
        temp.write_text(agent_source,encoding="utf-8")
        cp=subprocess.run(["scp","-P","8022","-o","BatchMode=yes",str(temp),f"u0_a387@10.105.162.98:{REMOTE_AGENT}"],text=True,capture_output=True,timeout=30)
        if cp.returncode: raise RuntimeError("SCP to OnePlus failed: "+cp.stderr.strip())
        runs=",".join(self.a.run_ids)
        remote=(f"nohup python -u {shlex.quote(REMOTE_AGENT)} --runs {shlex.quote(runs)} "
                f"--offset-ms {shlex.quote(str(self.a.phone_minus_windows_offset_ms))} "
                f"> {shlex.quote(REMOTE_DIR+'/m7_f2_agent.log')} 2>&1 < /dev/null & echo $!")
        self.ssh(remote)
        self.started=True

    def seed_scheduler(self):
        state=json.loads(self.template.read_text(encoding="utf-8"))
        if state.get("ocr")!="windows-llm-01" or state.get("summarize")!="android-ocr-01":
            raise RuntimeError("F2 scheduler seed is incorrect. Expected OCR=windows and summarize=OnePlus.")
        tmp=self.scheduler.with_suffix(".m7tmp")
        tmp.write_text(json.dumps(state,indent=4),encoding="utf-8")
        tmp.replace(self.scheduler)

    def run_workflow(self,rid):
        self.seed_scheduler()
        cmd=[sys.executable,"meshbrain_workflow_engine.py","--workflow","workflows/image_to_summary.json","--image","meshbrain_ocr_test.jpg","--scheduler","round-robin","--resilient"]
        print(f"\n[M7] Launching {rid}...")
        p=subprocess.run(cmd,cwd=self.root,text=True,capture_output=True,timeout=240)
        out=(p.stdout or "")+("\n[STDERR]\n"+p.stderr if p.stderr else "")
        (self.evidence/f"{rid}_console.log").write_text(out,encoding="utf-8")
        print(out,flush=True)
        if p.returncode: raise RuntimeError(f"Workflow command failed for {rid}: exit {p.returncode}")
        m=re.search(r"Workflow ID:\s*(workflow-[0-9a-f]+)",out)
        if not m: raise RuntimeError(f"Could not find workflow ID in {rid} output")
        return m.group(1)

    def validate(self,rid,wid,event):
        import sqlite3
        with sqlite3.connect(str(self.db),timeout=20) as c:
            c.row_factory=sqlite3.Row
            w=c.execute("SELECT * FROM workflows WHERE workflow_id=?",(wid,)).fetchone()
            if not w: raise RuntimeError(rid+": workflow row missing")
            stages={x["stage_id"]:x for x in c.execute("SELECT * FROM stages WHERE workflow_id=?",(wid,)).fetchall()}
            o=stages.get("extract_text"); s=stages.get("summarize_text")
            if not o or not s: raise RuntimeError(rid+": expected stages missing")
            oa=c.execute("SELECT * FROM attempts WHERE logical_task_id=? ORDER BY attempt_no",(o["logical_task_id"],)).fetchall()
            sa=c.execute("SELECT * FROM attempts WHERE logical_task_id=? ORDER BY attempt_no",(s["logical_task_id"],)).fetchall()
        if w["status"]!="completed" or o["status"]!="completed" or len(oa)!=2 or s["status"]!="completed" or len(sa)!=1:
            raise RuntimeError(rid+": workflow/stage/attempt counts do not satisfy F2")
        a,b=oa; z=sa[0]
        if not (a["node_id"]=="android-ocr-01" and a["status"]=="failed" and a["accepted"]==0 and a["error_code"]=="ConnectionError" and b["node_id"]=="android-ocr-02" and b["status"]=="completed" and b["accepted"]==1 and o["winning_attempt_id"]==b["attempt_id"]):
            raise RuntimeError(rid+": OCR failure/retry history is incorrect")
        if not (z["node_id"]=="windows-llm-01" and z["status"]=="completed" and z["accepted"]==1 and s["winning_attempt_id"]==z["attempt_id"]):
            raise RuntimeError(rid+": Windows summarization acceptance is incorrect")
        wp=event.get("worker",{}); ts=event.get("active_tesseract_processes",[])
        if not (event.get("run_id")==rid and event.get("node_id")=="android-ocr-01" and len(ts)==1 and wp.get("pid") and ts[0].get("ppid")==wp["pid"] and event.get("worker_exited") is True and event.get("tesseract_children_exited") is True):
            raise RuntimeError(rid+": process-level Tesseract injection evidence incomplete")
        inj=parse_time(event["estimated_windows_injection_utc"]); dispatch=parse_time(a["dispatched_at"]); failed=parse_time(a["finished_at"])
        tol=timedelta(milliseconds=500)
        if inj<dispatch-tol or inj>failed+tol: raise RuntimeError(rid+": injection timestamp is outside OCR attempt window")
        fail_ms=(failed-inj).total_seconds()*1000
        retry_ms=(parse_time(b["dispatched_at"])-inj).total_seconds()*1000
        done_ms=(parse_time(w["finished_at"])-inj).total_seconds()*1000
        event_path=self.evidence/f"{rid}_injection.json"; write_json(event_path,event)
        row={"run_id":rid,"workflow_id":wid,"status":w["status"],"ocr_attempts":2,"oneplus_attempt":"failed/ConnectionError","accepted_ocr_worker":"android-ocr-02","summary_worker":z["node_id"],"injection_utc":event["estimated_windows_injection_utc"],"failure_record_ms":round(fail_ms,2),"retry_dispatch_ms":round(retry_ms,2),"workflow_completion_ms":round(done_ms,2),"result":"PASS"}
        self.rows.append(row); self.save_report(False)
        print(f"[M7] {rid} PASS — OnePlus OCR failed; Samsung retry accepted; Windows summary accepted.",flush=True)
        return row

    def save_report(self,complete):
        write_json(self.evidence/"F2_batch_report.json",{"case":"F2","status":"completed" if complete else "in_progress","validated_runs":len(self.rows),"target_runs":len(self.a.run_ids),"runs":self.rows,"updated_at":now_iso()})
        if self.rows:
            with open(self.evidence/"F2_batch_report.csv","w",newline="",encoding="utf-8") as f:
                w=csv.DictWriter(f,fieldnames=list(self.rows[0])); w.writeheader(); w.writerows(self.rows)

    def cancel(self):
        if self.started and not self.completed:
            self.ssh("touch "+shlex.quote(REMOTE_CANCEL),check=False)

    def run(self):
        required=[self.root/"meshbrain_workflow_engine.py",self.root/"workflows/image_to_summary.json",self.root/"meshbrain_ocr_test.jpg",self.db,self.template]
        missing=[str(x) for x in required if not x.exists()]
        if missing: raise FileNotFoundError("Missing required project files: "+", ".join(missing))
        with __import__("sqlite3").connect(str(self.db),timeout=5) as c:
            active=c.execute("SELECT workflow_id FROM workflows WHERE status='running'").fetchall()
        if active: raise RuntimeError(f"Existing workflows still running: {active}")
        original=self.old_state
        try:
            self.start_agent()
            self.wait_status("armed",self.a.run_ids[0],150)
            self.wait_node_online()
            for i,rid in enumerate(self.a.run_ids):
                if i:
                    self.wait_status("armed",rid,150)
                    self.wait_node_online()
                wid=self.run_workflow(rid)
                deadline=time.monotonic()+180; event=None
                while time.monotonic()<deadline:
                    s=self.status()
                    if s and s.get("state")=="error": raise RuntimeError("OnePlus agent: "+str(s.get("error")))
                    ev=s.get("last_event") if s else None
                    if ev and ev.get("run_id")==rid: event=ev; break
                    time.sleep(.4)
                if not event: raise TimeoutError("No injection event received for "+rid)
                self.validate(rid,wid,event)
            self.wait_status("completed",None,150)
            self.wait_node_online()
            self.completed=True; self.save_report(True)
            print(f"\n[M7] F2 batch complete: {len(self.rows)}/{len(self.a.run_ids)} validated.")
            self.print_stats()
            print("Evidence:",self.evidence)
        except Exception:
            self.cancel(); raise
        finally:
            if original is not None:
                self.scheduler.write_bytes(original)
                print("[M7] Original scheduler_state.json restored.")
            else:
                try: self.scheduler.unlink()
                except FileNotFoundError: pass

    def print_stats(self):
        for key,label in [("failure_record_ms","Failure recording"),("retry_dispatch_ms","Samsung retry dispatch"),("workflow_completion_ms","Workflow completion")]:
            vals=[float(x[key]) for x in self.rows]
            if len(vals)>1:
                q=statistics.quantiles(vals,n=4,method="inclusive"); iqr=q[2]-q[0]
            else: iqr=0.0
            print(f"{label}: median={statistics.median(vals):.1f}ms min={min(vals):.1f}ms max={max(vals):.1f}ms IQR={iqr:.1f}ms")


def main():
    ap=argparse.ArgumentParser(description="Run the remaining F2 recovery tests with one reusable OnePlus fault agent.")
    ap.add_argument("--project-root",default=str(Path(__file__).resolve().parents[1]))
    ap.add_argument("--coordinator-url",default="http://127.0.0.1:8000")
    ap.add_argument("--phone-minus-windows-offset-ms",type=float,default=-78.39)
    ap.add_argument("--run-ids",nargs="+",default=RUN_IDS)
    a=ap.parse_args()
    if len(a.run_ids)!=len(set(a.run_ids)): ap.error("Run IDs must be unique")
    r=Runner(a)
    try: r.run()
    except KeyboardInterrupt:
        r.cancel(); print("Interrupted. Cancellation requested; OnePlus agent will finish restoring the worker if an injection was in progress.",file=sys.stderr); return 130
    except Exception as e:
        print("M7 F2 batch stopped:",type(e).__name__,str(e),file=sys.stderr); print("No later run will be started after a failed acceptance check.",file=sys.stderr); return 1
    return 0

if __name__=="__main__": sys.exit(main())
