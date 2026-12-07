#!/usr/bin/env python3
"""MeshBrain launcher.

Starts the coordinator, the local worker and every remote worker (phones over
SSH/Termux, optionally remote Windows PCs over OpenSSH) in named Windows
Terminal windows/tabs, then verifies that every worker registered.

Everything device-specific (commands, ports, folders) lives in
launcher/launcher_config.json and launcher/launcher_profile.json - nothing is
hardcoded here. Passwords are never saved: they are used once to install an SSH
key and then discarded.

Usage (from the MeshBrain project folder):
    python meshbrain_launcher.py              # interactive / reuse saved setup
    python meshbrain_launcher.py --dry-run    # print what would be opened
    python meshbrain_launcher.py --reconfigure
"""

import argparse
import base64
import getpass
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parent
LAUNCHER_DIR = ROOT / "launcher"
CONFIG_PATH = LAUNCHER_DIR / "launcher_config.json"
PROFILE_PATH = LAUNCHER_DIR / "launcher_profile.json"
GENERATED_DIR = LAUNCHER_DIR / "generated"

NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
HOST_RE = re.compile(r"^[A-Za-z0-9._-]{1,253}$")


# --------------------------------------------------------------------------
# Data model
# --------------------------------------------------------------------------

@dataclass
class Tab:
    title: str
    script: str                 # PowerShell script that runs inside the tab
    workdir: str
    remote_text: str = ""       # script executed on the remote device (for inspection)


@dataclass
class Window:
    name: str
    tabs: list = field(default_factory=list)


# --------------------------------------------------------------------------
# Small pure helpers (unit-tested)
# --------------------------------------------------------------------------

def valid_name(value):
    return bool(NAME_RE.match(value or ""))


def valid_host(value):
    return bool(HOST_RE.match(value or ""))


def ps_quote(value):
    """Quote a string as a PowerShell single-quoted literal."""
    return "'" + str(value).replace("'", "''") + "'"


def file_safe(value):
    return re.sub(r"[^A-Za-z0-9_.-]", "_", value)


def load_json(path):
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def save_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump(data, handle, indent=2)
        handle.write("\n")
    os.replace(tmp, path)


def project_config():
    """The project's own meshbrain_config.json (coordinator port etc.), if present."""
    path = ROOT / "meshbrain_config.json"
    try:
        return load_json(path)
    except (OSError, ValueError):
        return {}


def coordinator_url(config):
    port = (
        project_config().get("coordinator", {}).get("port")
        or config["coordinator"]["default_port"]
    )
    return f"http://127.0.0.1:{port}"


def all_capabilities(config, profile):
    merged = dict(config["capabilities"])
    merged.update(profile.get("custom_capabilities", {}))
    return merged


def expected_tasks(device, caps):
    tasks = []
    for name in device.get("capabilities", []):
        tasks.extend(caps.get(name, {}).get("tasks", []))
    return sorted(set(tasks))


# --------------------------------------------------------------------------
# Script / command builders (pure)
# --------------------------------------------------------------------------

def ps_header(title):
    return f"$Host.UI.RawUI.WindowTitle = {ps_quote(title)}\n"


def local_script(title, workdir, command):
    return (
        ps_header(title)
        + f"Set-Location {ps_quote(workdir)}\n"
        + command + "\n"
    )


def wait_block(check, timeout, label):
    """Bash snippet: wait until `check` succeeds, give up after `timeout` s."""
    return "\n".join([
        f'echo "[launcher] waiting for {label} ..."',
        "__mb_t=0",
        f"until {check}; do",
        "  sleep 2",
        "  __mb_t=$((__mb_t+2))",
        f'  if [ "$__mb_t" -ge {int(timeout)} ]; then',
        f'    echo "[launcher] WARNING: {label} not ready after {int(timeout)}s - continuing anyway"',
        "    break",
        "  fi",
        "done",
    ])


def bash_script(lines):
    return "\n".join(lines) + "\nexec bash -l\n"


def bash_remote_command(script_text, tab_id):
    """One-line remote command (no quotes needed) that writes and runs a script."""
    b64 = base64.b64encode(script_text.encode("utf-8")).decode("ascii")
    remote_file = f"$HOME/.mb_{file_safe(tab_id)}.sh"
    return f"echo {b64} | base64 -d > {remote_file} && bash -l {remote_file}"


def powershell_remote_command(script_text):
    b64 = base64.b64encode(script_text.encode("utf-16-le")).decode("ascii")
    return f"powershell -NoProfile -NoExit -EncodedCommand {b64}"


def ssh_args(device, config, tty=True, batch=False):
    ssh = config["ssh"]
    args = ["ssh"]
    if tty:
        args.append("-t")
    args += [
        "-i", os.path.expanduser(ssh["key_path"]),
        "-o", "IdentitiesOnly=yes",
        "-p", str(device["port"]),
    ]
    if batch:
        args += [
            "-o", "BatchMode=yes",
            "-o", f"ConnectTimeout={int(ssh['connect_timeout_seconds'])}",
        ]
    for option in ssh.get("extra_options", []):
        args += ["-o", option]
    args.append(f"{device['user']}@{device['host']}")
    return args


def remote_tab(title, device, config, kind, script_lines):
    """Build a tab that opens an SSH session and runs script_lines remotely."""
    if kind["platform"] == "bash":
        remote_text = bash_script(script_lines)
        command = bash_remote_command(remote_text, title)
    else:
        remote_text = "\n".join(script_lines) + "\n"
        command = powershell_remote_command(remote_text)

    args = ssh_args(device, config) + [command]
    invocation = "& " + " ".join(ps_quote(a) for a in args)
    script = (
        ps_header(title)
        + f"Write-Host {ps_quote('[launcher] connecting to ' + device['user'] + '@' + device['host'])}\n"
        + invocation + "\n"
        + "Write-Host '[launcher] SSH session ended.'\n"
    )
    return Tab(title, script, str(ROOT), remote_text)


FILES_TEMPLATE = r"""$Host.UI.RawUI.WindowTitle = @@TITLE@@
Set-Location @@WORKDIR@@
$MB_KEY = @@KEY@@
$MB_USER = @@USER@@
$MB_HOST = @@HOST@@
$MB_PORT = @@PORT@@
$MB_REMOTE_DIR = @@REMOTE_DIR@@

function push {
    param([Parameter(Mandatory=$true)][string]$File, [string]$Remote)
    if (-not (Test-Path $File)) { Write-Host "File not found: $File" -ForegroundColor Red; return }
    if (-not $Remote) { $Remote = "$MB_REMOTE_DIR/" + (Split-Path $File -Leaf) }
    & scp -i $MB_KEY -o IdentitiesOnly=yes -P $MB_PORT $File "${MB_USER}@${MB_HOST}:${Remote}"
}

function pull {
    param([Parameter(Mandatory=$true)][string]$Remote, [string]$Local = '.')
    if ($Remote -notmatch '^(~|/|[A-Za-z]:)') { $Remote = "$MB_REMOTE_DIR/$Remote" }
    & scp -i $MB_KEY -o IdentitiesOnly=yes -P $MB_PORT "${MB_USER}@${MB_HOST}:${Remote}" $Local
}

function rsh {
    & ssh -i $MB_KEY -o IdentitiesOnly=yes -p $MB_PORT "${MB_USER}@${MB_HOST}" @args
}

Write-Host ""
Write-Host "File transfer for @@NAME@@  (${MB_USER}@${MB_HOST}:${MB_PORT})" -ForegroundColor Cyan
Write-Host "  Local folder : $PWD"
Write-Host "  Remote folder: $MB_REMOTE_DIR"
Write-Host "  push app.py                    -> copies to the remote folder"
Write-Host "  push app.py ~/other/app.py     -> explicit remote path"
Write-Host "  pull app.py                    -> copies from the remote folder to here"
Write-Host "  rsh <command>                  -> run one remote command"
Write-Host ""
"""


def files_tab(device, config, kind):
    name = device["name"]
    workdir = str(ROOT / name)
    remote_dir = device.get("remote_dir") or kind["remote_dir"]
    values = {
        "@@TITLE@@": ps_quote(f"FILES_{name}"),
        "@@WORKDIR@@": ps_quote(workdir),
        "@@KEY@@": ps_quote(os.path.expanduser(config["ssh"]["key_path"])),
        "@@USER@@": ps_quote(device["user"]),
        "@@HOST@@": ps_quote(device["host"]),
        "@@PORT@@": str(int(device["port"])),
        "@@REMOTE_DIR@@": ps_quote(remote_dir),
        "@@NAME@@": name,
    }
    script = FILES_TEMPLATE
    for key, value in values.items():
        script = script.replace(key, value)
    return Tab(f"FILES_{name}", script, workdir)


# --------------------------------------------------------------------------
# Plan building (pure)
# --------------------------------------------------------------------------

def build_remote_window(device, config, caps):
    name = device["name"]
    kind = config["kinds"][device["kind"]]
    window = Window(f"MB-{name}")
    prefix = f"SSHD_{name}_"

    # Capabilities that need their own process (e.g. the llama.cpp server).
    process_caps = [
        (cap, caps[cap]) for cap in device.get("capabilities", [])
        if cap in caps and caps[cap].get("lines")
    ]

    # 1) worker tab. It waits for every capability's readiness check first.
    worker_lines = []
    if kind["platform"] == "bash":
        for cap, spec in process_caps:
            if spec.get("ready_check"):
                worker_lines.append(wait_block(
                    spec["ready_check"],
                    spec.get("ready_timeout_seconds", 120),
                    f"{cap} server",
                ))
        # Honour the per-device remote directory saved by Device Fleet.
        configured_worker_lines = list(kind["worker_lines"])
        remote_dir = device.get("remote_dir") or kind.get("remote_dir", "~/meshbrain_worker")
        configured_worker_lines = [
            line.replace("cd ~/meshbrain_worker", f"cd {remote_dir}")
            for line in configured_worker_lines
        ]
        worker_lines += configured_worker_lines
    else:
        # New remote Windows workers are deployed into their own directory and
        # virtual environment. Older profile entries keep their configured path.
        remote_dir = device.get("remote_dir") or kind.get("remote_dir", "C:/MeshBrain")
        worker_lines = [
            f"Set-Location {ps_quote(remote_dir)}",
            r"if (Test-Path '.\.venv\Scripts\python.exe') { & .\.venv\Scripts\python.exe windows_worker.py } else { python windows_worker.py }",
        ]
    window.tabs.append(
        remote_tab(prefix + kind["worker_tab"], device, config, kind, worker_lines)
    )

    # 2) one tab per capability process (skipped with a message if already running).
    for cap, spec in process_caps:
        lines = list(spec["lines"])
        if kind["platform"] == "bash" and spec.get("ready_check"):
            hint = spec.get("stop_hint", "stop it, then restart this tab")
            lines = [
                f"if {spec['ready_check']}; then",
                f'  echo "[launcher] {cap} server is ALREADY running - not starting another."',
                f'  echo "[launcher] To restart it: {hint}  (if it keeps answering, exit Termux completely and reopen it)"',
                "else",
            ] + lines + ["fi"]
        window.tabs.append(
            remote_tab(prefix + spec.get("tab", cap), device, config, kind, lines)
        )

    # 3) free terminals: always at least three SSH tabs in total.
    ssh_tab_count = len(window.tabs)
    if ssh_tab_count < 2:
        ssh_tab_count += 1
        window.tabs.append(
            remote_tab(prefix + f"Terminal{ssh_tab_count}", device, config, kind, [])
        )
    ssh_tab_count += 1
    window.tabs.append(
        remote_tab(prefix + f"Terminal{ssh_tab_count}", device, config, kind, [])
    )

    # 4) file transfer tab.
    window.tabs.append(files_tab(device, config, kind))
    return window


def local_worker_tab(device, config):
    title = f"WORKER_{device['name']}_local"
    return Tab(
        title,
        local_script(title, str(ROOT), config["local_worker"]["command"]),
        str(ROOT),
    )


def coordinator_tab(config):
    title = config["coordinator"]["title"]
    return Tab(
        title,
        local_script(title, str(ROOT), config["coordinator"]["command"]),
        str(ROOT),
    )


def build_plan(profile, config):
    """Return (coordinator_tab, [local worker tabs], [remote Windows])."""
    caps = all_capabilities(config, profile)
    local_tabs = []
    remote_windows = []
    for device in profile["workers"]:
        if device["location"] == "local":
            local_tabs.append(local_worker_tab(device, config))
        else:
            remote_windows.append(build_remote_window(device, config, caps))
    return coordinator_tab(config), local_tabs, remote_windows


# --------------------------------------------------------------------------
# Windows Terminal launching
# --------------------------------------------------------------------------

def find_windows_terminal(config):
    """Locate wt.exe. shutil.which can miss the Store 'app execution alias',
    so also look in the WindowsApps folder with lexists (does not follow the alias)."""
    if not config["terminal"].get("use_windows_terminal", True):
        return None
    candidates = []
    configured = config["terminal"].get("windows_terminal_path")
    if configured:
        candidates.append(configured)
    found = shutil.which("wt.exe") or shutil.which("wt")
    if found:
        candidates.append(found)
    local = os.environ.get("LOCALAPPDATA")
    if local:
        candidates.append(os.path.join(local, "Microsoft", "WindowsApps", "wt.exe"))
    for candidate in candidates:
        if os.path.lexists(candidate):
            return candidate
    return None


def wt_args(window_name, tab, script_path, wt_path="wt.exe"):
    return [
        wt_path, "-w", window_name,
        "new-tab",
        "--title", tab.title,
        "--suppressApplicationTitle",
        "-d", tab.workdir,
        "powershell.exe", "-NoLogo", "-NoExit",
        "-ExecutionPolicy", "Bypass",
        "-File", str(script_path),
    ]


def write_script(window_name, tab):
    GENERATED_DIR.mkdir(parents=True, exist_ok=True)
    path = GENERATED_DIR / f"{file_safe(window_name)}__{file_safe(tab.title)}.ps1"
    # utf-8-sig so Windows PowerShell 5.1 reads non-ASCII paths correctly.
    path.write_text(tab.script, encoding="utf-8-sig")
    return path


def launch_tab(window_name, tab, config, dry_run=False):
    script_path = write_script(window_name, tab)
    if not dry_run:
        Path(tab.workdir).mkdir(parents=True, exist_ok=True)
    wt_path = find_windows_terminal(config)
    use_wt = wt_path is not None

    if use_wt:
        command = wt_args(window_name, tab, script_path, wt_path)
    else:
        command = [
            "powershell.exe", "-NoLogo", "-NoExit",
            "-ExecutionPolicy", "Bypass", "-File", str(script_path),
        ]

    print(f"  [{window_name}] tab '{tab.title}'")
    if dry_run:
        print("      " + " ".join(command))
        return

    flags = getattr(subprocess, "CREATE_NEW_CONSOLE", 0) if not use_wt else 0
    subprocess.Popen(command, cwd=tab.workdir, creationflags=flags)
    time.sleep(config["terminal"]["tab_open_delay_seconds"])


# --------------------------------------------------------------------------
# Interactive input
# --------------------------------------------------------------------------

def ask(prompt, default=None, validator=None, error="Invalid value."):
    while True:
        suffix = f" [{default}]" if default not in (None, "") else ""
        raw = input(f"{prompt}{suffix}: ").strip()
        value = raw if raw else (default if default is not None else "")
        if validator is None or validator(value):
            return value
        print("  " + error)


def ask_int(prompt, default=None, minimum=0, maximum=99):
    def check(value):
        try:
            return minimum <= int(value) <= maximum
        except (TypeError, ValueError):
            return False
    return int(ask(prompt, default, check, f"Enter a whole number {minimum}-{maximum}."))


def ask_yes_no(prompt, default=True):
    hint = "Y/n" if default else "y/N"
    while True:
        raw = input(f"{prompt} [{hint}]: ").strip().lower()
        if not raw:
            return default
        if raw in ("y", "yes"):
            return True
        if raw in ("n", "no"):
            return False


# --------------------------------------------------------------------------
# SSH access (key install, connectivity check)
# --------------------------------------------------------------------------

def ensure_key(config):
    key = Path(os.path.expanduser(config["ssh"]["key_path"]))
    if key.exists():
        return key
    key.parent.mkdir(parents=True, exist_ok=True)
    print(f"  Creating a dedicated SSH key: {key}")
    subprocess.run(
        ["ssh-keygen", "-t", "ed25519", "-N", "", "-q",
         "-C", "meshbrain-launcher", "-f", str(key)],
        check=True,
    )
    return key


def ssh_test(device, config):
    """Return (ok, reason, detail). reason: ok | auth | network | other."""
    command = ssh_args(device, config, tty=False, batch=True) + ["echo mb_ok"]
    try:
        result = subprocess.run(
            command, capture_output=True, text=True,
            timeout=config["ssh"]["connect_timeout_seconds"] + 15,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return False, "network", str(error)

    if result.returncode == 0 and "mb_ok" in result.stdout:
        return True, "ok", ""
    stderr = (result.stderr or "").strip()
    lowered = stderr.lower()
    if "permission denied" in lowered:
        return False, "auth", stderr
    if any(text in lowered for text in (
        "timed out", "no route", "refused", "could not resolve", "unreachable",
    )):
        return False, "network", stderr
    return False, "other", stderr


def key_install_script(platform, public_key):
    if platform == "bash":
        return (
            "mkdir -p ~/.ssh && chmod 700 ~/.ssh && touch ~/.ssh/authorized_keys && "
            f"(grep -qxF '{public_key}' ~/.ssh/authorized_keys || "
            f"echo '{public_key}' >> ~/.ssh/authorized_keys) && "
            "chmod 600 ~/.ssh/authorized_keys && echo mb_key_ok"
        )
    # Windows OpenSSH: administrators use a different file with strict ACLs.
    # NOTE: not verified on a real remote Windows PC yet.
    body = f"""
$pub = {ps_quote(public_key)}
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if ($isAdmin) {{ $f = Join-Path $env:ProgramData 'ssh\\administrators_authorized_keys' }}
else {{ New-Item -ItemType Directory -Force "$env:USERPROFILE\\.ssh" | Out-Null; $f = "$env:USERPROFILE\\.ssh\\authorized_keys" }}
if (-not (Test-Path $f)) {{ New-Item -ItemType File -Force $f | Out-Null }}
if (-not (Select-String -Path $f -SimpleMatch -Pattern $pub -Quiet)) {{ Add-Content -Path $f -Value $pub }}
if ($isAdmin) {{ icacls $f /inheritance:r /grant 'Administrators:F' /grant 'SYSTEM:F' | Out-Null }}
Write-Output mb_key_ok
"""
    # Key installation is a one-shot command over Paramiko, not a persistent
    # interactive terminal. Remove -NoExit so the remote process terminates and
    # Paramiko can observe the mb_key_ok marker.
    return powershell_remote_command(body).replace("-NoProfile -NoExit", "-NoProfile -NonInteractive", 1)


def install_key_with_password(device, config, public_key, password):
    try:
        import paramiko
    except ImportError:
        print("  The 'paramiko' package is needed to install the key with a password.")
        if ask_yes_no("  Install it now with pip?", True):
            subprocess.run([sys.executable, "-m", "pip", "install", "paramiko"], check=True)
            import paramiko  # noqa: F811
        else:
            raise RuntimeError("paramiko not available")

    kind = config["kinds"][device["kind"]]
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        client.connect(
            device["host"], port=int(device["port"]), username=device["user"],
            password=password, look_for_keys=False, allow_agent=False, timeout=10,
        )
        _, stdout, stderr = client.exec_command(
            key_install_script(kind["platform"], public_key), timeout=30
        )
        output = stdout.read().decode(errors="replace")
        if "mb_key_ok" not in output:
            raise RuntimeError(stderr.read().decode(errors="replace") or "key install failed")
    finally:
        client.close()


def ensure_ssh_access(device, config):
    """Make sure key-based SSH works. Returns True, or False if skipped."""
    key = ensure_key(config)
    public_key = Path(str(key) + ".pub").read_text(encoding="utf-8").strip()
    label = f"{device['user']}@{device['host']}:{device['port']}"
    key_attempted = False

    while True:
        ok, reason, detail = ssh_test(device, config)
        if ok:
            print(f"  [OK] SSH connected: {label}")
            return True

        if reason == "auth" and not key_attempted:
            key_attempted = True
            password = getpass.getpass(
                f"  Password for {label} (used once to install the key, never saved): "
            )
            try:
                install_key_with_password(device, config, public_key, password)
                print("  Key installed.")
                continue
            except Exception as error:  # noqa: BLE001 - show any failure to the user
                print(f"  Could not install the key: {error}")
                print("  Manual alternative (type the password when asked):")
                print(
                    f'    Get-Content "{key}.pub" | ssh -p {device["port"]} '
                    f'{device["user"]}@{device["host"]} '
                    f'"mkdir -p ~/.ssh && cat >> ~/.ssh/authorized_keys"'
                )
        else:
            print(f"  [FAILED] {label}: {reason}")
            if detail:
                print("   " + detail.splitlines()[-1])
            if reason == "network":
                print("   Check: phone on the same Wi-Fi? Termux open and `sshd` running? IP changed?")

        choice = ask(
            "  [r]etry / [i]p-port change / [s]kip this device / [q]uit",
            "r", lambda v: v.lower() in ("r", "i", "s", "q"),
        ).lower()
        if choice == "q":
            raise SystemExit(1)
        if choice == "s":
            return False
        if choice == "i":
            device["host"] = ask("  New IP/host", device["host"], valid_host, "Invalid host.")
            device["port"] = ask_int("  Port", device["port"], 1, 65535)
            label = f"{device['user']}@{device['host']}:{device['port']}"
            key_attempted = False


# --------------------------------------------------------------------------
# Profile collection
# --------------------------------------------------------------------------

def collect_capabilities(device, config, profile):
    caps = all_capabilities(config, profile)
    print(f"\n  Known capabilities: {', '.join(sorted(caps))}")
    count = ask_int(f"  How many capabilities does '{device['name']}' have?", 2, 0, 20)
    chosen = []
    for index in range(1, count + 1):
        name = ask(
            f"    Capability {index} name", None,
            lambda v: valid_name(v), "Use letters, digits, - or _.",
        ).lower()
        if name not in caps:
            print(f"    '{name}' is new. Define it once; it is saved for next time.")
            command = ask(
                "    Command to run in its own tab (blank = no separate process)", ""
            )
            tasks = ask("    Task type(s) it enables, comma-separated (blank = unknown)", "")
            spec = {"description": "user-defined", "tab": name}
            if command:
                spec["lines"] = [command]
            spec["tasks"] = [t.strip() for t in tasks.split(",") if t.strip()]
            profile.setdefault("custom_capabilities", {})[name] = spec
            caps[name] = spec
        if name not in chosen:
            chosen.append(name)
    device["capabilities"] = chosen


def collect_profile(config, dry_run=False):
    profile = {"version": 1, "workers": [], "custom_capabilities": {}}
    count = ask_int("How many workers in total?", 3, 1, 20)
    local_taken = False

    for index in range(1, count + 1):
        print(f"\n--- Worker {index} of {count} ---")
        names = {w["name"] for w in profile["workers"]}
        name = ask(
            "Worker name (used for window titles and folders)", None,
            lambda v: valid_name(v) and v not in names,
            "Use 1-32 letters, digits, - or _ (must be unique).",
        )
        local = ask_yes_no(f"Is '{name}' on THIS PC (local)?", default=not local_taken)
        if local:
            local_taken = True
            profile["workers"].append({"name": name, "location": "local", "kind": "pc"})
            continue

        kind_name = ask(
            "Device type (phone/pc)", "phone",
            lambda v: v in config["kinds"], "Type 'phone' or 'pc'.",
        )
        kind = config["kinds"][kind_name]
        device = {
            "name": name,
            "location": "remote",
            "kind": kind_name,
            "user": ask("SSH username (e.g. u0_a387 on Termux)", None, bool, "Required."),
            "host": ask("IP address or hostname", None, valid_host, "Invalid host."),
            "port": ask_int("SSH port", kind["default_port"], 1, 65535),
            "remote_dir": ask("Remote folder for file transfer", kind["remote_dir"]),
            "capabilities": [],
        }
        if not dry_run:
            print("  Establishing SSH access ...")
            if not ensure_ssh_access(device, config):
                print(f"  Skipping '{name}'.")
                continue
        if kind_name == "phone":
            collect_capabilities(device, config, profile)
        profile["workers"].append(device)

    return profile


def load_profile():
    try:
        profile = load_json(PROFILE_PATH)
    except (OSError, ValueError):
        return None
    if not isinstance(profile.get("workers"), list) or not profile["workers"]:
        return None
    return profile


def describe_profile(profile, config):
    caps = all_capabilities(config, profile)
    lines = []
    for w in profile["workers"]:
        if w["location"] == "local":
            lines.append(f"  - {w['name']}: local PC worker")
        else:
            lines.append(
                f"  - {w['name']}: {w['kind']} {w['user']}@{w['host']}:{w['port']} "
                f"capabilities={','.join(w.get('capabilities', [])) or '-'} "
                f"-> tasks {expected_tasks(w, caps) or '-'}"
            )
    return "\n".join(lines)


# --------------------------------------------------------------------------
# Network readiness / verification
# --------------------------------------------------------------------------

def http_ok(url, timeout=2.0):
    try:
        with urlopen(url, timeout=timeout) as response:
            return 200 <= response.status < 300
    except (URLError, OSError, ValueError):
        return False


def wait_http(url, timeout, poll=1.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if http_ok(url):
            return True
        time.sleep(poll)
    return False


def stop_listener_on_port(port):
    """Show and (after confirmation) stop whatever listens on `port` (Windows)."""
    query = (
        f"Get-NetTCPConnection -LocalPort {int(port)} -State Listen -ErrorAction SilentlyContinue "
        "| ForEach-Object { $p = Get-Process -Id $_.OwningProcess -ErrorAction SilentlyContinue; "
        "'{0}|{1}' -f $_.OwningProcess, $p.ProcessName }"
    )
    result = subprocess.run(
        ["powershell.exe", "-NoProfile", "-Command", query],
        capture_output=True, text=True, timeout=20,
    )
    entries = [line.strip() for line in result.stdout.splitlines() if "|" in line]
    if not entries:
        print(f"  Nothing is listening on port {port}.")
        return True
    for entry in entries:
        print(f"  Listening on port {port}: PID {entry.split('|')[0]} ({entry.split('|')[1]})")
    if not ask_yes_no("  Stop these process(es) so a visible coordinator can start?", False):
        return False
    for entry in entries:
        subprocess.run(
            ["powershell.exe", "-NoProfile", "-Command",
             f"Stop-Process -Id {int(entry.split('|')[0])} -Force"],
            capture_output=True, text=True, timeout=20,
        )
    time.sleep(1.5)
    return True


def stop_remote(profile, config):
    """Send a stop signal to the worker/LLM processes on every remote device."""
    for device in profile["workers"]:
        if device["location"] != "remote":
            continue
        kind = config["kinds"][device["kind"]]
        lines = kind.get("stop_lines")
        label = f"{device['name']} ({device['user']}@{device['host']})"
        if not lines:
            print(f"  {label}: no stop command configured for type '{device['kind']}' - skipped.")
            continue
        script = "\n".join(lines) + "\n"
        command = ssh_args(device, config, tty=False, batch=True) + [
            bash_remote_command(script, "stop")
        ]
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=30)
            output = (result.stdout or result.stderr or "").strip()
            print(f"  {label}: {'ok' if result.returncode == 0 else 'exit ' + str(result.returncode)} {output}")
        except (OSError, subprocess.TimeoutExpired) as error:
            print(f"  {label}: failed ({error})")


def fetch_nodes(base_url):
    try:
        with urlopen(base_url + "/nodes", timeout=3) as response:
            return json.loads(response.read().decode("utf-8")).get("nodes", [])
    except (URLError, OSError, ValueError):
        return []


def local_ips():
    ips = {"127.0.0.1"}
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ips.add(info[4][0])
    except OSError:
        pass
    try:
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        probe.connect(("10.255.255.255", 1))   # UDP connect sends no traffic
        ips.add(probe.getsockname()[0])
        probe.close()
    except OSError:
        pass
    return ips


def node_host(node):
    from urllib.parse import urlparse
    return urlparse(node.get("base_url", "")).hostname


def match_node(device, nodes, ips):
    for node in nodes:
        host = node_host(node)
        if device["location"] == "local" and host in ips:
            return node
        if device["location"] == "remote" and host == device["host"]:
            return node
    return None


def verify(profile, config, base_url, dry_run=False):
    if dry_run:
        return
    caps = all_capabilities(config, profile)
    ips = local_ips()
    timeout = config["verify"]["timeout_seconds"]
    poll = config["verify"]["poll_seconds"]
    deadline = time.time() + timeout
    print(f"\nWaiting up to {timeout}s for workers to register ...")

    rows = []
    while True:
        nodes = fetch_nodes(base_url)
        rows = []
        all_good = True
        for device in profile["workers"]:
            node = match_node(device, nodes, ips)
            wanted = expected_tasks(device, caps)
            if node is None:
                rows.append((device["name"], "-", "not registered", "-", ""))
                all_good = False
                continue
            have = node.get("tasks", [])
            missing = [t for t in wanted if t not in have]
            status = node.get("status", "?")
            note = f"MISSING: {', '.join(missing)}" if missing else "ok"
            if missing or status != "online":
                all_good = False
            rows.append((device["name"], node.get("node_id", "?"), status,
                         ",".join(have), note))
        if all_good or time.time() >= deadline:
            break
        time.sleep(poll)

    print(f"\n{'WORKER':<14}{'NODE ID':<20}{'STATUS':<16}{'TASKS':<22}CHECK")
    for row in rows:
        print(f"{row[0]:<14}{row[1]:<20}{row[2]:<16}{row[3]:<22}{row[4]}")
    if all(r[4] == "ok" for r in rows):
        print("\nMeshBrain is READY.")
    else:
        print("\nSome workers are not ready. Check their tabs; a worker that registered "
              "before its LLM server was healthy must be restarted (restart its app.py tab).")


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------

def main(argv=None):
    parser = argparse.ArgumentParser(description="Start the whole MeshBrain cluster.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print what would be opened; start nothing, contact nothing.")
    parser.add_argument("--reconfigure", action="store_true",
                        help="Ignore the saved setup and ask all questions again.")
    parser.add_argument("--yes", action="store_true",
                        help="Use the saved setup without asking.")
    parser.add_argument("--restart-coordinator", action="store_true",
                        help="Stop a coordinator that is already running and start a visible one.")
    parser.add_argument("--stop-remote", action="store_true",
                        help="Stop app.py / llama-server on every saved remote device, then exit.")
    parser.add_argument("--no-verify", action="store_true",
                        help="Do not wait for workers to register.")
    args = parser.parse_args(argv)

    config = load_json(CONFIG_PATH)
    base_url = coordinator_url(config)

    if args.stop_remote:
        saved = load_profile()
        if saved is None:
            print("No saved setup found.")
            return 1
        print("Stopping remote workers ...")
        stop_remote(saved, config)
        print("Done. If a port is still in use afterwards, exit Termux completely and reopen it.")
        return 0

    print("=" * 60)
    print(" MeshBrain launcher")
    print("=" * 60)
    wt_found = find_windows_terminal(config)
    if wt_found:
        print(f"Terminal: Windows Terminal ({wt_found})")
    else:
        print("Terminal: Windows Terminal NOT found - using separate PowerShell windows "
              "(set terminal.windows_terminal_path in launcher_config.json to fix).")

    # 1) Coordinator first.
    coord = coordinator_tab(config)
    health_url = base_url + config["coordinator"]["health_path"]
    already_running = (not args.dry_run) and http_ok(health_url)
    if already_running and args.restart_coordinator:
        port = base_url.rsplit(":", 1)[1]
        if stop_listener_on_port(port):
            already_running = False
    if already_running:
        print(f"Coordinator is ALREADY running at {base_url} (started earlier, so it has no "
              "window from this launcher). Not starting another. To get a visible one, "
              "run again with --restart-coordinator.")
    else:
        print("Starting coordinator ...")
        launch_tab(config["coordinator"]["window"], coord, config, args.dry_run)
        if not args.dry_run:
            if wait_http(health_url, config["coordinator"]["start_timeout_seconds"]):
                print(f"Coordinator is up at {base_url}.")
            else:
                print("Coordinator did not answer in time. Check the COORDINATOR tab.")
                if not ask_yes_no("Continue anyway?", False):
                    return 1

    # 2) Setup: reuse the saved profile or ask.
    profile = None if args.reconfigure else load_profile()
    if profile is not None:
        print("\nSaved setup found:")
        print(describe_profile(profile, config))
        if not (args.yes or ask_yes_no("Use this saved setup?", True)):
            profile = None
    if profile is None:
        profile = collect_profile(config, args.dry_run)
        if not args.dry_run:
            save_json(PROFILE_PATH, profile)
            print(f"\nSetup saved to {PROFILE_PATH} (no passwords stored).")
    elif not args.dry_run:
        # Saved setup: still make sure SSH works (IPs can change).
        for device in list(profile["workers"]):
            if device["location"] == "remote":
                print(f"\nChecking SSH to '{device['name']}' ...")
                if not ensure_ssh_access(device, config):
                    profile["workers"].remove(device)
        save_json(PROFILE_PATH, profile)

    # 3) Local workers (Ollama is a background service; just warn if absent).
    _, local_tabs, remote_windows = build_plan(profile, config)
    if local_tabs and not args.dry_run:
        if not http_ok(config["local_worker"]["ollama_url"]):
            print("WARNING: Ollama is not answering on this PC; "
                  "summarization on the local worker will fail.")
    for tab in local_tabs:
        launch_tab(config["coordinator"]["window"], tab, config, args.dry_run)

    # 4) Remote workers: one named window per device.
    for window in remote_windows:
        print(f"\nOpening {window.name} ...")
        for tab in window.tabs:
            launch_tab(window.name, tab, config, args.dry_run)

    # 5) Verify registration.
    if not args.no_verify:
        verify(profile, config, base_url, args.dry_run)
    if args.dry_run:
        print("\n(dry run) Nothing was started. Generated scripts are in:", GENERATED_DIR)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nCancelled.")
        sys.exit(130)