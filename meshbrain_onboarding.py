"""Automated SSH-based worker onboarding for the MeshBrain Control Center.

The coordinator uses the existing MeshBrain Launcher SSH key/configuration and
its saved profile. Credentials are never accepted from the browser or written
to job/profile logs. The coordinator's cluster token is copied only over the
configured SSH/SCP channel into the new worker's local configuration file.
"""
from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import tempfile
import threading
import time
import uuid
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable


_NODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$")
_HOST_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.-]{0,252}$")
_USER_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_ANDROID_DIR_RE = re.compile(r"^~/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*$")
_WINDOWS_DIR_RE = re.compile(r"^[A-Za-z]:[/\\][A-Za-z0-9_.\\/-]+$")


class OnboardingError(RuntimeError):
    pass


def validate_onboarding_request(payload: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ValueError("Request body must be a JSON object.")
    platform = str(payload.get("platform") or "").strip().lower()
    if platform not in {"android", "windows"}:
        raise ValueError("Choose Android / Termux or Windows PC.")
    node_id = str(payload.get("node_id") or "").strip()
    host = str(payload.get("host") or "").strip()
    user = str(payload.get("ssh_user") or "").strip()
    if not _NODE_RE.fullmatch(node_id):
        raise ValueError("Node ID must be 1–32 letters, digits, underscores or hyphens, and start with a letter or digit.")
    if not _HOST_RE.fullmatch(host):
        raise ValueError("Enter a valid IPv4 address or hostname. IPv6 literals are not supported by this onboarding form.")
    if not _USER_RE.fullmatch(user):
        raise ValueError("SSH username may contain letters, digits, dots, underscores and hyphens.")
    try:
        ssh_port = int(payload.get("ssh_port", 8022 if platform == "android" else 22))
        worker_port = int(payload.get("worker_port", 5001 if platform == "android" else 5002))
    except (TypeError, ValueError):
        raise ValueError("SSH and worker ports must be integers.")
    if not 1 <= ssh_port <= 65535 or not 1 <= worker_port <= 65535:
        raise ValueError("Ports must be between 1 and 65535.")
    remote_dir = str(payload.get("remote_dir") or ("~/meshbrain_worker" if platform == "android" else "C:/MeshBrainWorker")).strip()
    if platform == "android" and (not _ANDROID_DIR_RE.fullmatch(remote_dir) or any(part in {".", ".."} for part in remote_dir[2:].split("/"))):
        raise ValueError("Android remote directory must be a simple path under the Termux home directory, for example ~/meshbrain_worker.")
    if platform == "windows" and (not _WINDOWS_DIR_RE.fullmatch(remote_dir) or any(part in {".", ".."} for part in re.split(r"[/\\]", remote_dir[3:]))):
        raise ValueError("Windows remote directory must be an absolute drive path, for example C:/MeshBrainWorker.")
    return {
        "platform": platform,
        "node_id": node_id,
        "host": host,
        "ssh_user": user,
        "ssh_port": ssh_port,
        "worker_port": worker_port,
        "remote_dir": remote_dir,
    }


class OnboardingManager:
    """Runs one deployment job at a time and exposes safe progress snapshots."""

    def __init__(self, project_root: Path, nodes_provider: Callable[[], list[dict[str, Any]]]):
        self.project_root = Path(project_root).resolve()
        self.nodes_provider = nodes_provider
        self._lock = threading.RLock()
        self._jobs: dict[str, dict[str, Any]] = {}
        self._active_nodes: set[str] = set()

    def _snapshot(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._jobs.get(job_id)
            return dict(job) if job else None

    def _update(self, job_id: str, **values: Any) -> None:
        with self._lock:
            if job_id in self._jobs:
                self._jobs[job_id].update(values)
                self._jobs[job_id]["updated_at"] = time.time()

    def _launcher(self):
        import meshbrain_launcher as launcher
        return launcher

    def _device(self, data: dict[str, Any]) -> dict[str, Any]:
        kind = "phone" if data["platform"] == "android" else "pc"
        return {
            "name": data["node_id"],
            "location": "remote",
            "kind": kind,
            "user": data["ssh_user"],
            "host": data["host"],
            "port": data["ssh_port"],
            "remote_dir": data["remote_dir"],
            "capabilities": ["ocr"],
        }

    def saved_connections(self) -> list[dict[str, Any]]:
        """Return reusable SSH connection details from the Launcher profile.

        Secrets and private-key paths are deliberately excluded. This endpoint
        only serves the loopback-only Dashboard.
        """
        launcher = self._launcher()
        profile_path = self.project_root / "launcher" / "launcher_profile.json"
        try:
            profile = launcher.load_json(profile_path)
        except (OSError, ValueError):
            return []
        result = []
        for worker in profile.get("workers", []):
            if worker.get("location") != "remote":
                continue
            kind = worker.get("kind")
            platform = "android" if kind == "phone" else "windows" if kind == "pc" else None
            host = str(worker.get("host") or "").strip()
            user = str(worker.get("user") or "").strip()
            if not platform or not host or not user:
                continue
            result.append({
                "name": str(worker.get("name") or host),
                "platform": platform,
                "host": host,
                "ssh_user": user,
                "ssh_port": int(worker.get("port") or (8022 if platform == "android" else 22)),
                "remote_dir": str(worker.get("remote_dir") or ("~/meshbrain_worker" if platform == "android" else "C:/MeshBrainWorker")),
            })
        return sorted(result, key=lambda item: item["name"].lower())

    def launch_ssh_bootstrap(self, payload: dict[str, Any]) -> dict[str, Any]:
        data = validate_onboarding_request(payload)
        launcher = self._launcher()
        config = launcher.load_json(launcher.CONFIG_PATH)
        device = self._device(data)
        generated = launcher.GENERATED_DIR
        generated.mkdir(parents=True, exist_ok=True)
        helper_path = generated / f"onboard_ssh_{data['node_id']}.py"
        device_json = json.dumps(device, separators=(",", ":"))
        device_b64 = base64.b64encode(device_json.encode("utf-8")).decode("ascii")
        helper_path.write_text(
            "import base64, json, sys\n"
            "from pathlib import Path\n"
            # A script launched by filename gets launcher/generated as sys.path[0],
            # not the repository root. Add the root before importing the launcher.
            "PROJECT_ROOT = Path(__file__).resolve().parents[2]\n"
            "sys.path.insert(0, str(PROJECT_ROOT))\n"
            "import meshbrain_launcher as launcher\n"
            f"device = json.loads(base64.b64decode({device_b64!r}).decode('utf-8'))\n"
            "config = launcher.load_json(launcher.CONFIG_PATH)\n"
            "print('MeshBrain SSH key setup: the password is used once and is not saved.')\n"
            "ok = launcher.ensure_ssh_access(device, config)\n"
            "if not ok: raise SystemExit('SSH key setup was skipped.')\n"
            "print('SSH key authorization succeeded. Return to Device Fleet and click Test SSH connection.')\n"
            "input('Press Enter to close this setup window...')\n",
            encoding="utf-8",
        )
        title = f"ONBOARD_SSH_{data['node_id']}"
        tab = launcher.Tab(
            title,
            launcher.local_script(title, str(self.project_root), f'python "{helper_path}"'),
            str(self.project_root),
        )
        launcher.launch_tab(f"MB-ONBOARD-{data['node_id']}", tab, config, dry_run=False)
        return {"ok": True, "message": "Opened a visible PowerShell window for one-time SSH key authorization. Enter the device password there if prompted; it is never stored. When the window reports success, return here and test SSH again."}

    def check_ssh(self, payload: dict[str, Any]) -> dict[str, Any]:
        data = validate_onboarding_request(payload)
        launcher = self._launcher()
        config = launcher.load_json(launcher.CONFIG_PATH)
        key_path = Path(os.path.expanduser(config["ssh"]["key_path"]))
        if not key_path.is_file():
            raise OnboardingError(
                f"MeshBrain Launcher SSH key was not found at {key_path}. Run the existing launcher once to create its key and authorize this device."
            )
        device = self._device(data)
        ok, reason, detail = launcher.ssh_test(device, config)
        if not ok:
            if reason == "auth":
                message = "SSH reached the device, but key authentication is not configured. Use the existing MeshBrain Launcher once to install its public key; passwords are not collected or stored by the Dashboard."
            elif reason == "network":
                message = "SSH device is unreachable. Confirm its SSHD service, host/IP, port and LAN/VPN connectivity."
            else:
                message = "SSH check failed: " + (detail.splitlines()[-1] if detail else reason)
            raise OnboardingError(message)
        return {"ok": True, "node_id": data["node_id"], "platform": data["platform"], "message": f"SSH key authentication succeeded for {data['ssh_user']}@{data['host']}:{data['ssh_port']}."}

    def start(self, payload: dict[str, Any]) -> str:
        data = validate_onboarding_request(payload)
        with self._lock:
            nodes = self.nodes_provider() or []
            if any(node.get("node_id") == data["node_id"] for node in nodes):
                raise ValueError(f"Node ID '{data['node_id']}' already exists in the coordinator registry.")
            profile_path = self.project_root / "launcher" / "launcher_profile.json"
            if profile_path.is_file():
                profile = json.loads(profile_path.read_text(encoding="utf-8"))
                if any(worker.get("name") == data["node_id"] for worker in profile.get("workers", [])):
                    raise ValueError(f"Node ID '{data['node_id']}' already exists in the saved Launcher profile.")
            if data["node_id"] in self._active_nodes:
                raise ValueError(f"An onboarding job for '{data['node_id']}' is already active.")
            self._active_nodes.add(data["node_id"])
            job_id = uuid.uuid4().hex[:12]
            self._jobs[job_id] = {
                "job_id": job_id,
                "node_id": data["node_id"],
                "platform": data["platform"],
                "status": "queued",
                "step": "Queued for deployment",
                "progress": 0,
                "events": ["Deployment queued."],
                "created_at": time.time(),
                "updated_at": time.time(),
                "error": None,
                "registered": False,
            }
        thread = threading.Thread(target=self._run, args=(job_id, data), daemon=True, name=f"meshbrain-onboard-{data['node_id']}")
        thread.start()
        return job_id

    def get(self, job_id: str) -> dict[str, Any] | None:
        return self._snapshot(job_id)

    def _event(self, job_id: str, step: str, progress: int, status: str = "running") -> None:
        self._update(job_id, step=step, progress=progress, status=status)
        with self._lock:
            if job_id in self._jobs:
                events = self._jobs[job_id].setdefault("events", [])
                events.append(step)
                self._jobs[job_id]["events"] = events[-30:]

    def _run_cmd(self, command: list[str], timeout: int, label: str) -> str:
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=False)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise OnboardingError(f"{label} failed: {error}") from error
        output = "\n".join(part for part in (result.stdout, result.stderr) if part).strip()
        if result.returncode != 0:
            # Remote commands never print the generated config or cluster token.
            tail = output[-1200:] if output else f"exit code {result.returncode}"
            raise OnboardingError(f"{label} failed ({result.returncode}): {tail}")
        return output[-2000:]

    def _ssh_command(self, device: dict[str, Any], launcher, config: dict[str, Any], script: str) -> list[str]:
        if device["kind"] == "phone":
            encoded = base64.b64encode(script.encode("utf-8")).decode("ascii")
            remote = f"echo {encoded} | base64 -d | bash"
        else:
            encoded = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
            remote = f"powershell -NoProfile -NonInteractive -EncodedCommand {encoded}"
        return launcher.ssh_args(device, config, tty=False, batch=True) + [remote]

    def _scp(self, source: Path, device: dict[str, Any], config: dict[str, Any], remote_path: str) -> None:
        ssh = config["ssh"]
        command = ["scp", "-i", os.path.expanduser(ssh["key_path"]), "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes", "-o", f"ConnectTimeout={int(ssh['connect_timeout_seconds'])}", "-P", str(device["port"])]
        for option in ssh.get("extra_options", []):
            command.extend(["-o", option])
        command.extend([str(source), f"{device['user']}@{device['host']}:{remote_path}"])
        self._run_cmd(command, timeout=90, label=f"Transfer {source.name}")

    def _make_config(self, data: dict[str, Any]) -> dict[str, Any]:
        root_config = json.loads((self.project_root / "meshbrain_config.json").read_text(encoding="utf-8-sig"))
        token = root_config.get("cluster", {}).get("api_token")
        if not isinstance(token, str) or not token.strip() or "PASTE" in token or token == "YOUR_TOKEN":
            raise OnboardingError("Coordinator configuration does not contain a usable cluster API token.")
        worker = {"enabled": True, "node_id": data["node_id"], "port": data["worker_port"], "advertise_host": "auto"}
        result = {
            "cluster": {"coordinator_url": "auto", "api_token": token},
            "worker": worker,
            "ocr": root_config.get("ocr", {"engine": "tesseract", "language": "eng", "page_segmentation_mode": 6, "max_image_size_mb": 8}),
        }
        if data["platform"] == "windows":
            result["llm"] = root_config.get("llm", {"base_url": "http://127.0.0.1:11434", "model": "qwen2.5:1.5b-instruct"})
        return result

    def _source_files(self, data: dict[str, Any]) -> list[tuple[Path, str]]:
        root = self.project_root
        if data["platform"] == "android":
            files = [
                (root / "Samsung" / "app.py", "app.py"),
                (root / "Samsung" / "meshbrain_config.py", "meshbrain_config.py"),
                (root / "Samsung" / "meshbrain_discovery.py", "meshbrain_discovery.py"),
                (root / "Samsung" / "meshbrain_membership.py", "meshbrain_membership.py"),
                (root / "meshbrain_capabilities.py", "meshbrain_capabilities.py"),
                (root / "meshbrain_executor_registry.py", "meshbrain_executor_registry.py"),
            ]
        else:
            files = [(root / name, name) for name in (
                "windows_worker.py", "meshbrain_config.py", "meshbrain_discovery.py",
                "meshbrain_membership.py", "meshbrain_capabilities.py",
                "meshbrain_executor_registry.py", "meshbrain_llm.py", "meshbrain_vision.py",
            )]
        missing = [name for path, name in files if not path.is_file()]
        if missing:
            raise OnboardingError("Required worker source files are missing: " + ", ".join(missing))
        return files

    def _prepare_android(self, device: dict[str, Any], launcher, config: dict[str, Any], remote_dir: str) -> None:
        script = f'''set -e
pkg update -y
pkg install -y python tesseract curl
mkdir -p "$HOME/{remote_dir[2:]}"
python -m pip install flask requests zeroconf
'''
        self._run_cmd(self._ssh_command(device, launcher, config, script), timeout=600, label="Prepare Termux environment")

    def _prepare_windows(self, device: dict[str, Any], launcher, config: dict[str, Any], remote_dir: str, worker_port: int) -> str:
        """Prepare a Windows worker via an SCP-delivered PowerShell script.

        Transferring the script as a file avoids Windows OpenSSH/cmd command
        length limits. Returns the verified absolute Tesseract executable path.
        """
        safe_dir = remote_dir.replace("/", "\\")
        node_id = str(device["name"])
        remote_script_name = f".meshbrain_prepare_{node_id}.ps1"
        remote_script_path = f"{safe_dir}\\{remote_script_name}"
        remote_base = remote_dir.rstrip("/").rstrip("\\")
        remote_scp_path = f"{remote_base}/{remote_script_name}"

        create_dir_script = (
            "$ErrorActionPreference = 'Stop'\n"
            f"New-Item -ItemType Directory -Force -Path '{safe_dir}' | Out-Null\n"
        )
        self._run_cmd(
            self._ssh_command(device, launcher, config, create_dir_script),
            timeout=45,
            label="Create remote Windows worker directory",
        )

        prepare_script = r"""param(
    [Parameter(Mandatory=$true)][string]$Destination,
    [Parameter(Mandatory=$true)][int]$WorkerPort,
    [Parameter(Mandatory=$true)][string]$WorkerNodeId
)
$ErrorActionPreference = 'Stop'
New-Item -ItemType Directory -Force -Path $Destination | Out-Null

$python = Get-Command python -ErrorAction SilentlyContinue
if (-not $python) {
    $winget = Get-Command winget -ErrorAction SilentlyContinue
    if (-not $winget) { throw 'PYTHON_MISSING: Python is not installed and winget is unavailable. Install Python 3.10+ and retry.' }
    & winget install --id Python.Python.3.12 --exact --scope user --silent --accept-package-agreements --accept-source-agreements
    $wingetExit = $LASTEXITCODE
    $env:Path = [Environment]::GetEnvironmentVariable('Path','Machine') + ';' + [Environment]::GetEnvironmentVariable('Path','User') + ';' + $env:Path
    $python = Get-Command python -ErrorAction SilentlyContinue
    if (-not $python) { throw "PYTHON_INSTALL_FAILED: winget exit code $wingetExit; python was not found on PATH. Install Python 3.10+ and retry." }
}

function Find-MeshBrainTesseract {
    $command = Get-Command tesseract.exe -ErrorAction SilentlyContinue
    if ($command -and $command.Source -and (Test-Path -LiteralPath $command.Source -PathType Leaf)) { return $command.Source }
    $programFiles = [Environment]::GetFolderPath('ProgramFiles')
    $programFilesX86 = [Environment]::GetFolderPath('ProgramFilesX86')
    $localAppData = [Environment]::GetFolderPath('LocalApplicationData')
    $candidates = @(
        (Join-Path $programFiles 'Tesseract-OCR\tesseract.exe'),
        (Join-Path $programFilesX86 'Tesseract-OCR\tesseract.exe'),
        (Join-Path $localAppData 'Programs\Tesseract-OCR\tesseract.exe'),
        (Join-Path $localAppData 'Tesseract-OCR\tesseract.exe')
    )
    foreach ($candidate in $candidates) {
        if ($candidate -and (Test-Path -LiteralPath $candidate -PathType Leaf)) { return $candidate }
    }
    return $null
}

$tesseractExe = Find-MeshBrainTesseract
if (-not $tesseractExe) {
    $winget = Get-Command winget -ErrorAction SilentlyContinue
    if (-not $winget) { throw 'TESSERACT_MISSING: Tesseract is not installed and winget is unavailable. Install Tesseract OCR and retry.' }
    & winget install --id UB-Mannheim.TesseractOCR --exact --silent --accept-package-agreements --accept-source-agreements
    $wingetExit = $LASTEXITCODE
    $env:Path = [Environment]::GetEnvironmentVariable('Path','Machine') + ';' + [Environment]::GetEnvironmentVariable('Path','User') + ';' + $env:Path
    $tesseractExe = Find-MeshBrainTesseract
    if (-not $tesseractExe) { throw "TESSERACT_INSTALL_FAILED: winget exit code $wingetExit; tesseract.exe was not found in PATH or standard installation directories." }
}

$tesseractDir = Split-Path -Parent $tesseractExe
$userPath = [Environment]::GetEnvironmentVariable('Path','User')
$userParts = @($userPath -split ';' | Where-Object { $_ })
if (-not ($userParts | Where-Object { $_.TrimEnd([char]92) -ieq $tesseractDir.TrimEnd([char]92) })) {
    [Environment]::SetEnvironmentVariable('Path', (($userParts + $tesseractDir) -join ';'), 'User')
}
$env:Path = $tesseractDir + ';' + $env:Path
& $tesseractExe --version | Select-Object -First 1
if ($LASTEXITCODE -ne 0) { throw 'TESSERACT_VERIFY_FAILED: tesseract.exe was found but could not execute.' }

Set-Location -LiteralPath $Destination
$pythonExe = $python.Source
if (-not $pythonExe) { $pythonExe = $python.Path }
if (-not (Test-Path -LiteralPath (Join-Path $Destination '.venv\Scripts\python.exe'))) {
    & $pythonExe -m venv .venv
    if ($LASTEXITCODE -ne 0) { throw 'VENV_CREATE_FAILED' }
}
$venvPython = Join-Path $Destination '.venv\Scripts\python.exe'
& $venvPython -m pip install --upgrade pip
if ($LASTEXITCODE -ne 0) { throw 'PIP_UPGRADE_FAILED' }
& $venvPython -m pip install Flask requests psutil zeroconf
if ($LASTEXITCODE -ne 0) { throw 'DEPENDENCY_INSTALL_FAILED' }

try {
    New-NetFirewallRule -DisplayName "MeshBrain Worker $WorkerNodeId" -Direction Inbound -Action Allow -Protocol TCP -LocalPort $WorkerPort -RemoteAddress LocalSubnet -ErrorAction Stop | Out-Null
    Write-Output 'MB_FIREWALL_RULE=created'
} catch {
    Write-Output ('MB_FIREWALL_WARNING=' + $_.Exception.Message)
}
Write-Output ('MB_TESSERACT_EXE=' + $tesseractExe)
Write-Output 'MB_WINDOWS_PREPARED'
"""
        with tempfile.TemporaryDirectory(prefix="meshbrain-win-prepare-") as temp_dir:
            local_script = Path(temp_dir) / remote_script_name
            local_script.write_text(prepare_script, encoding="utf-8-sig")
            self._scp(local_script, device, config, remote_scp_path)
            invoke_script = (
                "$ErrorActionPreference = 'Stop'\n"
                "Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass -Force\n"
                f"& '{remote_script_path}' -Destination '{safe_dir}' -WorkerPort {int(worker_port)} -WorkerNodeId '{node_id}'\n"
                "if (-not $?) { throw 'WINDOWS_PREPARATION_SCRIPT_FAILED' }\n"
            )
            output = self._run_cmd(
                self._ssh_command(device, launcher, config, invoke_script),
                timeout=900,
                label="Prepare Windows worker environment",
            )

        match = re.search(r"(?m)^MB_TESSERACT_EXE=(.+)$", output)
        if not match:
            raise OnboardingError("Windows preparation did not return a verified Tesseract executable path.")
        return match.group(1).strip()

    def _profile_add(self, device: dict[str, Any]) -> None:
        launcher = self._launcher()
        path = self.project_root / "launcher" / "launcher_profile.json"
        try:
            profile = launcher.load_json(path)
        except (OSError, ValueError):
            profile = {"version": 1, "workers": [], "custom_capabilities": {}}
        workers = profile.setdefault("workers", [])
        workers[:] = [w for w in workers if w.get("name") != device["name"]]
        workers.append(device)
        launcher.save_json(path, profile)

    def _launch_worker(self, data: dict[str, Any], device: dict[str, Any], launcher, config: dict[str, Any]) -> None:
        kind = config["kinds"][device["kind"]]
        if data["platform"] == "android":
            remote_lines = [
                f"cd {data['remote_dir']}",
                "command -v termux-wake-lock >/dev/null 2>&1 && termux-wake-lock || true",
                f"python app.py",
            ]
            tab = launcher.remote_tab(f"SSHD_{data['node_id']}_app.py", device, config, kind, remote_lines)
        else:
            remote_lines = [
                f"Set-Location {launcher.ps_quote(data['remote_dir'])}",
                "& .\\.venv\\Scripts\\python.exe windows_worker.py",
            ]
            tab = launcher.remote_tab(f"SSHD_{data['node_id']}_windows_worker.py", device, config, kind, remote_lines)
        window_name = f"MB-{data['node_id']}"
        launcher.launch_tab(window_name, tab, config, dry_run=False)
        # Preserve the user's established launcher workflow: open a FILES tab
        # for future push/pull/rsh operations using the same SSH key/profile.
        files = launcher.files_tab(device, config, kind)
        launcher.launch_tab(window_name, files, config, dry_run=False)

    def _probe_worker_endpoint(self, base_url: str, expected_node_id: str) -> dict[str, Any]:
        """Verify that the coordinator can reach the deployed worker itself."""
        base = str(base_url or "").rstrip("/")
        if not base.startswith(("http://", "https://")):
            raise OnboardingError("The coordinator registry did not provide a valid worker base URL.")

        def get_json(path: str) -> dict[str, Any]:
            request = urllib.request.Request(
                base + path,
                headers={"Accept": "application/json", "User-Agent": "MeshBrain-Onboarding/1.0"},
                method="GET",
            )
            try:
                with urllib.request.urlopen(request, timeout=5) as response:
                    if response.status != 200:
                        raise OnboardingError(f"Worker endpoint {path} returned HTTP {response.status}.")
                    payload = json.loads(response.read(1024 * 1024).decode("utf-8"))
            except (OSError, urllib.error.URLError, TimeoutError) as error:
                raise OnboardingError(f"Coordinator cannot reach {base + path}: {error}") from error
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                raise OnboardingError(f"Worker endpoint {path} did not return valid JSON.") from error
            if not isinstance(payload, dict):
                raise OnboardingError(f"Worker endpoint {path} returned an invalid JSON object.")
            return payload

        health = get_json("/health")
        if health.get("node_id") != expected_node_id or health.get("status") != "online":
            raise OnboardingError(
                f"Worker health identity mismatch. Expected {expected_node_id}, received {health.get('node_id')!r}."
            )
        capabilities = get_json("/capabilities")
        if capabilities.get("node_id") != expected_node_id:
            raise OnboardingError("Worker capability document belongs to a different node ID.")
        tasks = capabilities.get("tasks", [])
        if not isinstance(tasks, list) or not all(isinstance(task, str) for task in tasks):
            raise OnboardingError("Worker advertised an invalid tasks list.")
        return {"node_id": expected_node_id, "tasks": sorted(set(tasks)), "base_url": base}

    def _run(self, job_id: str, data: dict[str, Any]) -> None:
        launcher = self._launcher()
        config = launcher.load_json(launcher.CONFIG_PATH)
        device = self._device(data)
        saved_profile = False
        try:
            self._event(job_id, "Checking saved MeshBrain SSH key and remote access", 5)
            self.check_ssh(data)
            source_files = self._source_files(data)
            worker_config = self._make_config(data)
            with tempfile.TemporaryDirectory(prefix="meshbrain-onboard-") as temp_dir:
                staging = Path(temp_dir)
                config_file = staging / "meshbrain_config.json"
                config_file.write_text(json.dumps(worker_config, indent=2), encoding="utf-8")
                self._event(job_id, "Preparing the remote device environment", 15)
                if data["platform"] == "android":
                    self._prepare_android(device, launcher, config, data["remote_dir"])
                else:
                    tesseract_exe = self._prepare_windows(device, launcher, config, data["remote_dir"], data["worker_port"])
                    ocr_config = worker_config.setdefault("ocr", {})
                    if not isinstance(ocr_config, dict):
                        raise OnboardingError("Coordinator OCR configuration must be a JSON object.")
                    ocr_config["executable"] = tesseract_exe
                    config_file.write_text(json.dumps(worker_config, indent=2), encoding="utf-8")
                self._event(job_id, "Transferring worker source and private local configuration over SCP", 45)
                for source, remote_name in source_files:
                    remote_path = f"{data['remote_dir']}/{remote_name}"
                    self._scp(source, device, config, remote_path)
                self._scp(config_file, device, config, f"{data['remote_dir']}/meshbrain_config.json")
                self._event(job_id, "Verifying remote worker files and runtime", 65)
                if data["platform"] == "android":
                    verify_script = f'''set -e
cd {data['remote_dir']}
python -m py_compile app.py meshbrain_config.py meshbrain_discovery.py meshbrain_membership.py meshbrain_capabilities.py meshbrain_executor_registry.py
'''
                else:
                    verify_script = rf'''$ErrorActionPreference = 'Stop'
Set-Location '{data['remote_dir'].replace('/', chr(92))}'
& .\\.venv\\Scripts\\python.exe -m py_compile windows_worker.py meshbrain_config.py meshbrain_discovery.py meshbrain_membership.py meshbrain_capabilities.py meshbrain_executor_registry.py meshbrain_llm.py meshbrain_vision.py
if ($LASTEXITCODE -ne 0) {{ throw 'REMOTE_COMPILE_FAILED' }}
'''
                self._run_cmd(self._ssh_command(device, launcher, config, verify_script), timeout=180, label="Remote worker validation")
            self._event(job_id, "Opening a visible worker terminal and starting the worker", 78)
            self._profile_add(device)
            saved_profile = True
            self._launch_worker(data, device, launcher, config)
            self._event(job_id, "Waiting for coordinator registration", 88)
            deadline = time.time() + 75
            found = None
            while time.time() < deadline:
                for node in self.nodes_provider() or []:
                    if node.get("node_id") == data["node_id"] and node.get("status") == "online":
                        found = node
                        break
                if found:
                    break
                time.sleep(2)
            if found:
                self._event(job_id, "Verifying worker health and capability endpoint from the coordinator", 96)
                try:
                    probe = self._probe_worker_endpoint(found.get("base_url"), data["node_id"])
                except OnboardingError as error:
                    self._update(job_id, status="registered_unreachable", step="Registered, but worker endpoint is not reachable", progress=98,
                                 registered=True, base_url=found.get("base_url"), tasks=found.get("tasks", []),
                                 error=str(error), message="The worker registered, but the coordinator could not verify its HTTP endpoint. Check the worker port and Windows Firewall/Termux network permissions.")
                else:
                    self._update(job_id, status="completed", step="Worker registered; health and capabilities verified", progress=100,
                                 registered=True, base_url=probe["base_url"], tasks=probe["tasks"],
                                 message="Deployment completed. The worker is registered, online and reachable from the coordinator.")
            else:
                self._update(job_id, status="awaiting_registration", step="Worker started; registration not yet confirmed", progress=92,
                             registered=False, message="Worker files were deployed and the launcher terminal was opened, but the coordinator has not confirmed registration yet. Check the worker terminal, mDNS and firewall, then refresh Device Fleet.")
        except Exception as error:  # deployment status is surfaced to the local operator
            self._update(job_id, status="failed", step="Deployment failed", error=f"{type(error).__name__}: {error}",
                         message="Deployment stopped. Review the step and error; the cluster was not modified beyond completed deployment steps.")
        finally:
            with self._lock:
                self._active_nodes.discard(data["node_id"])

