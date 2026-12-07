# Add a worker device to MeshBrain

MeshBrain Control Center now has an automated SSH-based onboarding flow that reuses
`meshbrain_launcher.py`, its saved SSH configuration/key and its worker profile.
The Dashboard transfers the worker source with SCP, prepares the runtime, writes a
unique local worker configuration, starts a visible worker terminal, opens a
`FILES_<node-id>` transfer terminal and waits for coordinator registration.

## Recommended path: Control Center → Device Fleet

1. Confirm the target device is reachable on the same LAN (or an already configured
   private VPN). Normal same-LAN coordinator discovery stays set to `auto` / mDNS.
2. In Device Fleet, select **Android / Termux** or **Windows PC** and enter a unique
   MeshBrain node ID, device host/IP, SSH username, SSH port, worker port and remote
   installation folder. If the target is already in the saved Launcher profile, use
   the optional saved-connection selector to prefill its SSH details.
3. Click **Authorize SSH key (one time)**. A visible PowerShell terminal opens and
   uses the existing Launcher key. If the target asks for a password, enter it in
   that terminal. The password is used once to install the public key and is not
   saved by MeshBrain.
4. Click **Test SSH connection**. Continue only when key-based SSH succeeds.
5. Click **Deploy and register worker**. The Dashboard transfers files over SCP,
   prepares dependencies, validates the remote Python files, starts the worker in a
   visible SSH terminal, opens the file-transfer tab, saves the device in the
   Launcher profile and waits for the coordinator to register it.
6. Deployment is only marked fully complete after the coordinator can reach the
   worker `/health` and `/capabilities` endpoints and verify the expected node ID.

The actual worker capabilities are discovered from runtime readiness. A Windows
worker prepared without Ollama or ONNX model assets should not be assumed to advertise
LLM or vision capability.

## Android / Termux prerequisites

The target phone must have Termux installed, be reachable from the coordinator PC,
and have SSHD running. One-time Termux setup on the phone:

```bash
pkg update
pkg install openssh
passwd
whoami
sshd
ip addr
```

The automated deployment uses the Samsung OCR worker implementation from
`Samsung/app.py`, plus its matching `Samsung/meshbrain_config.py`,
`Samsung/meshbrain_discovery.py` and `Samsung/meshbrain_membership.py`, and the
shared root `meshbrain_capabilities.py` and `meshbrain_executor_registry.py`.
It does **not** use the old `to_send_on_phone/app.py` copy or a nonexistent root
`app.py`.

The automated Termux preparation installs Python, Tesseract and curl, followed by
Flask, Requests and Zeroconf. Termux:API is optional; without it some battery
telemetry may be unavailable, but OCR execution does not depend on it.

## Windows PC prerequisites

The target PC must have Windows OpenSSH Server installed, running and reachable on
the configured SSH port (normally 22). Enabling OpenSSH Server is a one-time local
administrator prerequisite on that PC; the Dashboard cannot bootstrap SSH over a
connection that does not exist yet.

The automated deployment checks for Python and Tesseract. If absent and `winget` is
available, it attempts to install Python 3.12 and Tesseract OCR. It then creates a
`.venv`, installs Flask, Requests, psutil and Zeroconf, transfers the current Windows
worker modules and creates an inbound worker-port firewall rule for the local
subnet. Firewall permission failures are reported by the subsequent endpoint
verification; run the deployment with an account allowed to create the rule or add
an equivalent inbound rule manually.

Ollama and its model are optional. ONNX Runtime and the MobileNetV2 model/labels are
also optional for an OCR-only worker. Add those capabilities only when their actual
runtimes and model files are installed and ready.

## Manual Launcher fallback

The existing `meshbrain_launcher.py` workflows remain available. The Launcher uses
`launcher/launcher_profile.json` and `launcher/launcher_config.json`; do not overwrite
those personal files with a generic package. The automated Device Fleet flow adds the
new worker to the saved Launcher profile after successful file transfer and opens a
`FILES_<node-id>` terminal for later `push`, `pull` and `rsh` operations.

## Network and credential notes

- Keep `coordinator_url` and `advertise_host` at `auto` for same-LAN mDNS discovery.
- A different subnet requires a private, reachable VPN/overlay and explicit advanced
  network configuration. mDNS does not normally cross routed subnets.
- The existing shared-token HTTP worker protocol is not mutually authenticated or
  encrypted. SSH protects the onboarding file transfer, but it does not change the
  worker transport. Keep the cluster on a trusted private network and do not expose
  the coordinator or workers directly to the public Internet.
- The coordinator token is read locally by the onboarding service and transferred
  only inside the new worker's configuration over SCP. It is never returned to the
  browser, printed in job output or saved in the Launcher profile.
- Never commit `meshbrain_config.json`, Launcher credentials or private SSH keys.

## Troubleshooting

- **SSH unreachable:** check the host/IP, SSHD status, SSH port and LAN/VPN route.
- **Permission denied:** rerun one-time SSH key authorization; Windows administrator
  accounts may use `C:\ProgramData\ssh\administrators_authorized_keys`.
- **Worker registers but endpoint is unreachable:** check the worker port and inbound
  firewall rule from the coordinator PC.
- **mDNS discovery fails:** confirm both devices are on the same LAN and multicast
  discovery is permitted. Use a private VPN and advanced reachable coordinator URL
  only when the devices are on different subnets.
- **Capability missing:** inspect the worker terminal and ensure the relevant
  external runtime/model is installed. Registration alone does not mean every
  executor is ready.
