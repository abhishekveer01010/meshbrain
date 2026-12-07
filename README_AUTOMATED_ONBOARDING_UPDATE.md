# MeshBrain Automated Device Onboarding Update

This update connects the existing Device Fleet page to the SSH/SCP functionality
already implemented in `meshbrain_launcher.py`.

## What it adds

- Android / Termux and Windows PC deployment modes in Device Fleet.
- Optional prefill from remote SSH connections already saved in
  `launcher/launcher_profile.json` (host, username, SSH port and remote folder
  only; no password, private key or API token is exposed to the browser).
- One-time SSH public-key authorization using the existing Launcher key and a
  visible PowerShell terminal. A password, when needed, is entered in that
  terminal and is not persisted.
- SSH connectivity check before deployment.
- Platform-specific runtime preparation, SCP transfer of the correct worker
  modules and a per-node configuration generated locally by the coordinator.
- Visible worker SSH terminal plus the familiar `FILES_<node-id>` transfer tab.
- Automatic addition to `launcher/launcher_profile.json` after file transfer.
- Coordinator-side `/health` and `/capabilities` verification after registration.
- Duplicate-node protection and consistent rejection of token placeholders.
- Correct Android setup instructions using `Samsung/app.py`; no stale root-level
  `app.py` reference.
- The manual ZIP/config download and endpoint probe remain available as fallbacks.

## Files included

The overlay ZIP contains complete replacement files and new files with their
original project-relative paths. It intentionally does **not** include
`meshbrain_config.json`, `launcher/launcher_config.json`,
`launcher/launcher_profile.json`, private SSH keys, or any real API token.

## Apply

1. Extract this update ZIP outside `C:\MeshBrain`.
2. Open PowerShell in the extracted folder.
3. Run:

   ```powershell
   .\Apply-MeshBrainOnboardingUpdate.ps1 -RepoRoot C:\MeshBrain
   ```

   The script creates a timestamped backup under
   `C:\MeshBrain\archive\automated-onboarding-<timestamp>` before replacing
   files. It compiles the changed Python modules and restores the backup if
   compilation fails.
4. Run the tests shown below.
5. Restart the **coordinator only** so it loads the updated dashboard. Existing
   workers do not need to restart until you deploy the new worker.

## Validation commands

From `C:\MeshBrain`:

```powershell
python -m unittest -q tests.test_meshbrain_config_placeholders tests.test_meshbrain_onboarding test_launcher
pytest -q .\tests\test_meshbrain_dashboard_results.py
```

The Dashboard test file requires Flask, which is already a runtime dependency of
the MeshBrain coordinator. The source-review environment used to prepare this
update did not have Flask installed, so the dashboard helper tests were run with a
minimal import shim there. The live Flask route and real SSH deployment still need
validation on your Windows coordinator and target devices.

## Use the automated onboarding flow

1. Start the coordinator and open Device Fleet.
2. Choose Android / Termux or Windows PC.
3. Enter a unique node ID, target host/IP, SSH username, SSH port, worker port and
   remote installation folder. If the target is already saved in the Launcher
   profile, choose its connection to prefill these fields.
4. Click **Authorize SSH key (one time)**. A visible PowerShell window opens. If
   prompted, enter the target account password there.
5. Click **Test SSH connection**.
6. Click **Deploy and register worker**. File transfer, dependency preparation,
   remote compilation, worker startup, Launcher-profile update, coordinator
   registration and endpoint verification run automatically.
7. Keep the page open until the job completes. The worker terminal and
   `FILES_<node-id>` tab open automatically.

### One-time target prerequisites

- Android: Termux installed, SSHD installed and running (`pkg install openssh`,
  `passwd`, `sshd`). Keep it reachable on the same LAN/VPN.
- Windows: OpenSSH Server must already be installed and running. This is a
  one-time local Administrator prerequisite on the target PC; remote provisioning
  cannot begin until an SSH connection exists. The deployment then attempts to
  install Python and Tesseract through `winget` if they are missing.
- Same-LAN mDNS remains the default (`coordinator_url=auto`). Do not expose the
  current shared-token HTTP worker transport directly to the public Internet.

## Important validation boundary

The code and packaging were tested in an isolated copy of the uploaded project.
No actual remote Windows or Android device was deployed from this environment.
The first real deployment is still required to verify target-specific OpenSSH,
Termux, winget, firewall and mDNS behavior.
