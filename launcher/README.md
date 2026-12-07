# MeshBrain launcher

Copy these into `C:\MeshBrain` (keep the folder layout):
`meshbrain_launcher.py`, `Start-MeshBrain.bat`, `test_launcher.py`, `launcher\`.

Run: double-click `Start-MeshBrain.bat`, or `python meshbrain_launcher.py`.
First run asks questions and saves `launcher\launcher_profile.json`; later runs
only ask "use saved setup?". `--dry-run` shows what would open without starting
anything. `--reconfigure` asks everything again. `python -m unittest test_launcher`
runs the tests.

Add `launcher/launcher_profile.json` and `launcher/generated/` to `.gitignore`.
Needs: Windows Terminal (`wt`), OpenSSH client (`ssh`, `scp`, `ssh-keygen`),
and `pip install paramiko` (only for the one-time key install).
Commands, ports and folders are in `launcher\launcher_config.json`.
Device setup: `launcher\SETUP_NEW_DEVICE.md`.
