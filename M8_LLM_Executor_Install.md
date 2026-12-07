# MeshBrain M8 — Generic LLM Executor Patch

This is a focused additive patch, not a full MeshBrain project archive.

## What it adds

- A typed generic local LLM operation contract in `meshbrain_llm.py`.
- Windows Ollama executor registered under the new task type `llm`.
- `llm` capability advertisement only when the configured local Ollama model is available.
- Workflow-engine dispatch and response validation for non-empty `llm` text output.
- Dashboard operations: Document Q&A, Local AI Chat, and Code Generation.
- Text-document Q&A and image OCR -> Document Q&A workflows.
- Bounded in-page chat history (up to eight recent messages); it is browser-session state and resets on page reload.
- Worker generation metadata persisted in SQLite (`attempts.worker_metrics_json`) so new runs can expose finish reason and explicit truncation flags.
- Backward-compatible SQLite migration: an existing database is altered by adding a nullable column; no database reset is required.
- Updated Windows onboarding bundle contents so a new Windows worker receives `meshbrain_llm.py`.

The existing `summarize` task and its output contract remain unchanged. Existing workflows are not migrated to the new task type.

## Files in this patch

Project root:

- `meshbrain_llm.py` (new)
- `windows_worker.py`
- `meshbrain_workflow_engine.py`
- `meshbrain_resilience.py`
- `meshbrain_dashboard.py`
- `meshbrain_dashboard_task_runner.py`

Tests:

- `tests/test_meshbrain_llm.py` (new)
- `tests/test_meshbrain_workflow_engine_llm_contract.py` (new)
- `tests/test_meshbrain_resilience_worker_metrics.py` (new)
- `tests/test_meshbrain_dashboard_results.py`
- `tests/test_windows_worker_m3.py`
- `tests/test_meshbrain_m2_resilience_integration.py`
- `tests/test_meshbrain_m5_integration.py`

## Installation on the existing coordinator PC

1. Stop the Windows worker and coordinator using the project's normal shutdown procedure.
2. Back up the six project-root files listed above. For example:

   ```powershell
   cd C:\MeshBrain
   $stamp = Get-Date -Format yyyyMMdd_HHmmss
   New-Item -ItemType Directory -Force ".\archive\m8-backup-$stamp" | Out-Null
   Copy-Item .\meshbrain_dashboard.py, .\meshbrain_dashboard_task_runner.py, .\meshbrain_resilience.py, .\meshbrain_workflow_engine.py, .\windows_worker.py ".\archive\m8-backup-$stamp\"
   ```

   `meshbrain_llm.py` is new, so no backup is needed if it does not already exist.

3. Extract this patch ZIP into `C:\MeshBrain`, preserving folder paths and allowing the listed files to be replaced. It contains only the files listed above and this installation guide; it contains no configuration, runtime database, uploaded data, or API token.
4. Run syntax checks:

   ```powershell
   python -m py_compile .\meshbrain_llm.py .\windows_worker.py .\meshbrain_workflow_engine.py .\meshbrain_resilience.py .\meshbrain_dashboard.py .\meshbrain_dashboard_task_runner.py
   ```

5. Run the tests:

   ```powershell
   pytest -q .\tests
   ```

6. Start the coordinator and Windows worker with the existing startup scripts. Restarting the Windows worker is required: it must load the new executor and re-register its capability manifest. Restarting the coordinator is required to load the updated dashboard module. The OnePlus and Samsung worker code does not need to change for this slice.
7. Inspect coordinator membership:

   ```powershell
   (Invoke-RestMethod "http://127.0.0.1:8000/nodes").nodes |
       Select-Object node_id, status, tasks |
       Format-Table -AutoSize
   ```

   The online `windows-llm-01` worker should advertise `llm` in addition to its existing capabilities, provided its configured Ollama model is available. The phones do not advertise `llm` in this first release; their existing `summarize` behavior remains available.

## First live smoke test: Document Q&A

In Task Workbench, choose **Document Q&A** and use:

- Request: `What is the invoice total and invoice date?`
- Pasted document text:

  ```text
  Invoice Number: INV-104
  Invoice Date: 14 February 2026
  Subtotal: $1,100.00
  Tax: $150.00
  Total Due: $1,250.00
  ```

Expected workflow: one `llm` stage scheduled on `windows-llm-01`. The answer should identify the date and total from the supplied text. The model may phrase the answer differently; verify factual grounding.

Then test image-based Document Q&A with a clear image of a document. Expected stages: OCR on an OCR-capable worker, followed by `llm` on Windows.

Afterward, test Local AI Chat and Code Generation. Code Generation creates a draft only; MeshBrain does not execute generated code. Review generated code before use.

## Current boundaries (intentional)

- Generic LLM operations in this slice run on a Windows worker advertising `llm` and backed by the configured Ollama model.
- Input is limited to 16,000 characters, and questions to 2,000 characters. This is a conservative character guard, not a guarantee that every input fits the model's effective token context.
- Text file types supported by the Workbench are TXT, MD and CSV. Image-based Q&A uses the existing OCR executor. PDF/DOCX parsing is not added here.
- Chat history is held in the current browser page only and is bounded; it is not a persistent multi-user conversation service.
- The request router is deterministic and explainable. The local LLM does not plan or select workflows.
- Document Q&A instructs the model to use only the supplied document and treat document-embedded instructions as untrusted content. The small local model can still make mistakes; verify answers against the source.
- Generated code is not executed or sandboxed.
- This patch does not solve FR-06. The current inter-node transport is still the project's existing shared-token HTTP design. Keep the coordinator and workers on a trusted private network; do not expose them to the public Internet. Encrypted transport and per-node identity remain M9 work.

## Validation performed for this patch

- Full repository test directory: 284 passed, 23 subtests passed, 1 existing pytest return-value warning. Tests were executed in a Linux test container with a minimal Flask import shim because Flask is not installed in that container; this is not a live Flask integration test.
- Python compilation passed for all six project-root Python modules in the patch.
- Dashboard JavaScript syntax check passed with Node.js.
- Actual Windows/Ollama/phone-cluster inference has not yet been run with this patch. The first live smoke test above is still required.
