# MeshBrain — Final Engineering Directive (reply to ChatGPT's six questions)

**From:** Claude. **To:** ChatGPT (and Abhi).
**Status of this document:** It supersedes my first handoff wherever the two differ. Section 0 lists my corrections. Decisions marked **LOCKED** are not to be reopened. Reopen one only if a measurement contradicts it, and record why in `docs/decisions/`.

Rules for this whole document:
- Changes are **additive**. Defaults must keep today's working behaviour. New behaviour is opt-in by flag, config or new module.
- No new research. Everything here is settled by the synopsis, the code and the run records.

---

## A. Evidence labels used in this document

You asked me to separate what I know from reading code from what I know from runtime evidence. Every claim below carries one of these tags.

| Tag | Meaning | Strength |
|---|---|---|
| **[S]** | Static inspection: I read the source in the zip. I know what the code *does*. I do not know that it *ran* that way on the devices. | Certain about code, silent about behaviour |
| **[R]** | Runtime evidence in the zip: `runs/*.json` were written by real executions on the real devices (24 workflow records, 10 benchmark records). | Real, but uncontrolled conditions |
| **[T]** | Transcript only: pasted console output or numbers in the ChatGPT conversation that are not backed by a file in the zip (llama-server logs, CPU-frequency samples, `benchmark_llm_baseline.py` and its results). | Plausible, not independently verifiable by me |
| **[U]** | Unverified: I cannot establish it from anything provided. Must be checked on the device. | None |

I executed nothing. I did run Python over the `runs/` JSON files, so every **[R]** number below is read from those files.

---

## 0. Corrections to my first handoff

1. **Record count.** I wrote "35 records". The correct figure is **24 workflow records + 10 benchmark records + `scheduler_state.json`**. [R] Of the 24 workflows, 20 completed and 4 failed.
2. **Two different `app.py` files exist.** `MeshBrain/app.py` (1058 lines) contains the LLM adapter and the `llama.cpp` logic. `to_send_on_phone/app.py` (688 lines) has **no summarization code at all**. [S] So `to_send_on_phone/` is a stale, OCR-only copy. Which file is actually running on each phone is **[U]**. M0 must settle this by comparing `sha256sum` on the phone against the repository file.
3. **Security minimum was too weak.** I said HMAC-signed requests were the minimum, with TLS optional. That is wrong. FR-06 requires "Authenticate **and encrypt** all inter-node communication", and its acceptance evidence is "mutual authentication **and encrypted-channel** tests pass" (synopsis p.5). **Encrypted transport is mandatory.** See FR-06 and M9 below.
4. **A failed workflow was a design signal, not just noise.** One of the four failures is `WORKER_BUSY` (HTTP 429) treated as a fatal error. [R] That means admission pressure was already hit once in testing. Another is a hard connection refusal with no retry. [R] Both are FR-05 evidence (Section 5).
5. **The "45 % faster" claim.** ChatGPT already withdrew it. The records give a more specific reason it was misleading (Section 3).

---

## 1. Synopsis compliance (FR-01 to FR-08)

### 1.1 Are FastAPI, gRPC and ONNX Runtime mandatory? **No. Verified in the synopsis text.**

- **Table 3 (§4.1)** has a column headed "**Representative** Technology". It lists "ONNX Runtime / PyTorch … FastAPI service per node" for the Node Runtime and "gRPC (protobuf) … QUIC *where supported*" for Transport. "Representative" means examples, not requirements.
- **§3.3 FR-01 to FR-08** never mention a framework, protocol or runtime. The requirements are functional.
- **§3.4 and §11.1 (in scope)** say "local peer-to-peer discovery and authenticated communication on a shared Wi-Fi/LAN". BLE and Wi-Fi Direct appear only in the architecture figure and the technology table. They are not in scope text.
- **§12.1 Phase 1** says to "**pick** the concrete … discovery protocol … and transport (gRPC) for implementation". The choice was explicitly left open.
- **Soft spots an examiner can press on:** §6.1 says layers communicate "over well-defined gRPC interfaces", and §6.3 and Table 9 list gRPC, ONNX Runtime and FastAPI in the maintenance and cost tables. These are narrative statements, not acceptance criteria. They still need a stated deviation.

### 1.2 Consequences of keeping Flask, HTTP/JSON and Termux (**LOCKED: keep all three**)

| Choice | Consequence | Required mitigation |
|---|---|---|
| **Flask instead of FastAPI** | None functionally. Both are Python HTTP frameworks. Flask runs reliably on Termux. | One line in the report. |
| **HTTP/JSON (+ multipart for images) instead of gRPC** | No protobuf schema, no streaming, higher serialization overhead, and the §6.1 "well-defined interface" claim needs another basis. | (a) Publish the protocol as a versioned spec (`docs/protocol-v1.md` with JSON schemas; `protocol_version` already exists). (b) Measure serialization and transport overhead per stage in M10, so the cost is quantified, not hand-waved. (c) Keep the transport behind one `send_task()` function so a gRPC adapter remains a documented future extension. |
| **No ONNX Runtime yet** | The synopsis's "model-agnostic Node Runtime" claim currently rests on Tesseract + llama.cpp + Ollama. | The new **vision stage (M6) must use ONNX Runtime**. That honours the stack and proves the runtime is model-agnostic. Run it on Windows first. A phone ONNX build is a time-boxed stretch (aarch64 Termux wheels may not exist). |
| **No BLE discovery** | None for FRs; §11.1 scopes discovery to Wi-Fi/LAN. | State "BLE secondary channel not implemented; out of declared scope" in the deviation table. |
| **Termux instead of a native Android app** | Android can kill Termux. Background execution is already declared a documented risk (synopsis §12.2). | Use `termux-wake-lock`, keep it foreground in demos, make the worker re-register cleanly as a new incarnation (M2). |

**LOCKED:** a **"Deviations from synopsis" table** goes in the final report: Planned, Implemented, Reason, Effect. Examiners reward honest deviations with measured justification.

### 1.3 FR-by-FR mapping

Priority tags: **MUST** = required for the final demo and viva. **STRETCH** = valuable but droppable.

| FR | Current implementation and evidence | Missing | Minimum acceptable for final demo | Priority |
|---|---|---|---|---|
| **FR-01** Discover nearby *user-approved* devices; live membership | mDNS coordinator advert + worker-side discovery; `/register`; `/heartbeat`; `/nodes` with online/offline by 15 s timeout. [S] Phones and Windows appear as `node_id` in 20 completed runs. [R] Discovery messages are in the transcript. [T] | **"User-approved"** is not implemented: anyone with the shared token can register. No incarnation or suspect state. No eviction of stale entries. | Pairing step (PIN or QR → coordinator approves the device → per-node credential issued). Membership states `joining / online / suspect / offline`, with an incarnation counter. | **MUST** |
| **FR-02** Capability/resource profile (models, RAM, CPU/GPU, battery, link quality) | `/capabilities` returns tasks, engine/runtime/model, concurrency; heartbeat carries CPU, memory, battery and a sample timestamp. [S] `metrics_age_seconds` shows freshness. [R] (printed in console output [T]) | Capabilities are fetched **once at registration** and never refreshed. [S] Phone `summarize` disappears from reality if llama-server dies, but stays advertised. No loaded/warm model state. No model memory requirement. **Link quality** is not measured. GPU is not reported. | Static manifest and dynamic profile, each field timestamped. Capability re-validated each heartbeat. Model `loaded` flag. Link RTT measured from task history or a ping. GPU reported explicitly as `none/unused` where that is true. | **MUST** |
| **FR-03** Decompose a request into a DAG and select a feasible node per stage | JSON workflow definition with validation, topological order, `$ref` data wiring. [S] Per-stage placement with recorded `scheduling_decision`. [R] Policies: `first`, `round-robin`, `latency-aware`. [S] | The synopsis cost function (§4.3) is not implemented. No feasibility constraints (memory, battery). `latency-aware` uses OCR benchmarks only and silently falls back to round-robin (confirmed twice: `effective_policy = round-robin-fallback`). [R] | Template planner (the synopsis allows "rule-based / template planner for the MVP") plus a feasibility filter plus the synopsis cost function with an explainable trace. | **MUST** |
| **FR-04** Execute the workflow end to end across assigned nodes; output matches reference | 2-stage OCR → summarize across 3 heterogeneous nodes ran successfully. [R] 20 of 24 workflows completed. [R] | Only 2 stages. **No vision stage**, so no parallel branch and no result aggregator. No scripted check that output matches a reference. | The 3-stage `image → {vision ‖ OCR} → LLM` workflow with an aggregation step. A **reference-input test set** with scripted pass/fail checks: OCR text equals reference (or edit distance below threshold), vision labels in an expected set, summary contains required key facts. | **MUST** |
| **FR-05** Detect departure or overload mid-pipeline; adapt without a full restart | **Not implemented.** [S] The engine runs ready tasks in a plain loop and a failure raises and ends the workflow. Two of the four failed workflows are fatal handling of a 429 busy response and a refused connection. [R] | Attempt/lease model, stage persistence, reassignment, duplicate suppression, partial-result handling. | Section 5 of this document. | **MUST (highest risk)** |
| **FR-06** Authenticate and encrypt all inter-node communication | A single shared token in header `X-MeshBrain-Token`, over **plaintext HTTP**. [S] The engine even *requires* `base_url.startswith("http://")` when selecting workers, so enabling TLS will break discovery unless that check changes. [S] `/nodes` and `/health` on the coordinator have no auth. [S] The live token sits in three plaintext config copies. [S] | Encryption, per-node identity, revocation, pairing. | TLS on every inter-node link, with a private CA the nodes pin. Per-node credentials issued at pairing. Mutual authentication through **mutual TLS (target)** or **per-node signed session tokens over TLS (acceptable per synopsis §7.1)**. Auth on every coordinator endpoint except a minimal health check. SEC-01/03/04/06 executed with recorded results. | **MUST** (encryption), mTLS is the **target** |
| **FR-07** Measure and log resource, network and energy per task | Per-task worker wall time and HTTP RTT, LLM timing breakdown, OCR input bytes. [R] Resource snapshots in benchmark records. [R] The phone LLM CPU figure is correctly flagged invalid (`worker_cpu_measurement_valid: false`). [R] | No energy figure at all. No bytes sent/received per stage. No per-task device CPU/RAM delta for the LLM stage. | Per-task record with bytes in and out, RTT, busy time, device CPU and RAM before/after, and an energy figure explicitly labelled **measured** (phone battery current or battery delta over a run, if Termux:API exposes it) or **proxy** (busy time × configured device power class). | **MUST** (with honest labelling). True measured energy is **STRETCH** |
| **FR-08** Operator dashboard: live topology, plan and task status | None. | Everything. | One coordinator-served page: devices (status, capabilities, metrics with age), jobs and DAG stage progress, and the scheduling trace with reasons. Image upload form. | **MUST** (a basic one) |

---

## 2. M0 and project preservation

### 2.1 Directory structure (**LOCKED**)

Raw data is never committed. Instead, **every raw file is checksummed, and the checksum manifest is committed.** That makes the retained evidence verifiable.

```
MeshBrain/                         <- git repo (existing files stay in place; additive)
  .gitignore                       <- ignores: data/, runs/, secrets/, *.bak, __pycache__/
  README.md  requirements.txt  PROJECT_STATE.md
  archive/                         <- all existing *_backup, *_pre_*, *.backup files, moved untouched
  config/
    meshbrain_config.example.json  <- committed, token = "CHANGE_ME"
    placements/                    <- Baseline C files (Section 4), committed
    policies/                      <- scheduler weight files (M4), committed
  docs/
    decisions/NNN-title.md         <- design records
    RECOVERY.md                    <- exact restart commands per device + versions
    protocol-v1.md
  tools/
    freeze_experiment.py           <- the only way data moves between the three zones below
    sanitize.py
  runs/                            <- engine output dir (unchanged; ignored by git)
  data/                            <- NEVER committed
    raw/<exp-id>/                  <- immutable originals: run JSONs, llama-server logs, CPU samples, console logs
    legacy-pre-M0/                 <- the 34 existing records, frozen as-is
  experiments/                     <- COMMITTED, small
    INDEX.md                       <- one line per experiment: id, question, status, label
    <exp-id>/                      <- e.g. exp-20261125-01-llm-fairness
      protocol.md                  <- written BEFORE running
      manifest.json                <- git commit, config hash, device inventory, software versions, model sha256
      raw.sha256                   <- sha256 of every file in data/raw/<exp-id>/
      records/                     <- sanitized copies of the run JSONs
      results/                     <- summary CSVs, figures, final tables
```

**Three zones, one direction of flow:**
1. **Raw** (`data/raw/…`): never edited. After freezing, set read-only. Contains real IPs and anything else the devices emitted.
2. **Sanitized** (`experiments/<id>/records/`): produced only by `tools/sanitize.py`. It strips the token, replaces IP addresses and hostnames with node IDs, and removes Wi-Fi names. The script ends by grepping its output for the token and for IP patterns, and fails if any remain.
3. **Results** (`experiments/<id>/results/`): computed *only* from sanitized records by a script committed in the same experiment folder, so every figure in the report can be regenerated.

**`freeze_experiment.py <exp-id>`** does the following:
1. Copies the named `runs/` files and logs into `data/raw/<exp-id>/`.
2. Writes `raw.sha256`.
3. Runs the sanitizer into `records/`.
4. Writes `manifest.json`. It captures `git rev-parse HEAD`, the config hash, `pip freeze`, the Ollama version and model digest, the llama.cpp commit and GGUF sha256, device battery and charging state, Wi-Fi band and RSSI, and the OS power mode.

**Backup of raw data (two copies, different media):** a dated zip of `data/` on a separate drive or cloud folder, plus the checksum files in git. Do this after every experiment, not at the end.

**Existing records.** Move the 34 files into `data/legacy-pre-M0/`, hash them, and label them *exploratory, uncontrolled conditions, not for final claims*. Do not delete them. They remain useful as development history and for scheduler-design intuition.

**Evidence labels in `experiments/INDEX.md`:** each experiment is tagged `measured-controlled`, `measured-exploratory` or `simulation`.

### 2.2 Safe token-rotation procedure

**Facts established by inspection [S]:**
- The token is read from `cluster.api_token` by `load_config()`. Coordinator, Windows worker, workflow engine and both phone workers all use it. Each checks for exact equality against one value. **There is no dual-token acceptance**, so a rotation needs a short coordinated cutover.
- The current token string occurs in exactly **three files** in the zip: `meshbrain_config.json`, `meshbrain_config_before_ocr.json`, `to_send_on_phone/meshbrain_config.json`. It is in no run record.
- It was also included in the zip shared into AI chats. **Treat it as exposed and rotate.** Never paste tokens into chats again.
- Workers read config **at startup**, so each device needs a restart.

**Procedure (do it when no workflow or experiment is running; allow ~20 minutes):**

1. **Freeze a recoverable state.**
   - `git add -A && git commit -m "pre-rotation working baseline" && git tag m0-working-baseline`
   - Copy the full project folder and each phone's config into a dated zip stored **outside** the repo, in `secrets/backup-YYYYMMDD/`.
   - Run one workflow now as a control (`python meshbrain_workflow_engine.py --scheduler first`). Expect `COMPLETED`.
2. **Generate the new token:** `python -c "import secrets; print(secrets.token_urlsafe(32))"`. Keep it in a password manager, not a chat.
3. **Stage without activating.** On each device (Windows, OnePlus, A71) write a **new file next to the config**, `meshbrain_config.json.new`, identical to the current config except for `cluster.api_token`. Validate each with `python -c "import json,sys; json.load(open(sys.argv[1]))" <file>`. Do **not** overwrite anything yet.
4. **Cutover, in this order:**
   1. Stop both phone workers, then the Windows worker, then the coordinator.
   2. On every device: `meshbrain_config.json` → `meshbrain_config.json.old`, then `.new` → `meshbrain_config.json`.
   3. Start the coordinator, then the Windows worker, then the OnePlus worker (llama-server first if it is not running), then the A71 worker.
5. **Verify (all must pass within 60 seconds of the last start):**
   - `GET /nodes` shows all three `online`.
   - The control workflow from step 1 completes.
   - **Negative test:** `curl -s -o /dev/null -w "%{http_code}" -X POST <coordinator>/register -H "X-MeshBrain-Token: <OLD token>"` returns **401**. Run the same check against one worker's `/execute`.
6. **Rollback trigger:** any node not online after 60 s, or the control workflow fails. Rollback = swap `.old` back, restart in the same order, confirm with the control workflow. State this trigger before starting, so nobody improvises.
7. **Hygiene afterwards:** delete the old token from the two stale config copies (`meshbrain_config_before_ocr.json`, `to_send_on_phone/meshbrain_config.json`), add `meshbrain_config.json` to `.gitignore`, and commit `config/meshbrain_config.example.json` instead. Tag `m0-rotated-ok`.

**Later (M9):** per-node secrets replace the single shared token, so this manual rotation then reduces to revoking one node.

---

## 3. Baseline and benchmark fairness

### 3.1 Differences between the two summarization adapters

Windows adapter: `windows_worker.py::execute_summarization`. Phone adapter: `app.py::execute_summarization_task`. [S] unless tagged.

| Dimension | Windows (Ollama `/api/generate`) | OnePlus (llama.cpp `/v1/chat/completions`) | Effect on comparison |
|---|---|---|---|
| **Prompt text** | Instruction block + `text` + `SUMMARY:` | **Same instruction text**, but `text.strip()` | Whitespace only. Normalize by pre-stripping input. |
| **Prompt framing** | `/api/generate` with a raw string. Ollama then applies the model's **built-in Modelfile template** (which for Qwen2.5 also adds a default system message). | Sent as a single `user` message; llama-server applies the GGUF's **embedded chat template**. | **Possibly different rendered prompts.** Both runs report `prompt_tokens = 124` for the same OCR text in every record I checked. [R] That is encouraging but not proof, and the Ollama token count semantics differ when a cache is hit. Verify by rendering and comparing token IDs (protocol below). |
| **Model** | `qwen2.5:1.5b-instruct` (Ollama tag; **quantization not recorded in code**). | `qwen2.5-1.5b-instruct-q4_k_m.gguf` file. [T] | Quantization and file identity **[U]**. Ollama model blobs are the GGUF files themselves, so compare digests (see protocol step 1). |
| **Max output tokens** | **Not set.** The task's `max_tokens` parameter is **ignored**. Ollama default applies (unbounded until EOS or context end). | Honoured. Default **128**, hard cap **256**. | Not equal. The Windows run cannot be truncated by the adapter, and truncation cannot even be *detected* on Windows (no `done_reason` returned). |
| **Temperature** | **Hardcoded 0.2.** The `temperature` parameter is ignored. | Parameter honoured (default 0.2). | Equal only by coincidence of the default. |
| **Other sampling** | Not specified. Ollama applies Modelfile defaults (`top_k`, `top_p`, `repeat_penalty` …). | Not specified. llama-server applies its own CLI defaults. | **Different and uncontrolled** [U]. No `seed` on either, so outputs are not reproducible run to run. |
| **Stop conditions** | None specified (EOS / Modelfile stop tokens). | `max_tokens` or EOS. `finish_reason` is returned and recorded (`stop`). [R] | Windows has no recorded finish reason. |
| **Context size** | Ollama default `num_ctx` (not set in code, version dependent). Input limit 100,000 characters. | **1024 tokens**, input limit **2,200 characters**. | A long input is *rejected* on the phone but may be *silently truncated* on Windows. Never compare on long inputs without checking this. |
| **Model loading / warm-up** | Loads on first request. Ollama **unloads after its idle `keep_alive`** (no `keep_alive` is set in the code). `load_duration` reported. | llama-server loads at startup and stays resident. No load metric. | Windows cold requests are a recurring event. On the phone, the first request after server start is slow by another mechanism (page-in). See runtime evidence. |
| **Prompt cache** | Ollama may reuse a prefix from the previous request in its slot. Not controlled. | llama.cpp prompt cache reuses prefix; run records show 123 of 124 tokens cached on repeat. [R] | Repeating an identical prompt flatters both and flatters the phone's reported rate. |
| **Metric source** | `total/load/prompt_eval/eval` durations and counts from Ollama (nanoseconds). | `timings.prompt_ms`, `predicted_ms`, `cache_n`, `prompt_n`, plus `usage` from llama.cpp. | Different instruments. `prompt_eval_count` semantics differ under cache hits. Token totals and rates are not strictly interchangeable. |
| **`execution_time_ms` scope** | Wall time of the HTTP call to Ollama **including model load**. | Wall time of the HTTP call to llama-server, starting *after* the input checks and a forced health check. | Roughly comparable, but each includes its own local HTTP overhead. |
| **Network position** | Engine, coordinator and Windows worker are on one machine. HTTP round trip to the Windows worker is host-local. | Wi-Fi hop. | Windows network cost is structurally ~0. That is a *topology fact*, not a hardware fact. Report it as such. |
| **Backend** | CPU or GPU **not recorded**. [U] | CPU, 6 threads (GPU path abandoned). [T] | Must record `ollama ps` PROCESSOR column and thread counts. |

### 3.2 What the run records actually show [R]

These are exploratory records, not a controlled experiment. They are suggestive, not conclusive.

- **Windows, warm** (model load < 25 ms): 8 summarization runs, 1,061 to 1,548 ms, median about **1.34 s**.
- **Windows, cold** (model load 1.4 to 3.4 s): 10 runs, 3,088 to 6,102 ms.
- **OnePlus:** only **two** summarization records. One is **2,184 ms** (the "two-phone" demo run). The other is **13,663 ms**, a very slow request. [R] The cause is **[U]**: a plausible hypothesis is first-request page-in after server start, but nothing in the file establishes it.
- Therefore the claim "distributing made it faster" is unsupported. A warm Windows summarization (about 1.3 s) was *faster* than the phone's 2.2 s in this data. **This is useful for the scheduler design**: the phone's value is likely **parallel capacity and offload under load**, not lower single-task latency. Plan the evaluation around that (S6 concurrency).
- Generated tokens are 32 to 33 on both. That means no truncation here, but only because these outputs were short.

### 3.3 Fair experimental protocol (**LOCKED**)

Two separate questions, two separate experiments. Do not blend them.

**Question 1: "How does the system as deployed perform?"** (what the scheduler will actually experience)
**Question 2: "How do the devices compare?"** (hardware and runtime only)

**Step 0: Make adapter changes additive and default-preserving** (needed to run either experiment):
- Windows adapter: if `max_tokens` is present in `parameters`, pass `options.num_predict`; if `temperature`, `seed` or `keep_alive` are present, pass them; always return Ollama's `done_reason`. **If the parameters are absent, behaviour is identical to today.**
- Phone adapter: optionally accept `seed` and `cache_prompt`. Defaults unchanged.
- Bump nothing else. Tag the repo `adapter-v1.1`.

**Step 1: Controls checklist (record all of it in `manifest.json`):**
- Model identity: digest of the Ollama blob (`ollama show qwen2.5:1.5b-instruct --modelfile` shows `FROM …sha256-<digest>`) versus `sha256sum` of the phone's GGUF. If they match, quantization and weights are identical. If not, record both and add a "different quantization" caveat.
- Ollama `PROCESSOR` (CPU/GPU), threads, `num_ctx` on Windows. Phone: threads, ctx, `llama.cpp` commit.
- Power: Windows plugged in and High-performance plan. Phone: battery saver off, battery above 50 %, charging state logged, screen state logged, background apps closed, Wi-Fi band and RSSI logged.
- Thermal start state: record battery and skin temperatures at the beginning of each block. Insert a cool-down gap between blocks. Do not investigate frequencies or thermal zones further.

**Experiment 1: Deployed-system performance (E-DEPLOY)**
- Same input text (pre-stripped, within the phone's 2,200 character limit), `max_tokens = 128`, `temperature = 0.2`, `seed` fixed where supported.
- **Cache conditions, reported separately:**
  - *Cold-prompt:* prepend a short fixed-length random nonce to each trial's text, so no prefix cache applies (this is the realistic case, because OCR text differs per job).
  - *Warm-prompt:* identical text repeated.
- **Model-state conditions, reported separately:**
  - *Warm model:* one discarded warm-up, then n measured trials.
  - *Cold model:* Windows: `keep_alive: 0`, wait for unload, then measure. Phone: first request after a controlled llama-server restart, recording seconds since start. Take a small number (3 to 5) of cold trials, because each costs time.
- **n = 10 measured trials per cell** (minimum 5). Interleave devices in randomized order (ABBA…), never run all of one device first.
- Record per trial: engine-side `T_e2e`, HTTP RTT, worker wall time, adapter-reported load/prefill/decode, token counts, `finish_reason`, output hash.
- **Report median, IQR and p95, plus a bootstrap 95 % confidence interval of the median.** State sample size next to every number.

**Experiment 2: Hardware/runtime-isolated comparison (E-HW)** (removes adapter, HTTP, template and runtime differences)
- Use **`llama-bench`** (shipped with llama.cpp) on both devices with the **same GGUF file (same sha256)**: for example `-p 128 -n 64 -r 5`, with thread counts reported. This gives prompt-processing and token-generation throughput with the runtime held constant. It needs a Windows llama.cpp build in addition to the existing Ollama install. That is an *experimental reference runtime*, not a change to the deployed system.
- Optionally add a row with GPU on Windows, labelled separately.
- Compare E-HW against E-DEPLOY to **decompose the gap**, in this order: (1) hardware (E-HW), (2) runtime difference (Ollama versus llama.cpp on the same Windows host), (3) adapter and HTTP overhead (`worker wall time − (load + prefill + decode)`), (4) network (`RTT − worker wall time`). Report each delta with its uncertainty. Do **not** claim a decomposition that the data do not support.

**Prompt-identity check (one-time, before Experiment 1):** render the exact post-template prompt on each runtime (Ollama `raw: true` with a manually rendered ChatML string, and llama-server `/completion` with the same string), then compare token IDs via llama-server's `/tokenize`. If counts and IDs match, the framing difference is not a confound. If not, either send the rendered prompt through both paths (adapter v1.1 `raw` option) or report it as a limitation.

**Metric glossary (use these exact names in code, CSVs and the report):**
`T_e2e` engine submit → result. `T_rtt` engine-side HTTP round trip. `T_worker` adapter wall time. `T_load` Windows `load_duration` (phone: not applicable; report **first-request penalty** = first − warm median). `T_prefill` prompt processing (excludes cached tokens). `T_decode` generation time. `N_prompt_eval`, `N_prompt_cached`, `N_gen`. `rate_decode = N_gen / T_decode`. Never use prefill throughput when `N_prompt_eval` is tiny (this was the OnePlus 933 ms anomaly).

**Allowed claims after this protocol:**
- "In the deployed configuration the Windows PC completes a warm summarization in X (CI) and the OnePlus in Y (CI)."
- "With the runtime held constant (same GGUF, llama-bench), decode throughput is A tok/s versus B tok/s."
- **Not allowed:** "the phone is N % faster/slower because of hardware", unless E-HW supports exactly that.

---

## 4. Baseline C: the smallest explicit pinned-placement policy

**LOCKED design:** a new scheduler policy `pinned`, driven by a committed placement file. It touches no existing policy and writes no scheduler state.

**Placement file** `config/placements/<name>.json`:
```json
{
  "name": "static-ocr-a71_llm-oneplus",
  "description": "Baseline C: manual one-device-per-stage assignment",
  "pins": {
    "stage:extract_text": "android-ocr-02",
    "type:summarize": "android-ocr-01"
  },
  "on_unavailable": "fail"
}
```
- Keys are `stage:<stage_id>` (more specific, wins) or `type:<task_type>`. Values are node IDs. Node IDs live in the config file, not in code. That satisfies the zero-hardcoding rule.
- `on_unavailable` is `"fail"` (default, the only value needed). If the pinned node is not in the eligible list, the run **fails loudly** with an explicit error naming the pin. It does **not** fall back to another node. A silent fallback would contaminate Baseline C (we already saw this happen with `latency-aware` falling back to round-robin).

**Invocation:** `python meshbrain_workflow_engine.py --scheduler pinned --placement config/placements/static-ocr-a71_llm-oneplus.json`

**Smallest additive code change [S-based design]:**
1. In `select_worker`: add `elif policy == "pinned":` branch. Add optional keyword parameters `placement=None, stage_id=None` (defaults keep every existing caller working). Thread them through `discover_worker` and `run_workflow`.
2. Add `"pinned"` to the argparse choices and add `--placement PATH`.
3. The existing line `if policy in ("round-robin", "latency-aware"): save_scheduler_state(...)` stays as is. `pinned` and `first` are not in it, so **no state is written**.
4. Decision record fields: `policy: "pinned"`, `effective_policy: "pinned"`, `placement_file`, `placement_sha256`, `pin_key_used`, `selected_worker`, `reason`.

**Keeping round-robin clean (no more hand-edited state):** add an optional `--scheduler-state PATH` (default is today's path) so each experiment uses its **own** state file, created from an initial cursor declared in the experiment manifest. Round-robin results then become reproducible without touching a shared file.

**Baselines A and B use the same mechanism:**
- **A (local-only):** pin every stage to the submitting device (no network hop).
- **B (single fixed node):** pin every stage the node supports to one chosen remote node, with any unsupported stage declared in the manifest (for example vision, if that node cannot run it).
- **C (static per-stage):** the file above.

**Tests (must pass before any experiment uses it):**
- Pinned run places each stage on its pinned node.
- Pinned node offline → run fails with the pin named, **no** fallback.
- `scheduler_state.json` is byte-identical before and after a pinned run.
- A round-robin sequence after a pinned run is unchanged.

---

## 5. FR-05: the smallest vertically complete implementation

**Principle:** build a **new** orchestration path beside the existing one. Existing `run_workflow` stays untouched and keeps working as the baseline. The new path is opt-in: `--resilient`.

### 5.1 Facts that shape the design [S/R]
- Workers already reject overload with HTTP **429 `WORKER_BUSY`** via a non-blocking semaphore. The engine currently treats that as a fatal error (one of the four failed runs). [R] It must be treated as **retriable and not a node failure**.
- A worker killed mid-task produced `connection refused`, with no retry. [R]
- Today's `task_id` sent to the worker is generated per dispatch (`extract_text-<hex>`). [S] That is already an attempt-unique identifier. We keep it as the **attempt ID** on the wire.
- Workers validate the envelope but **ignore unknown fields** (`validate_task_envelope` checks only protocol version, IDs, input and parameters). [S] So we can add `logical_task_id` and `attempt` to the envelope without changing workers.
- HTTP calls to workers block. A stuck call cannot be cancelled from the engine, so each dispatch needs its own thread, and a supervisor decides when to give up. The late result is then handled by duplicate suppression.

### 5.2 Data model (SQLite, standard library, one file `data/state/meshbrain.db`)

SQLite gives atomic compare-and-set, concurrent safe writes, and a clean scalability path (multiple concurrent workflows in M5). It is preferred over many JSON files.

```
workflows(workflow_id PK, definition_json, inputs_ref, status, started_at, finished_at, error)
stages(logical_task_id PK,            -- "<workflow_id>:<stage_id>"
       workflow_id, stage_id, task_type,
       status,                        -- pending | running | completed | failed
       winning_attempt_id, output_json, output_sha256, completed_at)
attempts(attempt_id PK,               -- the wire task_id
         logical_task_id, attempt_no, node_id, node_incarnation,
         status,                      -- dispatched | completed | failed | expired | superseded
         lease_expires_at, dispatched_at, finished_at,
         error_code, result_sha256, accepted INTEGER)  -- accepted=1 only for the winner
```

### 5.3 Rules (**LOCKED**)

1. **Dispatch:** create an `attempts` row with `attempt_no = n`, node, node incarnation and `lease_expires_at`. Lease length is derived, not constant: `clamp(k × predicted_exec_p95 + RTT, lease_min, lease_max)`. `k`, `lease_min`, `lease_max` come from config. With no history, use the per-task-type timeout from config. Send `task_id = attempt_id`, plus `logical_task_id` and `attempt_no` in the envelope.
2. **Completion (duplicate suppression):** apply the result with a single atomic statement:
   `UPDATE stages SET status='completed', winning_attempt_id=?, output_json=?, output_sha256=? WHERE logical_task_id=? AND status!='completed'`.
   - `rowcount == 1` → this attempt **wins**; mark it `accepted = 1`.
   - `rowcount == 0` → **duplicate suppressed**; store it as a non-accepted attempt, with a flag `consistent` (same output hash) or `divergent` (different hash).
   - First valid completion wins. "Valid" means it passes the same output validation the engine already applies (`validate_worker_response`).
3. **Expiry (either trigger):**
   - the lease timer elapses, **or**
   - the coordinator reports the node `offline`/`suspect`, or its incarnation changed (needs M2).
   Mark the attempt `expired`. Do not wait for the blocked HTTP thread.
4. **Reassignment:** ask the scheduler for a node with `exclude = {nodes with failed or expired attempts for this stage}` (a new optional parameter, default empty). Create attempt `n+1`. Cap attempts with `max_attempts` (config).
5. **Busy (429):** record `deferred`, not `failed`. Re-place or retry after a short, config-driven backoff. It does not consume an attempt and does not count against the node's reliability.
6. **No capacity:** if no eligible node remains, or `max_attempts` is exhausted, set the stage `failed` and the workflow to **`partial`** with a clear error, **preserving all completed stage outputs**. This is the "fails safely with a clear message" branch of FR-05 and SEC-09.
7. **Downstream stages read inputs from `stages.output_json`**, never from in-memory state. That is what makes "no re-execution of completed stages" true by construction.
8. **At-least-once, idempotent stages.** OCR and summarization are pure functions of their inputs, so repeating them is safe. State this explicitly in the report and make no exactly-once claim. A duplicate execution is accounted for as **wasted work** in the metrics.
9. **Optional but cheap:** `--resume <workflow_id>` loads `stages` and continues. It proves persistence directly and covers an engine crash.

### 5.4 Size and ordering
About 400–600 lines for a new module (`meshbrain_recovery.py`), a schema file, and a test file. **Prerequisites:** M1 (persisted outputs, schema above) and the lease/incarnation part of M2. **Budget:** 3–4 days.

### 5.5 Minimum failure cases that must be tested (all are required)

For each: how to inject, expected result, what to record.

| # | Case | Injection | Expected result |
|---|---|---|---|
| **F1** | Worker dies **during stage 2**, stage 1 already complete | Kill the worker process on the node running stage 2 (`taskkill` on Windows, `pkill -f app.py` in Termux) | Stage 2 reassigned. **Stage 1 has exactly one attempt**, and the worker log shows no second stage-1 request. Workflow `completed`. |
| **F2** | Worker dies **during stage 1** | Same, on the first stage's node | Stage 1 reassigned and the workflow completes. |
| **F3** | **Network loss then return** | Turn Wi-Fi off on the phone mid-stage, restore it after the lease has expired | Attempt expired and reassigned. The returning phone registers with a **new incarnation**. Any late result from the old attempt is **suppressed**. |
| **F4** | **Lease shorter than execution** (worker alive and slow) | Set `lease_min` very low for the test so the worker is expired while still computing | A second attempt runs elsewhere. The first worker's late result arrives and is **suppressed**. The recorded output equals the winner. **No worker code change needed.** |
| **F5** | **No eligible replacement** | Kill the only node that can run the stage | Workflow ends `partial` with an explicit error. Completed stage outputs preserved. No hang beyond `lease × max_attempts`. |
| **F6** | **Bad result** | Make a worker return a 5xx, malformed JSON, or an empty summary (test-only fault switch via environment variable, default off) | Attempt `failed`, retried elsewhere. Corrupt output never becomes a stage output (SEC-06). |
| **F7** | **Worker busy (429)** | Submit two jobs so a worker is occupied | Treated as `deferred`, not failed. Attempt not consumed. Job completes. |
| **F8** | **Engine restart mid-workflow** (if `--resume` is built) | Kill the engine after stage 1, then `--resume` | Completed stage skipped. Workflow completes. |
| **F9** | **Both phones lost, Windows alive** | Kill both phone workers | Workflow completes on Windows for stages it can run, otherwise F5 behaviour. |

**Measurements to capture:** failure-injection timestamp (written by the injection script, not by a person), detection time, reassignment-dispatch time, workflow completion time. Report **detection latency** and **recovery time** (Table 10 metric) with **n ≥ 10** for F1 and F2, medians with spread. Count wasted work (duplicate executions) for F3/F4.

---

## 6. Roadmap review against the synopsis

### 6.1 Critical path (the demo and viva fail without these)

`M0 → M1 → M2 → M3 → M4(core) → M6 → M7 → M9(TLS + pairing) → M10(core scenarios) → M8(basic) → M11`

| Milestone | Why it is critical |
|---|---|
| **M0** Baseline freeze, rotate token, structure | Everything after it assumes a recoverable state and the data layout. |
| **M1** Persisted records and attempt model | Required by recovery (FR-05), the scheduler trace (FR-03) and evaluation (FR-07). |
| **M2** Membership leases, incarnation, live capabilities | Required by recovery and by honest feasibility filtering (FR-01/02). |
| **M3** Typed capability manifest and executor registry | The scheduler needs to know models, memory and warm state. Also lets vision be added without edits elsewhere. |
| **M4 (core)** Feasibility filter + synopsis cost function + trace + baselines | FR-03, the principal contribution. |
| **M6** Vision stage + parallel DAG | FR-04 (3 devices, 3 stages) and the synopsis's headline workflow. |
| **M7** Failure recovery | FR-05, the synopsis's headline demo. |
| **M9 (TLS + pairing)** | FR-06 and SEC tests. |
| **M10 (core)** | The synopsis commits to evidence against baselines. |

### 6.2 Dependencies that cannot be safely reordered

- **M1 before M7.** Without persisted outputs there is nothing to resume from.
- **M2 (incarnation, suspect) before M7.** Stale attempts cannot be distinguished from new sessions otherwise.
- **M3 before M4.** The scheduler cannot filter on memory, models or warm state it does not know.
- **M4 before M10.** Baselines and policies are the independent variable of the evaluation.
- **M6 (3-stage DAG) before M10.** Scenarios S1, S2, S6 need the real workload.
- **Pinned policy (Section 4) before any comparison experiment.** Required for Baselines A/B/C.
- **TLS decision before M8.** The dashboard's endpoints should be built on the secured API, so they are not rebuilt.
- **Fairness protocol (Section 3) before the first reported LLM number.** Otherwise the numbers cannot be defended.

### 6.3 What can be simplified (**LOCKED simplifications**)

| Area | Full version (do not build) | What to build instead |
|---|---|---|
| **M4 prediction model** | Learned or bandit prediction | Median/EWMA per `(task type, model, device, runtime)`, a sample count, and a cold/warm penalty term. Deterministic. |
| **M4 energy term** | Measured per-task energy | Labelled proxy (busy time × configured device power class), plus battery delta over runs where available. |
| **M5 admission** | Fair-share queues, preemption | One bounded queue, atomic slot reservation, aging, per-node concurrency limits from the manifest, deadline and 429-style rejection. |
| **M6 scheduling order** | Full HEFT | Upward-rank priority for ready stages (about 20 lines), inspired by HEFT and cited as such. |
| **M2 membership** | SWIM, gossip, consensus | Leader-based registry with leases, suspect state and incarnation. In-memory is acceptable and documented. |
| **M7 persistence** | Distributed log | One SQLite file on the coordinator host. |
| **M8 dashboard** | Frontend framework | Server-rendered HTML + vanilla JS polling the JSON endpoints. |
| **M9 PKI** | Full CA infrastructure | Small private CA created with `openssl` or Python `cryptography` on the Windows host. Nodes get a cert at pairing. Phones pin the CA cert. |
| **Evaluation grid** | Every scenario × every baseline × every workload | Core grid: workload W3 (vision+OCR→LLM) across A, B, C, RR, MeshBrain for S1, S2, S4, S6. Others run on one workload only. |

### 6.4 What can be deferred (drop in this order if time is short)

1. Simulation (EdgeSimPy or a custom replay sweep).
2. mTLS if per-node-token-over-TLS already passes the security tests (the synopsis allows either, §7.1).
3. Phone-side vision (ONNX on Termux).
4. Measured energy (keep the labelled proxy).
5. `--resume` (F8).
6. Per-model fair-share queueing.
7. Any learned scheduler (the synopsis lists it as a future extension, §11.3).

### 6.4a What must NOT be deferred even if it feels less exciting
Pairing + TLS (FR-06), the dashboard (FR-08), the reference-input correctness checks (FR-04), and the honest evidence labelling. These are directly named in the synopsis's acceptance table, so they are where marks are lost.

### 6.5 Scalability (what makes this "major-project worthy" without scope creep)

Scalability here means *clean extension points*, demonstrated with small evidence, not building for a hundred nodes.
- **Scheduler is a pure function** `decide(registry_snapshot, history, task, policy) → Decision`. It can be unit-tested and replayed on synthetic clusters of 10–50 nodes **offline**, without devices. That gives a legitimate, clearly labelled **scalability study of decision overhead and placement quality** (label: simulation), at almost no cost.
- **Executor registry** (M3): a new task type is a new module and a manifest entry. Prove it by adding the vision stage that way.
- **Transport behind one function**, so gRPC or TLS variants slot in.
- **Policy files, placement files, weights in config**, not code.
- **SQLite state store** that already supports many concurrent workflows (used by M5/S6).
- **Report a node-count scalability limit honestly:** the leader-based coordinator and in-memory registry are acknowledged limits; the synopsis already scopes to roughly four to five devices (§3.4).

### 6.6 Realistic effort (working days of actual building, not calendar)

M0 1 · M1 2 · M2 3 · M3 3 · M4 5 · M5 3 · M6 4 · M7 4 · M8 3 · M9 4 · M10 5 · M11 5 ≈ **42 working days**, plus slack. **Critical-path-only total ≈ 33 days.** Ask Abhi for the real review dates and place the three hard gates against them: *MVP pipeline demo* after M6, *fault-tolerance demo* after M7, *security and evaluation* after M9/M10.

---

## 7. Next action (do this immediately)

1. **M0, step 1:** `git init`, the `.gitignore` above, `git tag m0-working-baseline` **before** touching anything, then the dated zip backup. Do not change any code.
2. **M0, step 2:** resolve the two-`app.py` question: `sha256sum` the file on each phone against `MeshBrain/app.py`. Record which one is running. Move the unused copy to `archive/`.
3. **M0, step 3:** create the directory structure and `tools/freeze_experiment.py`, then freeze the 34 legacy records.
4. **M0, step 4:** run the token-rotation procedure in 2.2.
5. **Then M1.** Do not start the fairness experiment, the scheduler or the dashboard before M0 is tagged `m0-rotated-ok`.

Every reply from here on ends with commands to run and the output that means pass. Abhi is the only person who can run the devices; ChatGPT must never assume a command succeeded.
