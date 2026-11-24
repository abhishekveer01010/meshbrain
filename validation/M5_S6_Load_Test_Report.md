# MeshBrain M5 — S6 Concurrent Submission Validation

**Validation date:** 24 November 2026  
**Implementation baseline:** `fe4b0cd` — `m5-concurrency-admission-code-baseline`  
**Validation tag:** `m5-s6-live-load-validation`  
**Branch:** `m3-capability-manifest-executor-registry`  
**Result:** PASS for submission levels 1, 2, 4 and 8

## 1. Objective

Validate M5 bounded admission and worker-slot reservation under simultaneous workflow submissions.

The required submission levels are 1, 2, 4 and 8. The central invariant is that simultaneous executions and active reservations on a worker must never exceed the worker's declared `max_concurrent_tasks` capability.

## 2. Test environment and method

- Coordinator and workflow submissions ran on the Windows development machine.
- The workflow was `workflows/image_to_summary.json`.
- Each workflow consisted of two sequential stages: OCR followed by summarization.
- The workflow engine was invoked with `--resilient`.
- The scheduler was set to `first` to intentionally route all stages to the same eligible worker.
- The selected worker was `android-ocr-01`.
- Its declared `max_concurrent_tasks` limit was 1.
- Each batch launched the requested number of independent workflow processes concurrently.
- The live SQLite state database was `data/state/meshbrain.db`.
- Existing workers and coordinator were left running; the database was not reset.

This setup intentionally creates contention on one capacity-one worker. It tests admission and reservation correctness under load, not cluster-wide load balancing.

## 3. Batch results

| Concurrent submissions | Completed workflows | Completed stage attempts | Batch wall time | Throughput |
|---:|---:|---:|---:|---:|
| 1 | 1/1 | 2/2 | 8.195 s | 7.32 workflows/min |
| 2 | 2/2 | 4/4 | 13.605 s | 8.82 workflows/min |
| 4 | 4/4 | 8/8 | 23.220 s | 10.34 workflows/min |
| 8 | 8/8 | 16/16 | 51.742 s | 9.28 workflows/min |

Throughput is calculated as:

`completed workflows / batch wall time in seconds * 60`

Batch wall time is the outer PowerShell measurement and includes process startup and CLI overhead. It is not worker-only execution time.

## 4. Concurrency and admission audit

| Submission level | Peak overlapping attempts | Peak overlapping reservations | Manifest limit | Reservations released |
|---:|---:|---:|---:|---:|
| 1 | 1 | 1 | 1 | 2/2 |
| 2 | 1 | 1 | 1 | 4/4 |
| 4 | 1 | 1 | 1 | 8/8 |
| 8 | 1 | 1 | 1 | 16/16 |

### Eight-submission queue measurements

- Maximum observed queue wait: 27.532 seconds.
- Mean observed queue wait: 13.760 seconds.
- Admission requests: 16.
- Admission requests released: 16.
- Active reservations remaining after completion: 0.
- All 16 stage attempts completed.
- No admission rejection or concurrency-limit violation was reported by the audit.

### Four-submission queue measurements

- Maximum observed queue wait: 10.324 seconds.
- Mean observed queue wait: 4.831 seconds.
- All four workflows and eight stage attempts completed.
- Peak attempt overlap and reservation count remained at 1.
- No active reservations remained after the batch.

The two-submission database check also confirmed four completed attempts, serialized reservations, and zero active reservations after completion. The one-submission run completed both stages successfully and released its two reservations.

## 5. Workflow identifiers

### One submission

- `workflow-bf96125fb84b4f5a`

### Two submissions

- `workflow-4746e9a072644b61`
- `workflow-e5be503298124af7`

### Four submissions

- `workflow-b184376ef9714caa`
- `workflow-a7774890749c400b`
- `workflow-15d454992b394b0f`
- `workflow-156da505c9d243da`

### Eight submissions

- `workflow-054ed8cf8a874956`
- `workflow-098e41ac71bd419d`
- `workflow-6b9daa8d887b4001`
- `workflow-4b45a92b29de4adb`
- `workflow-ed5e7e6186504ed7`
- `workflow-658dae14142e45b8`
- `workflow-c586a4ec2340497b`
- `workflow-d086ad9ea9b94e85`

Persistent workflow records are available under `runs/<workflow-id>.json` on the validation machine.

## 6. Evidence location

The raw console logs were retained locally under:

`runs/s6_m5_validation/`

The relevant files are:

- `batch_1.log`
- `batch_2_run_1.log`
- `batch_2_run_2.log`
- `batch_4_run_1.log` through `batch_4_run_4.log`
- `batch_8_run_1.log` through `batch_8_run_8.log`

The concurrency and reservation results were audited against `data/state/meshbrain.db`.

The raw logs, run records, and database remain local validation artifacts; this report records the measured results and workflow identifiers. The report does not claim that those runtime files are included in this Git commit.

## 7. Interpretation and limitations

The test establishes that the M5 admission path serializes work for a worker whose declared concurrency limit is one, even when up to eight independent workflows are submitted concurrently.

All four submission levels completed, and no double booking was observed.

The throughput figures are measurements of this particular two-stage workflow and test environment. They should not be interpreted as a general cluster capacity result.

Because the `first` scheduler deliberately directed work to one worker, this test does not measure:

- Distribution of work across all three workers.
- Optimal placement or cluster-wide throughput.
- Parallel execution of independent workflow stages.
- Performance against a single-device or alternative scheduling baseline.

Some PowerShell result tables did not populate the child process `ExitCode` field. Completion was therefore assessed using the persistent workflow records and SQLite attempt/admission audit, rather than treating that blank field as a workflow failure.

## 8. Acceptance decision

**S6 M5 admission validation: PASS**

The required simultaneous submission levels 1, 2, 4 and 8 completed successfully. Across the audited load levels, the selected worker's observed overlapping attempts and reservations never exceeded its declared concurrency limit of one. All audited reservations were released, and no active reservation remained after each completed batch.

M5 code baseline remains the separate commit `fe4b0cd`. This report is a separate validation-evidence commit.