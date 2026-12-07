import os
import sys
import unittest
from pathlib import Path

# Make the MeshBrain project root importable whether pytest is invoked as
# `pytest` or `python -m pytest` on Windows and Unix-like systems.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

if not (PROJECT_ROOT / "meshbrain_dashboard.py").is_file():
    raise FileNotFoundError(
        f"meshbrain_dashboard.py was not found in the project root: {PROJECT_ROOT}. "
        "Copy the updated dashboard module into the MeshBrain root directory."
    )

from meshbrain_dashboard import (
    DASHBOARD_HTML,
    _normalize_coordinator_url,
    _pid_is_alive,
    _preview_output,
    _resolve_workflow_outputs,
    _build_workflow_visualization,
    _percentile,
    _build_dashboard_analytics,
    _load_m5_s6_baseline,
    _build_live_capability_distribution,
    _workflow_output_quality_warnings,
    _attempt_metrics_quality_warnings,
    _ensure_onboarding_node_id_available,
    _workflow_for_operation,
    _operation_catalog,
    _infer_operation,
)


class DashboardResultFirstTests(unittest.TestCase):
    def test_resolves_multiple_stage_outputs_from_workflow_refs(self):
        stages = [
            {"stage_id": "extract_text", "status": "completed", "output_data": {"text": "Extracted page text"}},
            {"stage_id": "summarize_text", "status": "completed", "output_data": {"summary": "- Point one\n- Point two"}},
        ]
        definition = {
            "output": {
                "ocr_text": {"$ref": "tasks.extract_text.output.text"},
                "summary": {"$ref": "tasks.summarize_text.output.summary"},
            }
        }
        self.assertEqual(
            _resolve_workflow_outputs(definition, stages),
            {"ocr_text": "Extracted page text", "summary": "- Point one\n- Point two"},
        )

    def test_falls_back_to_completed_stage_output_when_no_final_ref_exists(self):
        stages = [{"stage_id": "extract_text", "status": "completed", "output_data": {"text": "OCR"}}]
        self.assertEqual(_resolve_workflow_outputs({}, stages), {"extract_text": {"text": "OCR"}})

    def test_preview_is_compact_and_whitespace_normalized(self):
        self.assertEqual(_preview_output({"summary": "- first\n- second"}), "- first - second")
        self.assertEqual(len(_preview_output("x" * 300)), 220)

    def test_partial_stage_preview_is_readable_not_raw_nested_json(self):
        preview = _preview_output({"extract_text": {"text": "The Midnight Inventory"}})
        self.assertEqual(preview, "OCR: The Midnight Inventory")

    def test_summary_quality_warning_detects_excess_bullets_and_obvious_mid_phrase_end(self):
        definition = {"tasks": [{"id": "summarize_text", "type": "summarize", "parameters": {"max_bullets": 3}}]}
        output = {"summary": "- First item.\n- Second item.\n- Third item.\n- Fourth item.\n- Tariq locked the"}
        warnings = _workflow_output_quality_warnings(definition, output)
        self.assertEqual(len(warnings), 2)
        self.assertIn("requested at most 3", warnings[0])
        self.assertIn("end mid-phrase", warnings[1])

    def test_complete_summary_does_not_get_false_truncation_warning(self):
        definition = {"tasks": [{"id": "summarize_text", "type": "summarize", "parameters": {"max_bullets": 3}}]}
        output = {"summary": "- First item.\n- Second item.\n- Third item."}
        self.assertEqual(_workflow_output_quality_warnings(definition, output), [])

    def test_coordinator_discovery_defaults_to_auto(self):
        self.assertEqual(_normalize_coordinator_url(None), "auto")
        self.assertEqual(_normalize_coordinator_url(" AUTO "), "auto")
        self.assertEqual(_normalize_coordinator_url("http://10.0.0.5:8000"), "http://10.0.0.5:8000")
        with self.assertRaises(ValueError):
            _normalize_coordinator_url("10.0.0.5:8000")

    def test_pid_check_is_non_destructive(self):
        self.assertTrue(_pid_is_alive(os.getpid()))
        self.assertFalse(_pid_is_alive(2**30))

    def test_dashboard_contains_live_run_and_history_result_surfaces(self):
        for marker in ("liveRunStages", "liveRunFinal", "liveRunLog", "Result preview", "openHistory"):
            self.assertIn(marker, DASHBOARD_HTML)

    def test_builds_sequential_dag_edges_and_stage_placement(self):
        definition = {"tasks": [
            {"id": "extract_text", "type": "ocr", "depends_on": []},
            {"id": "summarize_text", "type": "summarize", "depends_on": ["extract_text"]},
        ]}
        stages = [
            {"stage_id": "extract_text", "task_type": "ocr", "status": "completed", "attempts": [
                {"attempt_no": 1, "node_id": "android-ocr-02", "accepted": 1, "status": "completed"}
            ]},
            {"stage_id": "summarize_text", "task_type": "summarize", "status": "running", "attempts": [
                {"attempt_no": 1, "node_id": "windows-llm-01", "accepted": 0, "status": "dispatched"}
            ]},
        ]
        model = _build_workflow_visualization(definition, stages, {"started_at": "2026-11-26T10:00:00+00:00"})
        self.assertEqual(model["edges"], [{"source": "extract_text", "target": "summarize_text"}])
        self.assertEqual(model["nodes"][0]["accepted_worker"], "android-ocr-02")
        self.assertEqual(model["nodes"][1]["latest_worker"], "windows-llm-01")

    def test_builds_parallel_dag_branches_and_join(self):
        definition = {"tasks": [
            {"id": "extract_text", "type": "ocr", "depends_on": []},
            {"id": "classify_image", "type": "vision", "depends_on": []},
            {"id": "synthesize", "type": "summarize", "depends_on": ["extract_text", "classify_image"]},
        ]}
        model = _build_workflow_visualization(definition, [], {"started_at": "2026-11-26T10:00:00+00:00"})
        self.assertEqual(len(model["nodes"]), 3)
        self.assertEqual(model["edges"], [
            {"source": "extract_text", "target": "synthesize"},
            {"source": "classify_image", "target": "synthesize"},
        ])

    def test_timeline_contains_dispatch_finish_lease_and_acceptance(self):
        definition = {"tasks": [{"id": "summarize", "type": "summarize", "depends_on": []}]}
        stages = [{"stage_id": "summarize", "task_type": "summarize", "status": "completed", "attempts": [
            {"attempt_id": "a1", "attempt_no": 1, "node_id": "windows-llm-01",
             "status": "completed", "dispatched_at": "2026-11-26T10:00:00+00:00",
             "finished_at": "2026-11-26T10:00:04+00:00",
             "lease_expires_at": "2026-11-26T10:00:30+00:00",
             "execution_ms": 3900, "roundtrip_ms": 40, "accepted": 1}
        ]}]
        model = _build_workflow_visualization(definition, stages, {
            "started_at": "2026-11-26T10:00:00+00:00",
            "finished_at": "2026-11-26T10:00:04+00:00"
        })
        attempt = model["timeline"]["attempts"][0]
        self.assertEqual(attempt["lease_expires_at"], "2026-11-26T10:00:30+00:00")
        self.assertTrue(attempt["accepted"])
        self.assertEqual(attempt["execution_ms"], 3900)

    def test_dashboard_contains_dag_and_timeline_in_live_and_history_views(self):
        for marker in ("liveRunDag", "liveRunTimeline", "workflowDag", "workflowTimeline", "function renderDag", "function renderTimeline"):
            self.assertIn(marker, DASHBOARD_HTML)

    def test_recent_activity_uses_semantic_cards_not_table_rows_inside_a_div(self):
        self.assertIn('id="recentJobs" class="recent-activity-list"', DASHBOARD_HTML)
        self.assertIn("function renderRecentActivity(jobs)", DASHBOARD_HTML)
        self.assertIn('class="recent-preview"', DASHBOARD_HTML)

    def test_dashboard_generated_summarization_workflows_set_explicit_output_budget(self):
        from tempfile import TemporaryDirectory
        import json
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "workflows").mkdir()
            (root / "workflows" / "image_to_summary.json").write_text(json.dumps({
                "workflow_version": "1.0",
                "workflow_name": "image_to_summary",
                "tasks": [{"id": "summarize_text", "type": "summarize", "depends_on": [], "parameters": {"max_bullets": 3}}],
                "output": {"summary": {"$ref": "tasks.summarize_text.output.summary"}}
            }), encoding="utf-8")
            workflow = _workflow_for_operation(root, "summarize_image", "launch1", "Summarize this image")
        summary_task = next(task for task in workflow["tasks"] if task["type"] == "summarize")
        self.assertEqual(summary_task["parameters"]["max_tokens"], 224)


class DashboardTopologyAnalyticsTests(unittest.TestCase):
    def make_db(self):
        import sqlite3
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.executescript("""
            CREATE TABLE workflows (
                workflow_id TEXT PRIMARY KEY, status TEXT NOT NULL,
                started_at TEXT NOT NULL, finished_at TEXT
            );
            CREATE TABLE stages (
                logical_task_id TEXT PRIMARY KEY, workflow_id TEXT NOT NULL,
                stage_id TEXT NOT NULL, task_type TEXT NOT NULL
            );
            CREATE TABLE attempts (
                attempt_id TEXT PRIMARY KEY, logical_task_id TEXT NOT NULL,
                node_id TEXT NOT NULL, status TEXT NOT NULL, accepted INTEGER NOT NULL,
                execution_ms REAL, roundtrip_ms REAL, dispatched_at TEXT, finished_at TEXT
            );
        """)
        conn.executemany("INSERT INTO workflows VALUES(?,?,?,?)", [
            ("w1", "completed", "2026-11-25T10:00:00+00:00", "2026-11-25T10:00:06+00:00"),
            ("w2", "partial", "2026-11-25T11:00:00+00:00", "2026-11-25T11:00:03+00:00"),
            ("w3", "running", "2026-11-26T12:00:00+00:00", None),
        ])
        conn.executemany("INSERT INTO stages VALUES(?,?,?,?)", [
            ("l1", "w1", "extract_text", "ocr"),
            ("l2", "w1", "summarize_text", "summarize"),
            ("l3", "w2", "summarize_text", "summarize"),
        ])
        conn.executemany("INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?)", [
            ("a1", "l1", "android-ocr-02", "completed", 1, 1000, 100, "2026-11-25T10:00:00+00:00", "2026-11-25T10:00:01+00:00"),
            ("a2", "l1", "android-ocr-02", "completed", 1, 1200, 120, "2026-11-25T10:00:01+00:00", "2026-11-25T10:00:02+00:00"),
            ("a3", "l2", "windows-llm-01", "completed", 1, 5000, 30, "2026-11-25T10:00:02+00:00", "2026-11-25T10:00:06+00:00"),
            ("a4", "l3", "android-ocr-01", "failed", 0, None, 80, "2026-11-25T11:00:00+00:00", "2026-11-25T11:00:03+00:00"),
            ("a5", "l3", "android-ocr-01", "deferred", 0, None, None, "2026-11-25T11:00:00+00:00", None),
        ])
        return conn

    def test_percentile_uses_nearest_rank_and_handles_empty_values(self):
        self.assertEqual(_percentile([1, 2, 3, 4], 0.50), 2.0)
        self.assertEqual(_percentile([1, 2, 3, 4], 0.95), 4.0)
        self.assertIsNone(_percentile([], 0.95))

    def test_analytics_splits_latency_by_worker_and_task(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        conn = self.make_db()
        with TemporaryDirectory() as tmp:
            payload = _build_dashboard_analytics(conn, Path(tmp))
        self.assertEqual(payload["summary"]["total_workflows"], 3)
        self.assertEqual(payload["summary"]["completed_workflows"], 1)
        self.assertEqual(payload["summary"]["partial_workflows"], 1)
        self.assertEqual(payload["summary"]["running_workflows"], 1)
        ocr = next(item for item in payload["by_worker_task"] if item["node_id"] == "android-ocr-02")
        self.assertEqual(ocr["task_type"], "ocr")
        self.assertEqual(ocr["accepted"], 2)
        self.assertEqual(ocr["avg_execution_ms"], 1100.0)
        self.assertEqual(ocr["p95_execution_ms"], 1200.0)
        conn.close()

    def test_analytics_counts_deferred_and_failed_attempt_outcomes(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        conn = self.make_db()
        with TemporaryDirectory() as tmp:
            payload = _build_dashboard_analytics(conn, Path(tmp))
        self.assertEqual(payload["attempt_status_counts"]["failed"], 1)
        self.assertEqual(payload["attempt_status_counts"]["deferred"], 1)
        self.assertEqual(payload["summary"]["accepted_attempts"], 3)
        conn.close()

    def test_m5_s6_loader_reads_report_as_measured_evidence(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "validation").mkdir()
            (root / "validation" / "M5_S6_Load_Test_Report.md").write_text(
                "| Concurrent submissions | Completed workflows | Completed stage attempts | Batch wall time | Throughput |\n"
                "| 1 | 1/1 | 2/2 | 8.195 s | 7.32 workflows/min |\n"
                "| 2 | 2/2 | 4/4 | 13.605 s | 8.82 workflows/min |\n",
                encoding="utf-8"
            )
            data = _load_m5_s6_baseline(root)
        self.assertEqual(data["measurement_type"], "measured")
        self.assertEqual([p["concurrent_submissions"] for p in data["points"]], [1, 2])
        self.assertEqual(data["points"][0]["workflows_per_minute"], 7.32)

    def test_missing_m5_report_does_not_create_fake_benchmark(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        with TemporaryDirectory() as tmp:
            self.assertIsNone(_load_m5_s6_baseline(Path(tmp)))

    def test_live_capability_distribution_uses_all_online_workers_and_normalizes_status(self):
        nodes = [
            {"node_id": "windows-llm-01", "status": "online", "tasks": ["ocr", "summarize", "vision"]},
            {"node_id": "android-ocr-01", "status": "ONLINE", "tasks": ["ocr", "summarize"]},
            {"node_id": "android-ocr-02", "status": "offline", "tasks": ["ocr"]},
        ]
        distribution = _build_live_capability_distribution(nodes)
        by_task = {item["task_type"]: item for item in distribution}
        self.assertEqual(by_task["ocr"]["worker_count"], 2)
        self.assertEqual(by_task["ocr"]["workers"], ["android-ocr-01", "windows-llm-01"])
        self.assertEqual(by_task["summarize"]["worker_count"], 2)
        self.assertEqual(by_task["vision"]["workers"], ["windows-llm-01"])

    def test_analytics_uses_fresh_live_snapshot_for_capability_panel(self):
        self.assertIn('payload["capability_distribution"] = _build_live_capability_distribution(payload["live_nodes"])',
                      Path(PROJECT_ROOT / "meshbrain_dashboard.py").read_text(encoding="utf-8"))
        self.assertIn("renderCapabilityDistribution(data.capability_distribution || [])", DASHBOARD_HTML)

    def test_dashboard_contains_dynamic_topology_and_analytics_views(self):
        for marker in (
            'id="clusterTopology"', 'function renderTopology(nodes)',
            'id="perfKpis"', 'id="workflowActivity"', 'id="attemptOutcomes"',
            'id="s6LoadTest"', 'id="liveResourceMetrics"', 'function renderResourceMetrics(nodes)', 'function renderMetricChart(rows)',
            'function renderActivityChart(rows)', 'data.by_worker_task',
        ):
            self.assertIn(marker, DASHBOARD_HTML)

    def test_generic_llm_operations_are_exposed_only_when_an_online_worker_advertises_llm(self):
        catalog = _operation_catalog([
            {"node_id": "android-ocr-01", "status": "online", "tasks": ["ocr", "summarize"]},
            {"node_id": "windows-llm-01", "status": "online", "tasks": ["ocr", "summarize", "llm", "vision"]},
        ], PROJECT_ROOT)
        self.assertTrue(catalog["local_chat"]["supported"])
        self.assertTrue(catalog["code_generation"]["supported"])
        self.assertTrue(catalog["document_qa"]["supported"])
        without_llm = _operation_catalog([
            {"node_id": "android-ocr-01", "status": "online", "tasks": ["ocr", "summarize"]},
        ], PROJECT_ROOT)
        self.assertFalse(without_llm["local_chat"]["supported"])
        self.assertFalse(without_llm["document_qa"]["supported"])

    def test_deterministic_router_identifies_local_chat_and_code_generation(self):
        nodes = [{"node_id": "windows-llm-01", "status": "online", "tasks": ["llm"]}]
        catalog = _operation_catalog(nodes, PROJECT_ROOT)
        self.assertEqual(_infer_operation("Explain recursion with a simple example", "auto", "", False, catalog)[0], "local_chat")
        self.assertEqual(_infer_operation("Write a Python function to sort a list", "auto", "", False, catalog)[0], "code_generation")

    def test_document_qa_text_workflow_uses_generic_llm_and_question(self):
        workflow = _workflow_for_operation(
            PROJECT_ROOT, "document_qa", "launch-docqa", "What is the invoice total?",
            text_content="Invoice total: Rs. 1250.", image_input=False,
        )
        self.assertEqual(workflow["workflow_name"], "dashboard_text_document_qa")
        task = workflow["tasks"][0]
        self.assertEqual(task["type"], "llm")
        self.assertEqual(task["parameters"]["operation"], "document_qa")
        self.assertEqual(task["parameters"]["question"], "What is the invoice total?")
        self.assertEqual(workflow["output"]["answer"]["$ref"], "tasks.answer_question.output.text")

    def test_document_qa_image_workflow_is_ocr_then_generic_llm(self):
        workflow = _workflow_for_operation(
            PROJECT_ROOT, "document_qa", "launch-image-docqa", "What is the invoice total?",
            image_input=True,
        )
        self.assertEqual([task["type"] for task in workflow["tasks"]], ["ocr", "llm"])
        self.assertEqual(workflow["tasks"][1]["depends_on"], ["extract_text"])
        self.assertEqual(workflow["tasks"][1]["parameters"]["operation"], "document_qa")
        self.assertEqual(workflow["output"]["source_text"]["$ref"], "tasks.extract_text.output.text")

    def test_chat_and_code_workflows_use_generic_llm_contract(self):
        chat = _workflow_for_operation(
            PROJECT_ROOT, "local_chat", "launch-chat", "Explain DNS in simple terms",
            text_content="Explain DNS in simple terms", chat_history=[{"role": "user", "content": "What is an IP?"}],
        )
        code = _workflow_for_operation(
            PROJECT_ROOT, "code_generation", "launch-code", "Write a function to reverse a string",
            text_content="Write a function to reverse a string", language="javascript",
        )
        self.assertEqual(chat["tasks"][0]["type"], "llm")
        self.assertEqual(chat["tasks"][0]["parameters"]["operation"], "chat")
        self.assertEqual(chat["tasks"][0]["parameters"]["max_tokens"], 512)
        self.assertEqual(len(chat["tasks"][0]["parameters"]["history"]), 1)
        self.assertEqual(code["tasks"][0]["type"], "llm")
        self.assertEqual(code["tasks"][0]["parameters"]["max_tokens"], 512)
        self.assertEqual(code["tasks"][0]["parameters"]["operation"], "code")
        self.assertEqual(code["tasks"][0]["parameters"]["language"], "javascript")

    def test_workbench_exposes_new_llm_operations_and_code_language(self):
        for marker in ('value="local_chat"', 'value="code_generation"', 'value="document_qa"', 'id="codeLanguage"'):
            self.assertIn(marker, DASHBOARD_HTML)

    def test_windows_onboarding_bundle_includes_generic_llm_prompt_module(self):
        source = (PROJECT_ROOT / "meshbrain_dashboard.py").read_text(encoding="utf-8")
        self.assertIn('"meshbrain_llm.py"', source)
        self.assertIn("generic chat/code/document-Q&A executor", source)

    def test_onboarding_rejects_node_id_already_online_or_suspect(self):
        with self.assertRaisesRegex(ValueError, "already present"):
            _ensure_onboarding_node_id_available("windows-llm-02", [
                {"node_id": "windows-llm-02", "status": "online"}
            ])
        with self.assertRaisesRegex(ValueError, "already present"):
            _ensure_onboarding_node_id_available("windows-llm-02", [
                {"node_id": "windows-llm-02", "status": "suspect"}
            ])

    def test_onboarding_allows_node_id_not_active(self):
        _ensure_onboarding_node_id_available("windows-llm-02", [
            {"node_id": "windows-llm-02", "status": "offline"}
        ])
        _ensure_onboarding_node_id_available("windows-llm-02", [])

    def test_worker_bundle_installer_supports_python_without_py_launcher(self):
        source = (PROJECT_ROOT / "meshbrain_dashboard.py").read_text(encoding="utf-8")
        self.assertIn("python --version >nul 2>nul", source)
        self.assertIn("py -3 --version >nul 2>nul", source)
        self.assertIn("requirements-worker.txt", source)

    def test_worker_reported_llm_truncation_becomes_explicit_quality_warning(self):
        warnings = _attempt_metrics_quality_warnings([
            {"stage_id": "answer_question", "attempts": [
                {"attempt_no": 1, "node_id": "windows-llm-01", "metrics": {
                    "finish_reason": "length", "output_truncated": True, "generated_tokens": 512
                }}
            ]}
        ])
        self.assertEqual(len(warnings), 1)
        self.assertIn("reported output truncation", warnings[0])
        self.assertIn("windows-llm-01", warnings[0])

    def test_no_truncation_warning_when_worker_finishes_normally(self):
        warnings = _attempt_metrics_quality_warnings([
            {"stage_id": "llm_response", "attempts": [
                {"attempt_no": 1, "node_id": "windows-llm-01", "metrics": {
                    "finish_reason": "stop", "output_truncated": False
                }}
            ]}
        ])
        self.assertEqual(warnings, [])


if __name__ == "__main__":
    unittest.main()
