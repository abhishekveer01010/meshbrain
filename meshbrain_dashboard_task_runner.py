"""Run a dashboard-generated workflow through MeshBrain's existing resilient engine."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workflow", required=True)
    parser.add_argument("--image")
    parser.add_argument("--text-file")
    parser.add_argument("--inputs-json", help="JSON object mapping workflow input names to local file paths.")
    parser.add_argument("--scheduler", default="round-robin", choices=("round-robin", "first", "latency-aware", "capability-aware"))
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent
    workflow_path = Path(args.workflow).resolve()
    if not workflow_path.is_file():
        raise FileNotFoundError(f"Workflow definition not found: {workflow_path}")
    provided_modes = sum(bool(value) for value in (args.image, args.text_file, args.inputs_json))
    if provided_modes != 1:
        raise ValueError("Provide exactly one of --image, --text-file or --inputs-json.")

    supplied_inputs = {}
    if args.image:
        image_path = Path(args.image).resolve()
        if not image_path.is_file():
            raise FileNotFoundError(f"Image input not found: {image_path}")
        supplied_inputs["image"] = str(image_path)
    elif args.text_file:
        text_path = Path(args.text_file).resolve()
        if not text_path.is_file():
            raise FileNotFoundError(f"Text input not found: {text_path}")
        text = text_path.read_text(encoding="utf-8-sig")
        if not text.strip():
            raise ValueError("Text input is empty.")
        if len(text) > 16000:
            raise ValueError("Text input exceeds the dashboard generic-LLM limit of 16,000 characters.")
        supplied_inputs["text"] = text.strip()
    else:
        inputs_path = Path(args.inputs_json).resolve()
        if not inputs_path.is_file():
            raise FileNotFoundError(f"Workflow input map not found: {inputs_path}")
        try:
            input_map = json.loads(inputs_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise ValueError(f"Workflow input map is invalid: {error}") from error
        if not isinstance(input_map, dict) or not input_map:
            raise ValueError("Workflow input map must be a non-empty JSON object.")
        for input_name, raw_path in input_map.items():
            if not isinstance(input_name, str) or not isinstance(raw_path, str):
                raise ValueError("Workflow input map keys and file paths must be strings.")
            image_path = Path(raw_path).resolve()
            if not image_path.is_file():
                raise FileNotFoundError(f"Workflow input '{input_name}' not found: {image_path}")
            supplied_inputs[input_name] = str(image_path)

    import meshbrain_workflow_engine as engine
    from meshbrain_resilience import run_resilient_workflow

    engine.COORDINATOR_URL = engine.resolve_coordinator_url(engine.CONFIG, timeout=15)
    print("[DASHBOARD RUNNER] Coordinator:", engine.COORDINATOR_URL, flush=True)
    run_resilient_workflow(
        workflow_path=workflow_path,
        supplied_inputs=supplied_inputs,
        scheduler_policy=args.scheduler,
        project_directory=project_root,
        resilience_config=engine.CONFIG.get("resilience", {}),
        resume_workflow_id=None,
        load_workflow_fn=engine.load_workflow,
        validate_workflow_inputs_fn=engine.validate_workflow_inputs,
        discover_workers_fn=engine.discover_workers,
        select_worker_fn=engine.select_worker,
        execute_remote_task_fn=engine.execute_remote_task,
        sha256_file=engine.sha256_file,
        save_run_record_fn=engine.save_run_record,
        get_registry_nodes_fn=engine.get_registry_nodes,
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"[DASHBOARD RUNNER] FAILED: {type(error).__name__}: {error}", file=sys.stderr, flush=True)
        raise SystemExit(1)
