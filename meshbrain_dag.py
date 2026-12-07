
import re
import json
import math

from pathlib import Path


IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_-]*$")
WORKFLOW_INPUT_PATTERN = re.compile(
    r"^workflow\.inputs\.([A-Za-z][A-Za-z0-9_-]*)$"
)


class WorkflowValidationError(Exception):
    pass


def validate_identifier(value, field_name):
    if not isinstance(value, str) or not IDENTIFIER_PATTERN.fullmatch(value):
        raise WorkflowValidationError(
            f"Invalid identifier for {field_name}: {value}"
        )


def find_references(value, location="$"):
    references = []

    if isinstance(value, dict):
        if "$ref" in value:
            if set(value.keys()) != {"$ref"}:
                raise WorkflowValidationError(
                    f"Reference at {location} must contain only '$ref'."
                )

            reference = value["$ref"]

            if not isinstance(reference, str):
                raise WorkflowValidationError(
                    f"Reference at {location} must be a string."
                )

            references.append((reference, location))

        elif "$concat" in value:
            if set(value.keys()) != {"$concat"}:
                raise WorkflowValidationError(
                    f"Concatenation at {location} must contain only '$concat'."
                )

            parts = value["$concat"]
            if not isinstance(parts, list) or not parts:
                raise WorkflowValidationError(
                    f"Concatenation at {location} must contain a non-empty list."
                )

            for index, part in enumerate(parts):
                part_location = f"{location}.$concat[{index}]"
                if isinstance(part, str):
                    continue
                if not isinstance(part, dict) or not any(
                    operator in part for operator in ("$ref", "$concat", "$truncate")
                ):
                    raise WorkflowValidationError(
                        f"Concatenation part at {part_location} must be a string "
                        "or a supported expression."
                    )
                references.extend(find_references(part, part_location))

        elif "$truncate" in value:
            if set(value.keys()) != {"$truncate"}:
                raise WorkflowValidationError(
                    f"Truncation at {location} must contain only '$truncate'."
                )

            spec = value["$truncate"]
            if not isinstance(spec, dict) or not {"value", "max_chars"}.issubset(spec):
                raise WorkflowValidationError(
                    f"Truncation at {location} requires 'value' and 'max_chars'."
                )
            if set(spec.keys()) - {"value", "max_chars", "suffix"}:
                raise WorkflowValidationError(
                    f"Truncation at {location} contains unsupported fields."
                )

            max_chars = spec["max_chars"]
            if (
                isinstance(max_chars, bool)
                or not isinstance(max_chars, int)
                or max_chars <= 0
            ):
                raise WorkflowValidationError(
                    f"Truncation max_chars at {location} must be a positive integer."
                )

            suffix = spec.get("suffix", "…[truncated]")
            if not isinstance(suffix, str) or len(suffix) >= max_chars:
                raise WorkflowValidationError(
                    f"Truncation suffix at {location} must be a string shorter than max_chars."
                )

            truncate_value = spec["value"]
            if not isinstance(truncate_value, (str, dict)):
                raise WorkflowValidationError(
                    f"Truncation value at {location} must be a string or supported expression."
                )
            if isinstance(truncate_value, dict):
                if not any(
                    operator in truncate_value
                    for operator in ("$ref", "$concat", "$truncate")
                ):
                    raise WorkflowValidationError(
                        f"Truncation value at {location} must be a supported expression."
                    )
                references.extend(
                    find_references(truncate_value, f"{location}.$truncate.value")
                )

        else:
            for key, child in value.items():
                if isinstance(key, str) and key.startswith("$"):
                    raise WorkflowValidationError(
                        f"Unsupported expression operator '{key}' at {location}."
                    )
                references.extend(
                    find_references(child, f"{location}.{key}")
                )

    elif isinstance(value, list):
        for index, child in enumerate(value):
            references.extend(
                find_references(child, f"{location}[{index}]")
            )

    return references


def parse_reference(reference):
    input_match = WORKFLOW_INPUT_PATTERN.fullmatch(reference)

    if input_match:
        return {
            "kind": "workflow_input",
            "name": input_match.group(1)
        }

    parts = reference.split(".")

    if (
        len(parts) >= 4
        and parts[0] == "tasks"
        and parts[2] == "output"
        and all(IDENTIFIER_PATTERN.fullmatch(part) for part in parts[1:])
    ):
        return {
            "kind": "task_output",
            "task_id": parts[1],
            "output_path": parts[3:]
        }

    raise WorkflowValidationError(
        f"Unsupported reference expression: {reference}"
    )


def validate_references(value, workflow_inputs, task_ids):
    for reference, location in find_references(value):
        parsed = parse_reference(reference)

        if parsed["kind"] == "workflow_input":
            name = parsed["name"]

            if name not in workflow_inputs:
                raise WorkflowValidationError(
                    f"Unknown workflow input '{name}' at {location}."
                )

        elif parsed["kind"] == "task_output":
            task_id = parsed["task_id"]

            if task_id not in task_ids:
                raise WorkflowValidationError(
                    f"Reference points to unknown task '{task_id}'."
                )


def get_task_ancestors(task_id, dependencies):
    ancestors = set()
    stack = list(dependencies[task_id])

    while stack:
        current = stack.pop()

        if current in ancestors:
            continue

        ancestors.add(current)
        stack.extend(dependencies[current])

    return ancestors


def topological_order(workflow):
    tasks = workflow["tasks"]
    dependencies = {
        task["id"]: list(task["depends_on"])
        for task in tasks
    }

    original_order = [
        task["id"] for task in tasks
    ]

    remaining = {
        task_id: set(dependencies[task_id])
        for task_id in original_order
    }

    ordered = []

    while remaining:
        ready = [
            task_id
            for task_id in original_order
            if task_id in remaining
            and not remaining[task_id]
        ]

        if not ready:
            cyclic_tasks = list(remaining.keys())

            raise WorkflowValidationError(
                f"Circular dependency detected among: {cyclic_tasks}"
            )

        for task_id in ready:
            ordered.append(task_id)
            del remaining[task_id]

        for remaining_dependencies in remaining.values():
            remaining_dependencies.difference_update(ready)

    return ordered


def validate_workflow(workflow):
    if not isinstance(workflow, dict):
        raise WorkflowValidationError(
            "Workflow must be a JSON object."
        )

    if workflow.get("workflow_version") != "1.0":
        raise WorkflowValidationError(
            "Unsupported workflow version."
        )

    workflow_name = workflow.get("workflow_name")

    if not isinstance(workflow_name, str) or not workflow_name.strip():
        raise WorkflowValidationError(
            "A valid workflow_name is required."
        )

    workflow_inputs = workflow.get("inputs")

    if not isinstance(workflow_inputs, dict):
        raise WorkflowValidationError(
            "Workflow inputs must be an object."
        )

    for input_name, definition in workflow_inputs.items():
        validate_identifier(input_name, "workflow input")

        if not isinstance(definition, dict):
            raise WorkflowValidationError(
                f"Input definition '{input_name}' must be an object."
            )

        if not isinstance(definition.get("type"), str):
            raise WorkflowValidationError(
                f"Input '{input_name}' must declare a type."
            )

        if not isinstance(definition.get("required"), bool):
            raise WorkflowValidationError(
                f"Input '{input_name}' must declare required as a boolean."
            )

    tasks = workflow.get("tasks")

    if not isinstance(tasks, list) or not tasks:
        raise WorkflowValidationError(
            "Workflow must contain at least one task."
        )

    task_ids = set()
    dependencies = {}

    for task in tasks:
        if not isinstance(task, dict):
            raise WorkflowValidationError(
                "Every task must be an object."
            )

        task_id = task.get("id")
        validate_identifier(task_id, "task ID")

        if task_id in task_ids:
            raise WorkflowValidationError(
                f"Duplicate task ID: {task_id}"
            )

        task_ids.add(task_id)

        task_type = task.get("type")

        if not isinstance(task_type, str) or not task_type.strip():
            raise WorkflowValidationError(
                f"Task '{task_id}' must declare a task type."
            )

        depends_on = task.get("depends_on")

        if not isinstance(depends_on, list):
            raise WorkflowValidationError(
                f"Task '{task_id}' dependencies must be a list."
            )

        if not all(isinstance(item, str) for item in depends_on):
            raise WorkflowValidationError(
                f"Task '{task_id}' has an invalid dependency."
            )

        if len(depends_on) != len(set(depends_on)):
            raise WorkflowValidationError(
                f"Task '{task_id}' contains duplicate dependencies."
            )

        if task_id in depends_on:
            raise WorkflowValidationError(
                f"Task '{task_id}' cannot depend on itself."
            )

        dependencies[task_id] = depends_on

        task_input = task.get("input", {})
        parameters = task.get("parameters", {})

        if not isinstance(task_input, dict):
            raise WorkflowValidationError(
                f"Task '{task_id}' input must be an object."
            )

        if not isinstance(parameters, dict):
            raise WorkflowValidationError(
                f"Task '{task_id}' parameters must be an object."
            )

    for task_id, task_dependencies in dependencies.items():
        for dependency in task_dependencies:
            if dependency not in task_ids:
                raise WorkflowValidationError(
                    f"Task '{task_id}' depends on unknown task '{dependency}'."
                )

    topological = topological_order(workflow)

    for task in tasks:
        task_id = task["id"]

        validate_references(
            task.get("input", {}),
            workflow_inputs,
            task_ids
        )

        for reference, location in find_references(
            task.get("input", {})
        ):
            parsed = parse_reference(reference)

            if parsed["kind"] == "task_output":
                producer = parsed["task_id"]

                ancestors = get_task_ancestors(
                    task_id,
                    dependencies
                )

                if producer not in ancestors:
                    raise WorkflowValidationError(
                        f"Task '{task_id}' references output from "
                        f"'{producer}' without declaring a dependency."
                    )

    workflow_output = workflow.get("output")

    if not isinstance(workflow_output, dict) or not workflow_output:
        raise WorkflowValidationError(
            "Workflow must declare a non-empty output object."
        )

    validate_references(
        workflow_output,
        workflow_inputs,
        task_ids
    )

    return {
        "workflow_name": workflow_name,
        "task_count": len(tasks),
        "topological_order": topological
    }


def load_workflow(path):
    path = Path(path)

    if not path.is_file():
        raise FileNotFoundError(
            f"Workflow file not found: {path}"
        )

    try:
        workflow = json.loads(
            path.read_text(encoding="utf-8")
        )
    except json.JSONDecodeError as error:
        raise WorkflowValidationError(
            f"Invalid workflow JSON: {error}"
        ) from error

    validate_workflow(workflow)

    return workflow


def get_ready_tasks(workflow, task_states=None):
    if task_states is None:
        task_states = {}

    ready_tasks = []

    for task in workflow["tasks"]:
        task_id = task["id"]

        if task_states.get(task_id, "pending") != "pending":
            continue

        dependencies = task["depends_on"]

        if all(
            task_states.get(dependency) == "completed"
            for dependency in dependencies
        ):
            ready_tasks.append(task_id)

    return ready_tasks



def order_ready_tasks_by_upward_rank(workflow, ready_task_ids, duration_estimates=None):
    """Order ready DAG tasks by HEFT-inspired upward rank, preserving stable ties."""
    tasks = {task["id"]: task for task in workflow["tasks"]}
    duration_estimates = duration_estimates or {}
    if not isinstance(duration_estimates, dict):
        raise WorkflowValidationError("Duration estimates must be an object.")

    successors = {task_id: [] for task_id in tasks}
    original_order = {
        task["id"]: index for index, task in enumerate(workflow["tasks"])
    }

    for task in workflow["tasks"]:
        for dependency in task.get("depends_on", []):
            if dependency not in successors:
                raise WorkflowValidationError(
                    f"Unknown dependency '{dependency}' while ranking tasks."
                )
            successors[dependency].append(task["id"])

    ranks = {}
    visiting = set()

    def rank(task_id):
        if task_id in ranks:
            return ranks[task_id]
        if task_id in visiting:
            raise WorkflowValidationError(
                f"Circular dependency detected while ranking '{task_id}'."
            )
        if task_id not in tasks:
            raise WorkflowValidationError(f"Unknown task '{task_id}' while ranking.")

        task = tasks[task_id]
        estimate = task.get("estimated_duration_seconds")
        if estimate is None:
            estimate = duration_estimates.get(task["type"], 1.0)

        if (
            isinstance(estimate, bool)
            or not isinstance(estimate, (int, float))
            or not math.isfinite(float(estimate))
            or estimate <= 0
        ):
            estimate = 1.0

        visiting.add(task_id)
        downstream = [
            rank(successor) for successor in successors[task_id]
        ]
        visiting.remove(task_id)

        ranks[task_id] = float(estimate) + max(downstream, default=0.0)
        return ranks[task_id]

    for task_id in ready_task_ids:
        rank(task_id)

    return sorted(
        ready_task_ids,
        key=lambda task_id: (-ranks[task_id], original_order[task_id]),
    )


def resolve_references(value, workflow_inputs, task_results):
    if isinstance(value, dict):
        if "$ref" in value:
            reference = parse_reference(value["$ref"])

            if reference["kind"] == "workflow_input":
                return workflow_inputs[reference["name"]]

            task_id = reference["task_id"]

            if task_id not in task_results:
                raise WorkflowValidationError(
                    f"Result for task '{task_id}' is unavailable."
                )

            current = task_results[task_id].get("output", {})

            for field in reference["output_path"]:
                if not isinstance(current, dict) or field not in current:
                    raise WorkflowValidationError(
                        f"Cannot resolve reference: {value['$ref']}"
                    )

                current = current[field]

            return current

        if "$concat" in value:
            if set(value.keys()) != {"$concat"} or not isinstance(value["$concat"], list):
                raise WorkflowValidationError("Invalid $concat expression.")
            parts = [
                resolve_references(part, workflow_inputs, task_results)
                for part in value["$concat"]
            ]
            if not all(isinstance(part, str) for part in parts):
                raise WorkflowValidationError(
                    "$concat expressions can combine strings only."
                )
            return "".join(parts)

        if "$truncate" in value:
            if set(value.keys()) != {"$truncate"}:
                raise WorkflowValidationError("Invalid $truncate expression.")
            spec = value["$truncate"]
            if not isinstance(spec, dict):
                raise WorkflowValidationError("Invalid $truncate specification.")
            max_chars = spec.get("max_chars")
            suffix = spec.get("suffix", "…[truncated]")
            if (
                isinstance(max_chars, bool)
                or not isinstance(max_chars, int)
                or max_chars <= 0
                or not isinstance(suffix, str)
                or len(suffix) >= max_chars
            ):
                raise WorkflowValidationError("Invalid $truncate limits.")
            resolved = resolve_references(spec.get("value"), workflow_inputs, task_results)
            if not isinstance(resolved, str):
                raise WorkflowValidationError("$truncate can operate on strings only.")
            if len(resolved) <= max_chars:
                return resolved
            return resolved[:max_chars - len(suffix)] + suffix

        return {
            key: resolve_references(
                child,
                workflow_inputs,
                task_results
            )
            for key, child in value.items()
        }

    if isinstance(value, list):
        return [
            resolve_references(
                child,
                workflow_inputs,
                task_results
            )
            for child in value
        ]

    return value
