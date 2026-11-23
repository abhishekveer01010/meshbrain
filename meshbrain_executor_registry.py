"""Explicit, dependency-free executor registry for MeshBrain workers."""

from __future__ import annotations

import copy
import re
from dataclasses import dataclass, field
from typing import Any, Callable

from meshbrain_capabilities import (
    CAPABILITY_MANIFEST_SCHEMA_VERSION,
    EXECUTOR_TRANSPORTS,
)


_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_.-]*$")


class ExecutorRegistryError(ValueError):
    """Base exception for executor registry failures."""


class DuplicateExecutorError(ExecutorRegistryError):
    """Raised when a task type is registered more than once."""


class UnknownExecutorError(ExecutorRegistryError):
    """Raised when a task type is not registered."""


@dataclass(frozen=True)
class ExecutorSpec:
    task_type: str
    executor_id: str
    version: str
    transport: str
    input_contract: dict[str, Any]
    output_contract: dict[str, Any]
    runtime: dict[str, Any]
    handler: Callable[[Any], Any] = field(repr=False, compare=False)
    resource_requirements: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.task_type, str) or not _IDENTIFIER.fullmatch(self.task_type):
            raise ExecutorRegistryError("task_type must be a lowercase identifier")
        if not isinstance(self.executor_id, str) or not _IDENTIFIER.fullmatch(self.executor_id):
            raise ExecutorRegistryError("executor_id must be a lowercase identifier")
        if not isinstance(self.version, str) or not self.version.strip():
            raise ExecutorRegistryError("version must be a non-empty string")
        if self.transport not in EXECUTOR_TRANSPORTS:
            raise ExecutorRegistryError(
                f"transport must be one of {sorted(EXECUTOR_TRANSPORTS)}"
            )
        if not callable(self.handler):
            raise ExecutorRegistryError("handler must be callable")
        for field_name, value in (
            ("input_contract", self.input_contract),
            ("output_contract", self.output_contract),
            ("runtime", self.runtime),
            ("resource_requirements", self.resource_requirements),
        ):
            if not isinstance(value, dict):
                raise ExecutorRegistryError(f"{field_name} must be a dictionary")
            object.__setattr__(self, field_name, copy.deepcopy(value))
        if not isinstance(self.input_contract.get("type"), str) or not self.input_contract["type"].strip():
            raise ExecutorRegistryError("input_contract.type must be a non-empty string")
        if not isinstance(self.output_contract.get("type"), str) or not self.output_contract["type"].strip():
            raise ExecutorRegistryError("output_contract.type must be a non-empty string")
        if not isinstance(self.runtime.get("name"), str) or not self.runtime["name"].strip():
            raise ExecutorRegistryError("runtime.name must be a non-empty string")

    def to_manifest_entry(self) -> dict[str, Any]:
        """Return JSON-compatible metadata; never serialize the handler."""
        return {
            "executor_id": self.executor_id,
            "version": self.version,
            "transport": self.transport,
            "input": copy.deepcopy(self.input_contract),
            "output": copy.deepcopy(self.output_contract),
            "runtime": copy.deepcopy(self.runtime),
            "resource_requirements": copy.deepcopy(self.resource_requirements),
        }


class ExecutorRegistry:
    """Maps one task type to one explicit executor specification."""

    def __init__(self) -> None:
        self._executors: dict[str, ExecutorSpec] = {}

    def register(self, spec: ExecutorSpec) -> None:
        if not isinstance(spec, ExecutorSpec):
            raise ExecutorRegistryError("register() requires an ExecutorSpec")
        if spec.task_type in self._executors:
            raise DuplicateExecutorError(
                f"An executor is already registered for task type '{spec.task_type}'"
            )
        self._executors[spec.task_type] = spec

    def get(self, task_type: str) -> ExecutorSpec:
        try:
            return self._executors[task_type]
        except KeyError as error:
            raise UnknownExecutorError(
                f"No executor is registered for task type '{task_type}'"
            ) from error

    def supports(self, task_type: str) -> bool:
        return task_type in self._executors

    def task_types(self) -> list[str]:
        return list(self._executors)

    def dispatch(self, task_type: str, task: Any) -> Any:
        """Invoke the registered handler; handler exceptions propagate unchanged."""
        return self.get(task_type).handler(task)

    def manifest_executors(self) -> dict[str, dict[str, Any]]:
        return {
            task_type: spec.to_manifest_entry()
            for task_type, spec in self._executors.items()
        }

    def build_manifest(
        self,
        models: dict[str, dict[str, Any]] | None = None,
        hardware: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return {
            "schema_version": CAPABILITY_MANIFEST_SCHEMA_VERSION,
            "executors": self.manifest_executors(),
            "models": copy.deepcopy(models or {}),
            "hardware": copy.deepcopy(hardware or {}),
        }
