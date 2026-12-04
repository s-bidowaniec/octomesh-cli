"""Request, response, and adapter types for the runner."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from .context import build_augmented_prompt


class ErrorCode(StrEnum):
    """Status codes returned to the Rust CLI."""

    OK = "OK"
    RATE_LIMITED = "RATE_LIMITED"
    TIMEOUT = "TIMEOUT"
    TRANSIENT = "TRANSIENT"
    AUTH_ERROR = "AUTH_ERROR"
    CLI_NOT_FOUND = "CLI_NOT_FOUND"
    EXEC_ERROR = "EXEC_ERROR"


@dataclass
class AdapterRequest:
    """Input and execution settings for a delegation."""

    peer: str
    adapter: str
    prompt: str
    caller: str = "unknown"
    depth: int = 0
    include_diff: bool = False
    readonly: bool = False
    timeout_secs: int = 120
    command: str | None = None
    args: list[str] = field(default_factory=list)
    env: dict[str, str] = field(default_factory=dict)
    working_dir: str = "."
    mode: str = "quick"
    model: str | None = None
    deny_paths: list[str] = field(default_factory=list)

    @property
    def is_agent(self) -> bool:
        """Return whether native agent mode is allowed for this request."""
        return self.mode == "agent" and not self.readonly

    @property
    def native_args(self) -> list[str]:
        """Return vendor arguments allowed by the request's permission mode."""
        # Vendor arguments can override the native permission controls.
        return [] if self.readonly else self.args

    def augmented_prompt(self) -> str:
        """Add delegation context to the requested prompt."""
        return build_augmented_prompt(
            self.prompt,
            caller=self.caller,
            depth=self.depth,
            readonly=self.readonly,
            include_diff=self.include_diff,
            working_dir=self.working_dir,
            agent_peer=self.peer if self.is_agent else None,
            deny_paths=self.deny_paths,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AdapterRequest:
        """Decode a request from the wire payload."""
        return cls(
            peer=str(data.get("peer", "unknown")),
            adapter=str(data.get("adapter", "mock")),
            prompt=str(data.get("prompt", "")),
            caller=str(data.get("caller", "unknown")),
            depth=int(data.get("depth", 0)),
            include_diff=bool(data.get("include_diff", False)),
            readonly=bool(data.get("readonly", False)),
            timeout_secs=int(data.get("timeout_secs", 120)),
            command=data.get("command"),
            args=list(data.get("args") or []),
            env=dict(data.get("env") or {}),
            working_dir=str(data.get("working_dir", ".")),
            mode=str(data.get("mode", "quick")),
            model=data.get("model"),
            deny_paths=list(data.get("deny_paths") or []),
        )


@dataclass
class AdapterResponse:
    """Result of running an adapter."""

    status: ErrorCode
    output: str = ""
    error_message: str | None = None
    peer: str = ""
    adapter: str = ""
    duration_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Encode the response for the caller."""
        return {
            "status": self.status.value,
            "output": self.output,
            "error_message": self.error_message,
            "peer": self.peer,
            "adapter": self.adapter,
            "duration_ms": self.duration_ms,
        }


class BaseAdapter(ABC):
    """Interface implemented by each adapter."""

    name: str = "base"

    @abstractmethod
    def execute(self, request: AdapterRequest) -> AdapterResponse:
        """Execute a prompt against the underlying terminal AI CLI."""
