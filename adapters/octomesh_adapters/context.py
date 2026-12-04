"""Build delegation prompts with optional Git context."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

MAX_DIFF_CHARS = 12_000


def capture_git_context(working_dir: str, max_chars: int = MAX_DIFF_CHARS) -> str:
    """Safely capture `git status --short` and a truncated `git diff` if inside a git repo."""
    cwd = Path(working_dir) if working_dir else Path.cwd()
    if not cwd.exists():
        return ""

    try:
        status_proc = subprocess.run(
            ["git", "status", "--short"],  # noqa: S607
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if status_proc.returncode != 0:
            return ""

        diff_proc = subprocess.run(
            ["git", "diff", "HEAD"],  # noqa: S607
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""

    status_out = status_proc.stdout.strip()
    diff_out = diff_proc.stdout.strip()

    if not status_out and not diff_out:
        return ""

    if len(diff_out) > max_chars:
        diff_out = diff_out[:max_chars] + "\n... [diff truncated by octomesh] ..."

    sections = ["--- GIT CONTEXT ---"]
    if status_out:
        sections.append(f"Status:\n{status_out}")
    if diff_out:
        sections.append(f"Diff:\n{diff_out}")
    sections.append("--- END GIT CONTEXT ---")
    return "\n".join(sections)


def build_augmented_prompt(  # noqa: PLR0913
    prompt: str,
    *,
    caller: str,
    depth: int,
    readonly: bool,
    include_diff: bool,
    working_dir: str,
    agent_peer: str | None = None,
    deny_paths: list[str] | None = None,
) -> str:
    """Render the caller, permission, and workspace context for a delegation."""
    parts = [
        f"[Octomesh Delegation | caller={caller} | depth={depth} | readonly={readonly}]",
    ]
    if readonly:
        parts.append(
            "CONSTRAINT: Operate in STRICT READ-ONLY mode. "
            "Do NOT modify, create, or delete any files."
        )
    if agent_peer:
        parts.append(
            f"You are Octomesh peer {agent_peer}. Work in {json.dumps(working_dir)}. "
            'For delegation use mesh_ask if configured, or run "$OCTOMESH_BIN" ask. '
            "Use your own peer identity and increment the depth when forwarding. "
            'Use mesh_job_result or "$OCTOMESH_BIN" job result to collect an agent job.'
        )
    if deny_paths:
        parts.append(
            "HARD RULE: Never read, write, execute from, or delegate work in these paths "
            f"or their descendants, including through symlinks: {json.dumps(deny_paths)}"
        )
    parts.append(prompt)

    if include_diff:
        git_ctx = capture_git_context(working_dir)
        if git_ctx:
            parts.append(git_ctx)

    return "\n\n".join(parts)
