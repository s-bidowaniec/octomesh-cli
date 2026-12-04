"""Subprocess adapter for Codex."""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from .base import AdapterRequest, AdapterResponse, BaseAdapter, ErrorCode
from .errors import classify_cli_error


class CodexAdapter(BaseAdapter):
    """Headless subprocess wrapper for OpenAI Codex CLI (`codex exec`)."""

    name = "codex"

    def execute(self, request: AdapterRequest) -> AdapterResponse:  # noqa: C901
        """Run Codex and collect its final message."""
        binary = request.command or "codex"
        if shutil.which(binary) is None:
            return AdapterResponse(
                status=ErrorCode.CLI_NOT_FOUND,
                error_message=f"CLI binary '{binary}' not found on PATH",
                peer=request.peer,
                adapter=self.name,
            )

        with tempfile.NamedTemporaryFile(prefix="octo_codex_", suffix=".txt", delete=False) as tmp:
            out_path = Path(tmp.name)

        cmd = [binary]
        if request.is_agent:
            cmd.extend(["-a", "never"])
        cmd.extend(["exec", "--skip-git-repo-check", "-o", str(out_path)])
        if not request.is_agent:
            cmd.append("--ephemeral")
        if request.working_dir:
            cmd.extend(["-C", request.working_dir])

        args = request.native_args
        if request.is_agent:
            cmd.extend(["-s", "danger-full-access", "-m", request.model or "gpt-6.2-sol"])
        else:
            if not any(a in ("-s", "--sandbox") or a.startswith("--sandbox=") for a in args):
                cmd.extend(["-s", "read-only" if request.readonly else "workspace-write"])
            if request.model:
                cmd.extend(["-m", request.model])
        cmd.extend(args)
        cmd.extend(["--", request.augmented_prompt()])

        env = {**os.environ, **request.env}
        try:
            # The command is configured by the caller and executed as an argument list.
            proc = subprocess.run(  # noqa: S603
                cmd,
                cwd=request.working_dir or None,
                env=env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=request.timeout_secs,
                check=False,
            )
            last_msg = out_path.read_text(encoding="utf-8").strip() if out_path.exists() else ""
        except subprocess.TimeoutExpired:
            return AdapterResponse(
                status=ErrorCode.TIMEOUT,
                error_message=f"Codex CLI timed out after {request.timeout_secs}s",
                peer=request.peer,
                adapter=self.name,
            )
        except OSError as exc:
            return AdapterResponse(
                status=ErrorCode.EXEC_ERROR,
                error_message=str(exc),
                peer=request.peer,
                adapter=self.name,
            )
        finally:
            out_path.unlink(missing_ok=True)

        if proc.returncode != 0:
            err = proc.stderr.strip() or proc.stdout.strip() or last_msg
            return AdapterResponse(
                status=classify_cli_error(proc.stderr, proc.stdout, last_msg),
                error_message=err or f"Exited with code {proc.returncode}",
                peer=request.peer,
                adapter=self.name,
            )

        return AdapterResponse(
            status=ErrorCode.OK,
            output=last_msg or proc.stdout.strip(),
            peer=request.peer,
            adapter=self.name,
        )
