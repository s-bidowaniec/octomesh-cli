"""Subprocess adapter for the Vibe CLI."""

from __future__ import annotations

import os
import shutil
import subprocess

from .base import AdapterRequest, AdapterResponse, BaseAdapter, ErrorCode
from .errors import classify_cli_error


class VibeAdapter(BaseAdapter):
    """Headless subprocess wrapper for Mistral Vibe CLI (`vibe`)."""

    name = "vibe"

    def execute(self, request: AdapterRequest) -> AdapterResponse:
        """Run Vibe and translate the result into an adapter response."""
        binary = request.command or "vibe"
        if shutil.which(binary) is None:
            return AdapterResponse(
                status=ErrorCode.CLI_NOT_FOUND,
                error_message=f"CLI binary '{binary}' not found on PATH",
                peer=request.peer,
                adapter=self.name,
            )

        args = request.native_args
        cmd = [binary, "--prompt", request.augmented_prompt(), "--output", "text"]
        if request.working_dir and "--workdir" not in args:
            cmd.extend(["--workdir", request.working_dir])
        if request.is_agent:
            cmd.extend(["--trust", "--agent", "auto-approve", "--auto-approve"])
        elif request.readonly:
            cmd.extend(
                [
                    "--agent",
                    "ask",
                    "--enabled-tools",
                    "read_file",
                    "--enabled-tools",
                    "grep",
                ]
            )
        elif "--agent" not in args:
            cmd.extend(["--agent", "accept-edits"])
        if request.model:
            cmd.extend(["--model", request.model])
        cmd.extend(args)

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
        except subprocess.TimeoutExpired:
            return AdapterResponse(
                status=ErrorCode.TIMEOUT,
                error_message=f"Mistral Vibe CLI timed out after {request.timeout_secs}s",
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

        if proc.returncode != 0:
            err_text = proc.stderr.strip() or proc.stdout.strip()
            return AdapterResponse(
                status=classify_cli_error(proc.stderr, proc.stdout),
                error_message=err_text or f"Exited with code {proc.returncode}",
                peer=request.peer,
                adapter=self.name,
            )

        return AdapterResponse(
            status=ErrorCode.OK,
            output=proc.stdout.strip(),
            peer=request.peer,
            adapter=self.name,
        )
