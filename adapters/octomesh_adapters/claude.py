"""Subprocess adapter for Claude Code."""

from __future__ import annotations

import os
import shutil
import subprocess

from .base import AdapterRequest, AdapterResponse, BaseAdapter, ErrorCode
from .errors import classify_cli_error


class ClaudeAdapter(BaseAdapter):
    """Headless subprocess wrapper for Claude Code CLI (`claude -p`)."""

    name = "claude"

    def execute(self, request: AdapterRequest) -> AdapterResponse:
        """Run Claude Code and translate the result into an adapter response."""
        binary = request.command or "claude"
        if shutil.which(binary) is None:
            return AdapterResponse(
                status=ErrorCode.CLI_NOT_FOUND,
                error_message=f"CLI binary '{binary}' not found on PATH",
                peer=request.peer,
                adapter=self.name,
            )

        cmd = [binary, "-p", request.augmented_prompt()]
        if request.is_agent:
            cmd.extend(["--permission-mode", "bypassPermissions"])
        elif request.readonly:
            cmd.extend(
                [
                    "--permission-mode",
                    "plan",
                    "--tools",
                    "Read,Grep,Glob",
                    "--strict-mcp-config",
                    "--mcp-config",
                    '{"mcpServers":{}}',
                ]
            )
        elif not any(
            arg == "--permission-mode" or arg.startswith("--permission-mode=")
            for arg in request.native_args
        ):
            cmd.extend(["--permission-mode", "dontAsk"])
        if request.model:
            cmd.extend(["--model", request.model])
        cmd.extend(request.native_args)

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
                error_message=f"Claude CLI timed out after {request.timeout_secs}s",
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
