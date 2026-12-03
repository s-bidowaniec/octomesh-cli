from __future__ import annotations

import os
import shutil
import subprocess

from .base import AdapterRequest, AdapterResponse, BaseAdapter, ErrorCode

RATE_LIMIT_MARKERS = (
    "rate limit",
    "rate_limit",
    "429",
    "overloaded",
    "quota exceeded",
    "quota",
    "too many requests",
    "weekly limit",
    "usage limit",
    "out of usage credits",
    "hit your limit",
    "credit balance",
)
AUTH_MARKERS = (
    "unauthorized",
    "authentication",
    "api key",
    "invalid_api_key",
    "not logged in",
    "401",
)


class ClaudeAdapter(BaseAdapter):
    """Headless subprocess wrapper for Claude Code CLI (`claude -p`)."""

    name = "claude"

    def execute(self, request: AdapterRequest) -> AdapterResponse:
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
            cmd.extend([
                "--permission-mode", "plan", "--tools", "Read,Grep,Glob",
                "--strict-mcp-config", "--mcp-config", '{"mcpServers":{}}',
            ])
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
            proc = subprocess.run(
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

        combined_lower = f"{proc.stdout}\n{proc.stderr}".lower()
        if proc.returncode != 0:
            err_text = proc.stderr.strip() or proc.stdout.strip()
            if any(m in combined_lower for m in RATE_LIMIT_MARKERS):
                return AdapterResponse(
                    status=ErrorCode.RATE_LIMITED,
                    error_message=err_text,
                    peer=request.peer,
                    adapter=self.name,
                )
            if any(m in combined_lower for m in AUTH_MARKERS):
                return AdapterResponse(
                    status=ErrorCode.AUTH_ERROR,
                    error_message=err_text,
                    peer=request.peer,
                    adapter=self.name,
                )
            return AdapterResponse(
                status=ErrorCode.EXEC_ERROR,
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
