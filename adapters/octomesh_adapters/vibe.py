from __future__ import annotations

import os
import shutil
import subprocess

from .base import AdapterRequest, AdapterResponse, BaseAdapter, ErrorCode

RATE_LIMIT_MARKERS = (
    "rate limit",
    "rate_limit",
    "429",
    "too many requests",
    "quota",
    "usage limit",
    "overloaded",
)
AUTH_MARKERS = (
    "unauthorized",
    "authentication",
    "api key",
    "invalid_api_key",
    "401",
)


class VibeAdapter(BaseAdapter):
    """Headless subprocess wrapper for Mistral Vibe CLI (`vibe`)."""

    name = "vibe"

    def execute(self, request: AdapterRequest) -> AdapterResponse:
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
            cmd.extend([
                "--agent", "ask", "--enabled-tools", "read_file", "--enabled-tools", "grep",
            ])
        elif "--agent" not in args:
            cmd.extend(["--agent", "accept-edits"])
        if request.model:
            cmd.extend(["--model", request.model])
        cmd.extend(args)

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

        combined_lower = f"{proc.stdout}\n{proc.stderr}".lower()
        if proc.returncode != 0:
            err_text = (proc.stderr or proc.stdout).strip()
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
