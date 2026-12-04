from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from octomesh_adapters.base import ErrorCode
from octomesh_adapters.runner import dispatch


@pytest.fixture
def fake_cli(tmp_path: Path) -> Path:
    executable = tmp_path / "fake_cli"
    executable.write_text(
        f"#!{sys.executable}\n"
        "import json, os, pathlib, sys\n"
        "args = sys.argv[1:]\n"
        "result = json.dumps({'args': args, 'cwd': os.getcwd(), "
        "'depth': os.environ['OCTOMESH_DEPTH']})\n"
        "if '-o' in args:\n"
        "    pathlib.Path(args[args.index('-o') + 1]).write_text(result)\n"
        "else:\n"
        "    print(result)\n",
        encoding="utf-8",
    )
    executable.chmod(0o700)
    return executable


@pytest.mark.parametrize(
    ("adapter", "agent_flags", "safe_flags"),
    [
        ("codex", ["-a", "never", "-s", "danger-full-access"], ["-s", "read-only"]),
        ("claude", ["--permission-mode", "bypassPermissions"], ["--permission-mode", "plan"]),
        ("vibe", ["--trust", "--auto-approve"], ["--agent", "ask", "--enabled-tools"]),
        ("agy", ["--mode", "auto", "--dangerously-skip-permissions"], ["--sandbox", "plan"]),
    ],
)
def test_native_agent_and_readonly_override(
    tmp_path: Path,
    fake_cli: Path,
    adapter: str,
    agent_flags: list[str],
    safe_flags: list[str],
) -> None:
    req: dict[str, object] = {
        "peer": adapter,
        "adapter": adapter,
        "command": str(fake_cli),
        "prompt": "Run the native job",
        "caller": "reviewer",
        "depth": 2,
        "env": {"OCTOMESH_DEPTH": "2"},
        "mode": "agent",
        "model": "configured-model",
        "working_dir": str(tmp_path),
        "deny_paths": ["/private/protected"],
        "args": ["--custom-native-argument"],
    }

    resp = dispatch(json.dumps(req))
    assert resp.status == ErrorCode.OK
    executed = json.loads(resp.output)
    assert executed["cwd"] == str(tmp_path)
    assert executed["depth"] == "2"
    argv = executed["args"]
    assert all(flag in argv for flag in agent_flags)
    assert "--custom-native-argument" in argv
    assert "configured-model" in argv
    prompt = next(arg for arg in argv if "Run the native job" in arg)
    assert "caller=reviewer" in prompt
    assert "depth=2" in prompt
    assert "HARD RULE" in prompt
    assert "/private/protected" in prompt

    req["readonly"] = True
    resp = dispatch(json.dumps(req))
    assert resp.status == ErrorCode.OK
    argv = json.loads(resp.output)["args"]
    assert all(flag in argv for flag in safe_flags)
    assert agent_flags[-1] not in argv
    assert "--custom-native-argument" not in argv
    assert any("STRICT READ-ONLY" in arg for arg in argv)

    if adapter == "codex":
        del req["model"]
        req["readonly"] = False
        resp = dispatch(json.dumps(req))
        assert "gpt-6.2-sol" in json.loads(resp.output)["args"]
