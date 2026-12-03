# octomesh-adapters

Python adapter layer for `octomesh-cli` (`octo`). Each adapter wraps one terminal
AI CLI (Claude, Codex, Mistral Vibe, Antigravity, or the offline `mock`) as a
headless subprocess or delivers a prompt to an existing session over D-Bus
using `gdbus` or `busctl`. Konsole stages the prompt for manual submission.

Protocol: the runner reads one JSON `AdapterPayload` from stdin and writes one
JSON `AdapterResponse` to stdout (newline-delimited, no other stdout output).
The request carries the effective mode, native CLI arguments, model, working
directory, and timeout. Agent jobs and process cleanup are managed by the
Rust worker. See the [native agent job guide](../docs/native-agents.md).

```bash
uv sync --dev        # install dev deps (pytest, ruff)
uv run pytest -v     # tests
uv run ruff check .  # lint
```

Register a new adapter in `octomesh_adapters/runner.py` (`ADAPTER_REGISTRY`).
See `../README.md` for the mesh architecture and `octomesh.toml` peer config.
