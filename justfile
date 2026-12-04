set shell := ["bash", "-euo", "pipefail", "-c"]
set dotenv-load := false

standard_python := "scripts tests/contract tools/check_docs.py tools/check_no_data.py adapters/run_adapter.py"

default:
    @just --list

setup:
    uv sync --locked
    uv sync --project adapters --locked
    uv run --locked repo-standard task versions

hooks:
    uv run --locked pre-commit install

# Stage A1 quality gate. Stage A2 tracks the switch to the managed recipe graph.
check: conformance fmt-check lint typecheck test contract doctest docs data secrets build smoke

python-check: python-fmt-check python-lint typecheck python-test

fmt:
    uv run --locked ruff format {{standard_python}}
    cargo fmt --all

fmt-check: python-fmt-check
    cargo fmt --all -- --check

python-fmt-check:
    uv run --locked ruff format --check {{standard_python}}

lint: python-lint
    cargo clippy --workspace --all-targets --locked -- -D warnings

python-lint:
    uv --directory adapters run --locked ruff check .
    uv run --locked ruff check {{standard_python}}

typecheck:
    uv run --locked mypy {{standard_python}}

test: python-test
    cargo test --workspace --locked

python-test:
    uv --directory adapters run --locked pytest -v

contract:
    uv run --locked pytest tests/contract -m "not live and not real"
    uv run --locked repo-standard task test-tiers

doctest:
    cargo test --workspace --doc --locked

docs:
    uv run --locked repo-standard docs --root .

data:
    uv run --locked repo-standard data --root .

secrets:
    gitleaks git . --redact --no-banner
    gitleaks git --staged . --redact --no-banner

build:
    uv run --locked repo-standard task build

smoke:
    uv run --locked repo-standard task smoke

conformance:
    uv run --locked repo-standard check --root . --format json --baseline .standard/baseline.json

[positional-arguments]
standard-update VERSION *answers:
    uvx --no-config --from "git+https://github.com/s-bidowaniec/agent-repo-template.git@v$1" repo-standard task standard-update -- "$@"
