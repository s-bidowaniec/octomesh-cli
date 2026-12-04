# Onboarding

## Set up

```bash
just setup      # locked environment sync and tool version check
just hooks      # pre-commit hooks for this checkout
just check      # the baseline gate; must pass on a clean checkout
```

No `just`? Use `uvx --from rust-just just check`.

## Understand the shape

1. Read [../AGENTS.md](../AGENTS.md) and [PLATFORM_CONTRACT.md](PLATFORM_CONTRACT.md) sections 2 and 5.
2. Read [NAMESPACES.md](NAMESPACES.md) before adding an MCP tool or an environment variable.
3. Run `just conformance` to see which standard rules apply to this repository.

The root environment builds and checks the existing adapter package. The standalone
adapter project still lives in [adapters/](../adapters/README.md) and can be run with
`uv run --project adapters`.

## Make your first change

Follow [tdd.md](tdd.md) on an issue labeled `agent:claimable`, then open a PR as described in [../CONTRIBUTING.md](../CONTRIBUTING.md).
