# Test-driven changes

## Loop

1. **Pick the expectation** from the issue's acceptance criteria, for example "missing input → `E_NO_DATA`, exit 3".
2. **RED.** Write one test on the public interface (CLI `run(...)`, MCP handler or public function) with an expected value derived independently of the implementation: from the spec, by hand, or analytically. Run only that test. It must fail on the assertion, not on an import error.
3. **GREEN.** Make the smallest change that passes. Run the whole suite (`just test`).
4. **Refactor** while green. Keep functions and files within the [style limits](coding-style.md#size-and-shape).
5. **Record** the RED and GREEN results in the PR (test id, the failing assertion, the passing run).

## Fixtures

- Build inputs in `tmp_path` (Python) or `tempfile` (Rust) from small literals in the test or in a shared synthetic corpus module.
- For external formats, write the bytes explicitly with the required encoding (see the cp1252 case in `python/tests/test_cli.py`).
- Golden outputs are canonical JSON ([contract §2.2](PLATFORM_CONTRACT.md#22-shape)) committed under `tests/golden/`, regenerated only by an explicit command and reviewed as data.
- A bug found on real data is reduced to a synthetic case that keeps the same failure mode. The real data stays outside git.

## What to test

- Success shape and values.
- Every documented refusal: error code, exit code, `retryable`, `context` keys.
- Boundaries: empty input, the limit and one past it, Unicode, legacy encodings, a path that is a directory.
- Idempotency: running twice gives the same result, and repeating an operation id is safe.
- External failures through fake executables: each exit code, a timeout, partial failure.
