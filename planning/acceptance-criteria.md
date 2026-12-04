# Acceptance criteria

| ID | Criterion | Status |
| --- | --- | --- |
| A1 | Pin rc17, enable managed conformance, and run the existing suites plus the Stage A1 quality recipes. | This PR |
| A2 | Prepare the existing Python code for managed formatting, Ruff and mypy. Preserve all existing tests. | Planned |
| A2 | Resolve cargo-deny advisory database compatibility through an updated standard pin or a maintainer-approved scoped migration. Run the full advisory, license, ban and source checks. | Planned |
| A2 | Enable the managed recipe graph and quality workflow, then remove the CI exception. If Python debt remains, initialize the fingerprint ratchet against the prepared protected base following the standard's A3 procedure. | Planned |
