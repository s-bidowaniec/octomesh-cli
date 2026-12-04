# Acceptance criteria

| ID | Criterion | Status |
| --- | --- | --- |
| A1 | Pin rc17, enable managed conformance, and run the existing suites plus the Stage A1 quality recipes. | This PR |
| A2a | Run the standard Python formatting, Ruff and mypy checks across adapters, tests and tooling. Preserve the existing tests. | In review |
| A2b | Resolve cargo-deny advisory database compatibility through an updated standard pin or a maintainer-approved scoped migration. Run the full advisory, license, ban and source checks. | Blocked on a compatible pin and audit findings |
| A2b | Enable the managed recipe graph and quality workflow, then remove the CI exception. | Pending the full audit |

The rc17 workflow pins cargo-deny 0.18.3, which aborts while reading the
CVSS 4.0 score in RUSTSEC-2026-0552. Cargo-deny 0.22.3 reads the current
database and reports advisory, ban and license failures against the locked
workspace. Resolve those findings before switching the required quality gate.
