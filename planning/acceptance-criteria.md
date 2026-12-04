# Acceptance criteria

| ID | Criterion | Status |
| --- | --- | --- |
| A1 | Pin rc17, enable managed conformance, and run the existing suites plus the Stage A1 quality recipes. | This PR |
| A2a | Run the standard Python formatting, Ruff and mypy checks across adapters, tests and tooling. Preserve the existing tests. | In review |
| A2b | Resolve cargo-deny advisory database compatibility through an updated standard pin or a maintainer-approved scoped migration. Run the full advisory, license, ban and source checks. | rc18 supplies cargo-deny 0.20.2. The audit runs and reports remaining findings. |
| A2b | Enable the managed recipe graph and quality workflow, then remove the CI exception. | Pending resolution of the remaining audit findings |

The rc18 pin reads the CVSS 4.0 score in RUSTSEC-2026-0552. Updating bundled
SQLite and `pin-project-lite` clears the SQLite security advisory and the
yanked dependency. The internal `octo-core` dependency declares its version.
The managed audit still rejects the chrono maintenance advisory
(RUSTSEC-2026-0543), the first-party GPL licenses, and the Windows dependency
`winx` under the exact-managed license policy. Keep the existing quality gate
while those findings are resolved.
