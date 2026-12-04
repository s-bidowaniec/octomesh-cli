# Contributing

Humans and coding agents follow the same process. Agents should also read [AGENTS.md](AGENTS.md).

## Flow

1. **Pick or open an issue.** Use the [issue forms](.github/ISSUE_TEMPLATE/). Triage adds one `type:`, one `priority:` and at least one `area:` label ([docs/github-governance.md](docs/github-governance.md)).
2. **Ready check.** Start implementing only when the issue meets the [Definition of Ready](docs/definition-of-ready.md) and has `status:ready`.
3. **Claim.** Assign yourself or record the agent session in [docs/claims.md](docs/claims.md). Set `status:in-progress`.
4. **Branch.** Create `<type>/<issue>-<short-slug>` from an up-to-date `main`, for example `feat/42-read-text-command`. Use a separate git worktree per parallel task.
5. **Test first, then code** ([docs/tdd.md](docs/tdd.md)). Follow the [coding style](docs/coding-style.md).
6. **Verify.** `just check` must pass. CI runs the same recipes on Linux and Windows.
7. **Open a PR** using the template. Link the issue (`Closes #N`), state the contract impact, and paste the verification commands and results. Set `status:review`.
8. **Review and merge.** Get an independent review by a different model and record the reviewed head SHA in the PR. Follow the repository's [review policy](docs/github-governance.md#merging) and squash-merge after the required checks pass.
9. **Release the claim** and close the issue with a link to the evidence.

## Decisions

Interface or architecture choices that others depend on are recorded as ADRs: copy [docs/adr/0000-template.md](docs/adr/0000-template.md) and open a PR with status `Proposed`.

## Never commit

Real or client data, credentials or tokens, personal paths, or generated build outputs. CI checks for data files and secrets, but the responsibility stays with you.

## Licensing

Contributions are licensed under the repository's declared license (see `license_profile` in `.repo-standard.toml`) without additional terms.
