# Issues, labels and pull requests

Labels are defined in [../.github/labels.yml](../.github/labels.yml) and applied with `python scripts/setup_labels.py --apply`.

| Group | Labels | Rule |
| --- | --- | --- |
| Type | `type:feature`, `type:bug`, `type:research`, `type:architecture`, `type:chore`, `type:docs` | Exactly one. |
| Priority | `priority:p0`, `priority:p1`, `priority:p2` | Exactly one. p0 = foundation, high risk or release gate. |
| Status | `status:needs-work`, `status:ready`, `status:in-progress`, `status:blocked`, `status:review` | Exactly one on an open item; changing status replaces the previous label. |
| Area | `area:*` | One or more. |
| Flags | `agent:claimable`, `breaking` | Optional. `breaking` requires an ADR and a major version. |

## Triage

New issues get type, priority and area. `status:ready` is set only after the [Definition of Ready](definition-of-ready.md) holds.

## Merging

- With the default `review_policy = "model-record"`, agents may squash-merge their own PRs
  on GitHub and Forgejo after an independent review by a different model and green required
  checks. Fill in `Implementing model:`, `Reviewing model:` and `Reviewed head SHA:` under
  `## Review record` in the description. Replace `pending` with the reviewing model once
  the review is complete. After a push, review the new head and update the record.
  Editing the description queues a fresh evaluation under the same review check and lets
  the active run for the PR finish.
- With `review_policy = "owner-approval"`, get a maintainer's approval on the current head
  or a maintainer PR comment `review-attested: <head SHA>`. On GitHub an approval starts a
  new run. On Forgejo, or after an attestation comment, rerun `review / gate`.
- Shared contract changes also need the contract owner's approval.
- Squash-merge; the PR title becomes the commit subject.
- On close, remove the active status label and link the evidence (PR, report or ADR).

## Branch protection (recommended settings)

Require PRs for `main`, linear history, and the `standard / conformance`, `quality / gate`
and `review / gate` checks. Disallow force pushes. Use zero required platform approvals for
`model-record` so eligible agents can merge once the checks pass.
