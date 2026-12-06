# ADR 0002. Agent-mode self-delegation and lossless caller chains

- Status: Proposed
- Date: 2026-12-06
- Decision owner: OctoMesh maintainer (reviewer: mesh consumers that wrap `octo ask`)
- Evidence: PR #12; config key `allow_self_agent`; environment variable `OCTOMESH_CALLER_CHAIN_JSON`; schema `schemas/caller-chain.v1.schema.json`; error `MeshError::AncestorLoop`

## Context

`octo ask <own peer> --mode agent` from a session of that peer failed with "cannot invoke itself", so pipelines called vendor CLIs directly, outside the mesh's concurrency, cooldown and memory limits. An agent-mode job is a separate process; real recursion is bounded by the caller chain and `max_depth`. The comma-joined `OCTOMESH_CALLER_CHAIN` loses peer names that contain commas, surrounding spaces or are empty, which weakens that bound for such names.

Invariants: quick mode never runs a request in the caller's own session; a peer already in the caller chain is never invoked again; queued and in-flight jobs keep working across the upgrade; older binaries keep reading the legacy variable.

## Alternatives

1. Keep the strict refusal. No compatibility risk, but the reported workaround (bypassing the mesh) remains.
2. Allow self-calls in agent mode everywhere, including roles. Simplest rule, but upgrading could silently move role traffic onto the caller.
3. Allow direct agent-mode self-calls by default, keep roles away from the caller unless opted in, and check roles per member. Chosen: fixes the reported case with the smallest change to role routing.

## Decision

- New optional config key `allow_self_agent`: unset allows a direct agent-mode self-call and keeps roles skipping the caller; `true` also lets a role fall back to the caller last; `false` keeps the strict refusal.
- A role target is never compared by name with the caller or the chain. Each member is checked; the caller's own member (per policy) and ancestor members are skipped.
- A direct target in the caller chain fails with `AncestorLoop` ("already in the delegation chain") before the self-call policy is applied, so the error does not depend on mode or policy.
- An empty caller names `[peers.""]` when that peer exists.
- Child processes receive `OCTOMESH_CALLER_CHAIN_JSON` (`{"v":1,"chain":[...]}`, schema v1) next to the legacy variable. Readers prefer the JSON value unless the legacy value was overridden; a payload that does not validate against the schema falls back to the legacy value.

## Consequences

- No DB or schema migration. Existing configs load unchanged.
- Behaviour changes that wrappers may observe: a direct agent-mode self-call now creates a job; ancestor loops report a new error text (accept both texts during rollout); a role named like the caller or an ancestor is now served by an eligible member instead of being refused; with `[peers.""]`, `--caller ""` routes roles away from that peer and the selected peer can change.
- `allow_self_agent = false` restores the strict self-call refusal; it does not restore name-based refusal of roles.
- Follow-up: if the CLI exit-code mapping lands, `AncestorLoop` needs its own code.

## Verification

- `cargo test --workspace`: `router::tests` (`role_named_like_the_caller_is_not_a_direct_self_call`, `nested_named_role_uses_its_eligible_member`, `ancestor_loop_takes_priority_over_the_self_call_policy`, …), `caller_chain::tests`, and `antiloop_integration` (`nested_call_to_a_named_role_uses_its_eligible_peer`, `direct_call_to_the_calling_ancestor_reports_the_loop`, …).
- `just contract`: `tests/contract/test_caller_chain.py` validates the schema, the golden examples and the decode vectors shared with the Rust decoder.
