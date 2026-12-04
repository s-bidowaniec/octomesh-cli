# Security policy

## Reporting a vulnerability

Please **do not** open a public issue for security problems.

Report privately through GitHub: **Security → Report a vulnerability** on this repository (private vulnerability reporting), or contact the contact listed on the repository owner's GitHub profile.

Include:
- affected version or commit,
- a minimal reproduction (synthetic data only),
- impact as you understand it.

We aim to acknowledge reports within 5 working days and to agree on a disclosure timeline with you.

## Supported versions

| Version | Supported |
| --- | --- |
| latest release | yes |
| older | best effort |

## Scope notes for agent tooling

Reports about the following are especially welcome: paths escaping a configured root, secrets reaching logs or envelopes, commands that act without the documented confirmation, and MCP tools that accept input outside their schema.
