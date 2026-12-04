"""Create or update GitHub labels from .github/labels.yml using the gh CLI.

Dry run by default; pass ``--apply`` to change the repository. Existing labels
not in the catalog are left untouched (use ``--prune`` to delete them).

    python scripts/setup_labels.py              # show plan
    python scripts/setup_labels.py --apply      # apply to the current gh repo
    python scripts/setup_labels.py --apply --repo OWNER/REPO
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import TypedDict

import yaml

CATALOG = Path(__file__).resolve().parents[1] / ".github" / "labels.yml"


class Label(TypedDict):
    """One catalog entry."""

    name: str
    color: str
    description: str


def load_catalog(path: Path = CATALOG) -> list[Label]:
    """Load and validate the label catalog."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    labels: list[Label] = []
    for item in raw:
        if set(item) != {"name", "color", "description"}:
            raise ValueError(f"bad label entry: {item!r}")
        labels.append(
            Label(name=item["name"], color=item["color"], description=item["description"])
        )
    return labels


def existing_labels(repo: list[str]) -> set[str]:
    """Return names of labels already present in the repository."""
    out = subprocess.run(  # noqa: S603
        ["gh", "label", "list", *repo, "--limit", "500", "--json", "name"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return {entry["name"] for entry in json.loads(out)}


def main(argv: Sequence[str] | None = None) -> int:
    """Plan or apply label changes."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--prune", action="store_true")
    parser.add_argument("--repo", default=None)
    args = parser.parse_args(argv)
    repo = ["--repo", args.repo] if args.repo else []
    catalog = load_catalog()
    present = existing_labels(repo)
    commands = [
        ["gh", "label", "create", lb["name"], "--color", lb["color"],
         "--description", lb["description"], "--force", *repo]
        for lb in catalog
    ]  # fmt: skip
    if args.prune:
        wanted = {lb["name"] for lb in catalog}
        commands += [["gh", "label", "delete", n, "--yes", *repo] for n in sorted(present - wanted)]
    for cmd in commands:
        sys.stderr.write(("run: " if args.apply else "plan: ") + " ".join(cmd) + "\n")
        if args.apply:
            subprocess.run(cmd, check=True)  # noqa: S603
    return 0


if __name__ == "__main__":
    sys.exit(main())
