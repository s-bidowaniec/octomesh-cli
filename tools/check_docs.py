"""Thin entry point: delegates to the pinned standard checker."""

import sys

from repo_standard.cli import main

if __name__ == "__main__":
    sys.exit(main(["docs", "--root", "."]))
