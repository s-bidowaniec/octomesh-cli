"""Contract test of the repository configuration that the standard checker relies on."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.contract
def test_repo_standard_config_declares_the_rendered_profile() -> None:
    config = tomllib.loads((ROOT / ".repo-standard.toml").read_text(encoding="utf-8"))
    assert config["schema_version"] == "repo-standard-config/1"
    assert config["profile"] == "mixed"
    assert config["env_prefix"] == "OCTOMESH"


@pytest.mark.contract
def test_copier_answers_are_recorded() -> None:
    assert (ROOT / ".copier-answers.yml").is_file()
