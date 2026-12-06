"""Contract test of the caller-chain payload in OCTOMESH_CALLER_CHAIN_JSON."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

# The locked dev group ships jsonschema without its separate stub package.
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = json.loads((ROOT / "schemas/caller-chain.v1.schema.json").read_text(encoding="utf-8"))
EXAMPLES = ROOT / "schemas/examples/caller-chain/v1"
DECODE_VECTORS = json.loads(
    (Path(__file__).parent / "fixtures/caller-chain-decode.v1.json").read_text(encoding="utf-8")
)
VALIDATOR = Draft202012Validator(SCHEMA)


def _examples(kind: str) -> list[Path]:
    paths = sorted((EXAMPLES / kind).glob("*.json"))
    assert paths, f"no {kind} caller-chain examples"
    return paths


def _decode(raw_json: str | None, legacy: str | None) -> list[str]:
    """Reference decoder: the rule documented in docs/native-agents.md."""
    lossless: list[str] | None = None
    if raw_json is not None:
        try:
            payload: Any = json.loads(raw_json)
        except json.JSONDecodeError:
            payload = None
        if payload is not None and VALIDATOR.is_valid(payload):
            lossless = payload["chain"]
    if lossless is not None and (legacy is None or legacy == ",".join(lossless)):
        return lossless
    if legacy is None:
        return []
    return [name.strip() for name in legacy.split(",") if name.strip()]


@pytest.mark.contract
def test_schema_is_a_valid_draft_2020_12_schema() -> None:
    Draft202012Validator.check_schema(SCHEMA)
    assert SCHEMA["$id"] == "urn:octomesh:schema:caller-chain:1"


@pytest.mark.contract
@pytest.mark.parametrize("path", _examples("valid"), ids=lambda path: path.stem)
def test_valid_examples_match_the_schema(path: Path) -> None:
    VALIDATOR.validate(json.loads(path.read_text(encoding="utf-8")))


@pytest.mark.contract
@pytest.mark.parametrize("path", _examples("invalid"), ids=lambda path: path.stem)
def test_invalid_examples_are_rejected(path: Path) -> None:
    assert not VALIDATOR.is_valid(json.loads(path.read_text(encoding="utf-8")))


@pytest.mark.contract
@pytest.mark.parametrize("vector", DECODE_VECTORS, ids=lambda vector: vector["name"])
def test_decode_vectors_follow_the_documented_fallback(vector: dict[str, Any]) -> None:
    assert _decode(vector["json"], vector["legacy"]) == vector["chain"]
