"""Reject ambiguous JSON before the monthly descriptor reaches custody checks."""

import json

import pytest

from ficha_etl import monthly_sharded

MONTH = "2026-08"


def _descriptor():
    identity = {"size": 1, "sha1": "a" * 40, "sha256": "b" * 64}
    return {
        "date": MONTH,
        "files": {name: identity for name in monthly_sharded._STANDARD_FILE_NAMES},
        "lookups": {
            name: identity
            for name in ("cnaes", "motivos", "municipios", "naturezas", "paises", "qualificacoes")
        },
    }


@pytest.mark.parametrize(
    "extra",
    [
        '"date": "2026-08"',
        '"raw_custody": {"run_id": "old", "run_id": "new"}',
        '"extra": NaN',
        '"extra": Infinity',
        '"extra": -Infinity',
        '"extra": 1e999',
    ],
)
def test_load_descriptor_rejects_ambiguous_json(tmp_path, extra):
    path = tmp_path / "descriptor.json"
    raw = json.dumps(_descriptor())[:-1] + ", " + extra + "}"
    path.write_text(raw, encoding="utf-8")
    with pytest.raises(ValueError):
        monthly_sharded._load_descriptor(path, MONTH)
    assert path.read_text(encoding="utf-8") == raw


def test_load_descriptor_preserves_valid_json(tmp_path):
    path = tmp_path / "descriptor.json"
    descriptor = _descriptor()
    descriptor["extra"] = {"count": 1, "ratio": 1.0}
    path.write_text(json.dumps(descriptor, indent=2), encoding="utf-8")
    assert monthly_sharded._load_descriptor(path, MONTH) == descriptor


@pytest.mark.parametrize("kind", ["unknown", "CNAES", "nested/cnaes", "cnaes "])
def test_load_descriptor_rejects_noncanonical_lookup(tmp_path, kind):
    path = tmp_path / "descriptor.json"
    descriptor = _descriptor()
    descriptor["lookups"][kind] = descriptor["lookups"]["cnaes"]
    path.write_text(json.dumps(descriptor), encoding="utf-8")
    with pytest.raises(ValueError, match="lookup kinds differ"):
        monthly_sharded._load_descriptor(path, MONTH)


def test_load_descriptor_rejects_missing_lookup(tmp_path):
    path = tmp_path / "descriptor.json"
    descriptor = _descriptor()
    del descriptor["lookups"]["cnaes"]
    path.write_text(json.dumps(descriptor), encoding="utf-8")
    with pytest.raises(ValueError, match=r"lookups\.cnaes: identity entry missing"):
        monthly_sharded._load_descriptor(path, MONTH)
