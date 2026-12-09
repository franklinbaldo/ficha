"""Real monthly entrypoints must not publish without independent custody."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from ficha_etl import monthly_sharded as monthly
from ficha_etl.monthly_raw_custody_authorization import RAW_CONFIRMED, RAW_CUSTODY_SCHEMA
from ficha_etl.monthly_source_bag_gate import EXPECTED_PARTS

MONTH = "2026-08"
RUN_ID = "github:123:1"


def _identity() -> dict:
    return {"size": 10, "sha1": "1" * 40, "sha256": "2" * 64}


@pytest.mark.parametrize(
    ("command", "case"),
    [
        (command, case)
        for command in ("upload-outputs", "submit-shard", "finalize")
        for case in ("no-adapter", "wrong-cohort", "wrong-attempt", "pending", "invalid-lookup")
    ]
    + [("prepare-shard", "invalid-lookup")],
)
def test_monthly_entrypoints_hold_without_independent_authority(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str, case: str
) -> None:
    monkeypatch.delenv("FICHA_SOURCE_RUN_ID", raising=False)
    monkeypatch.setenv("GITHUB_RUN_ID", "123")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    monkeypatch.setattr(monthly, "COMPANIES_WIRE_VERSION", "1.1.0")
    monkeypatch.setattr(monthly, "COMPANIES_SHARD_BY", "cnpj_base_prefix_or_base36_mod_100_v1")

    output = tmp_path / "output"
    output.mkdir()
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    source = evidence / "monthly-estabelecimento-source-bag.json"
    source.write_text(
        json.dumps(
            {
                "schema": "ficha-parsed-rfb-key-multiset-v1",
                "month": MONTH,
                "status": "ok",
                "run_id": RUN_ID,
                "identity_level": "parsed-duckdb-source-not-zip-custody",
                "parts": [
                    {"zip_name": name, "parsed_csv_rows": 1, "parsed_csv_size": 10}
                    for name in EXPECTED_PARTS
                ],
                "parsed_source_rows": 10,
                "produced_rows": 10,
                "source_only_key_exists": False,
                "output_only_key_exists": False,
            }
        ),
        encoding="utf-8",
    )
    descriptor = {
        "date": MONTH,
        "files": {
            name: _identity()
            for name in (
                "cnpjs",
                "cnpj_contatos",
                "cnpj_cnaes",
                "raizes",
                "socios",
                "enderecos",
                "pessoas",
                "lookups",
            )
        },
        "lookups": {
            name: _identity()
            for name in ("cnaes", "motivos", "municipios", "naturezas", "paises", "qualificacoes")
        },
        "row_counts": {"cnpjs": 10},
        "source_attestation": {
            "schema": "ficha-parsed-source-receipt-binding-v1",
            "month": MONTH,
            "run_id": RUN_ID,
            "receipt_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "cnpjs_sha256": "2" * 64,
            "raw_upload_status": "pending" if case == "pending" else "complete",
        },
        "raw_custody": {
            "schema": RAW_CUSTODY_SCHEMA,
            "status": RAW_CONFIRMED,
            "month": MONTH,
            "run_id": "github:123:2" if case == "wrong-attempt" else RUN_ID,
            "inventory_count": 36 if case == "wrong-cohort" else 37,
            "pin_set_sha256": "a" * 64,
            "cohort_witness_ref": "synthetic-cohort",
            "remote_bytes_witness_ref": "synthetic-bytes",
            "fence_witness_ref": "synthetic-fence",
            "authority_claim_ref": "synthetic-authority",
        },
    }
    descriptor["files"]["lookups"]["url"] = (
        f"https://archive.org/download/ficha-{MONTH}/lookups.json"
    )
    if case == "invalid-lookup":
        descriptor["files"]["lookups"]["size"] = 1024 * 1024 + 1
    path = tmp_path / "descriptor.json"
    path.write_text(json.dumps(descriptor), encoding="utf-8")
    before = path.read_bytes(), source.read_bytes()
    manifest = tmp_path / "manifest-atomic-v1.1.json"
    manifest.write_bytes(b'{"current":null,"snapshots":[]}\n')
    prior_manifest = manifest.read_bytes()
    receipt = tmp_path / "receipt-00.json"
    receipt.write_text(
        json.dumps(
            {
                "month": MONTH,
                "prefix": "00",
                "name": "wire-1.1/companies-00.zip",
                "size": 10,
                "sha1": "1" * 40,
                "materialization_id": "a" * 64,
            }
        ),
        encoding="utf-8",
    )
    summary = tmp_path / "summary.json"
    entry = tmp_path / "entry.json"
    verification = tmp_path / "verification.json"
    argv = [command, "--opt-in-v11", "--month", MONTH, "--descriptor", str(path)]
    if command == "upload-outputs":
        argv += ["--output-dir", str(output)]
    elif command == "prepare-shard":
        argv += [
            "--prefix",
            "00",
            "--output-dir",
            str(output),
            "--receipt",
            str(tmp_path / "prepared.json"),
        ]
    elif command == "submit-shard":
        argv += [
            "--prefix",
            "00",
            "--receipt",
            str(receipt),
            "--shard-path",
            str(tmp_path / "companies-00.zip"),
            "--summary",
            str(summary),
        ]
    else:
        receipts = tmp_path / "receipts"
        receipts.mkdir()
        argv += [
            "--source-receipt",
            str(source),
            "--receipts-dir",
            str(receipts),
            "--manifest",
            str(manifest),
            "--snapshot-entry",
            str(entry),
            "--verification",
            str(verification),
        ]

    # Leave descriptor loading, source attestation and custody guard real.
    # Stop at the earliest possible transport boundary, even on a regression.
    calls = []

    def forbidden(*args, **kwargs):
        calls.append("transport")
        pytest.fail("custody HOLD reached derived transport or promotion")

    for name in (
        "_require_secret",
        "submit_outputs_fail_closed",
        "_shard_uploader",
        "submit_prepared_shard",
        "wait_for_descriptor_remote",
        "fetch_item_metadata",
        "fetch_remote_shard_meta",
        "verify_all_shards",
        "update_manifest",
    ):
        monkeypatch.setattr(monthly, name, forbidden)

    if case == "invalid-lookup":
        # Preflight must precede even local packing, source and custody checks.
        for name in (
            "materialization_inputs_from_descriptor",
            "_require_source_attestation",
            "_require_publication_custody",
            "ShardPackSession",
        ):
            monkeypatch.setattr(monthly, name, forbidden)
        pattern = "invalid opt-in 1.1 lookup pin"
    elif case == "wrong-attempt":
        pattern = "matching nonempty run_id"
    elif case == "wrong-cohort":
        pattern = "confirmed 37/37"
    elif case == "pending":
        pattern = "raw source upload did not complete"
    else:
        pattern = "independent monotonic authority unavailable"
    with pytest.raises(ValueError, match=pattern):
        monthly.main(argv)

    assert calls == []
    assert (path.read_bytes(), source.read_bytes()) == before
    assert manifest.read_bytes() == prior_manifest
    assert not any(p.exists() for p in (summary, entry, verification))
    assert not (tmp_path / "prepared.json").exists()
