from __future__ import annotations

import argparse
import hashlib
import json
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from ficha_etl import monthly_sharded as monthly
from ficha_etl.monthly_sharded import (
    _load_descriptor,
    _load_receipt,
    _remote_descriptor_state,
    command_finalize,
    materialization_inputs_from_descriptor,
    wait_for_descriptor_remote,
)
from ficha_etl.shard_publish import ShardPublishError
from ficha_etl.shard_remote import PUBLIC_COMPANIES_GEOMETRY, SHARD_INPUT_NAMES
from ficha_etl.shard_transfer import PreparedShard, ShardTransferAction, ShardTransferResult


def _identity(seed: str, size: int = 10) -> dict:
    return {
        "url": f"https://example.test/{seed}",
        "size": size,
        "sha1": seed * 40,
        "sha256": seed * 64,
    }


def _descriptor() -> dict:
    files = {
        "cnpjs": _identity("1", 11),
        "cnpj_contatos": _identity("2", 12),
        "cnpj_cnaes": _identity("3", 13),
        "raizes": _identity("4", 14),
        "socios": _identity("5", 15),
        "enderecos": _identity("6", 16),
        "pessoas": _identity("7", 17),
        "lookups": _identity("8", 18),
    }
    files["lookups"]["url"] = "https://archive.org/download/ficha-2026-06/lookups.json"
    lookups = {
        "cnaes": _identity("a", 21),
        "motivos": _identity("b", 22),
        "municipios": _identity("c", 23),
        "naturezas": _identity("d", 24),
        "paises": _identity("e", 25),
        "qualificacoes": _identity("f", 26),
    }
    return {"date": "2026-06", "files": files, "lookups": lookups}


def _metadata_from_descriptor(descriptor: dict) -> dict:
    names = {
        "cnpjs": "cnpjs.parquet",
        "cnpj_contatos": "cnpj_contatos.parquet",
        "cnpj_cnaes": "cnpj_cnaes.parquet",
        "raizes": "raizes.parquet",
        "socios": "socios.parquet",
        "enderecos": "enderecos.parquet",
        "pessoas": "pessoas.parquet",
        "lookups": "lookups.json",
    }
    files = [
        {
            "name": remote_name,
            "size": str(descriptor["files"][key]["size"]),
            "sha1": descriptor["files"][key]["sha1"],
        }
        for key, remote_name in names.items()
    ]
    files += [
        {
            "name": f"lookups/{kind}.parquet",
            "size": str(entry["size"]),
            "sha1": entry["sha1"],
        }
        for kind, entry in descriptor["lookups"].items()
    ]
    return {"files": files}


def test_materialization_inputs_come_from_production_descriptor() -> None:
    descriptor = _descriptor()
    inputs = materialization_inputs_from_descriptor(descriptor)

    assert tuple(inputs) == SHARD_INPUT_NAMES
    assert inputs["cnpjs.parquet"] == descriptor["files"]["cnpjs"]["sha1"]
    assert inputs["raizes.parquet"] == descriptor["files"]["raizes"]["sha1"]
    assert inputs["socios.parquet"] == descriptor["files"]["socios"]["sha1"]
    assert inputs["lookups/cnaes.parquet"] == descriptor["lookups"]["cnaes"]["sha1"]


def test_remote_descriptor_state_accepts_exact_size_and_sha1() -> None:
    descriptor = _descriptor()
    pending, mismatches = _remote_descriptor_state(
        descriptor,
        _metadata_from_descriptor(descriptor),
    )
    assert pending == []
    assert mismatches == []


def test_remote_descriptor_state_never_adopts_remote_mismatch() -> None:
    descriptor = _descriptor()
    metadata = _metadata_from_descriptor(descriptor)
    target = next(entry for entry in metadata["files"] if entry["name"] == "cnpjs.parquet")
    target["sha1"] = "0" * 40

    pending, mismatches = _remote_descriptor_state(descriptor, metadata)
    assert pending == []
    assert len(mismatches) == 1
    assert "cnpjs.parquet" in mismatches[0]


@pytest.mark.parametrize("opposite_first", [True, False])
@pytest.mark.parametrize("same_identity", [True, False])
def test_remote_descriptor_rejects_duplicate_target_regardless_of_order(
    opposite_first: bool, same_identity: bool
) -> None:
    descriptor = _descriptor()
    metadata = _metadata_from_descriptor(descriptor)
    target = next(entry for entry in metadata["files"] if entry["name"] == "cnpjs.parquet")
    duplicate = target.copy()
    if not same_identity:
        duplicate["sha1"] = "0" * 40
    if opposite_first:
        metadata["files"].insert(0, duplicate)
    else:
        metadata["files"].append(duplicate)

    pending, mismatches = _remote_descriptor_state(descriptor, metadata)
    assert pending == ["cnpjs.parquet (duplicado)"]
    assert mismatches == []


@pytest.mark.parametrize(
    "bad_size",
    [11.9, True, "11.0", "+11", " 11", "١١", 0, -11, "9" * 5000],
)
def test_remote_descriptor_rejects_uncomparable_size(bad_size: object) -> None:
    descriptor = _descriptor()
    metadata = _metadata_from_descriptor(descriptor)
    target = next(entry for entry in metadata["files"] if entry["name"] == "cnpjs.parquet")
    target["size"] = bad_size

    pending, mismatches = _remote_descriptor_state(descriptor, metadata)
    assert pending == ["cnpjs.parquet"]
    assert mismatches == []


def test_remote_descriptor_does_not_block_on_unrelated_duplicate() -> None:
    descriptor = _descriptor()
    metadata = _metadata_from_descriptor(descriptor)
    metadata["files"].extend([{"name": "unrelated.txt", "size": "1"}] * 2)
    assert _remote_descriptor_state(descriptor, metadata) == ([], [])


def test_remote_descriptor_accepts_integer_and_zero_padded_size() -> None:
    descriptor = _descriptor()
    metadata = _metadata_from_descriptor(descriptor)
    target = next(entry for entry in metadata["files"] if entry["name"] == "cnpjs.parquet")
    target["size"] = 11
    assert _remote_descriptor_state(descriptor, metadata) == ([], [])
    target["size"] = "00011"
    assert _remote_descriptor_state(descriptor, metadata) == ([], [])


def test_wait_for_descriptor_remote_refuses_ambiguous_catalog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The actual wait gate must not pass a last-wins catalog to finalize."""
    descriptor = _descriptor()
    metadata = _metadata_from_descriptor(descriptor)
    duplicate = next(
        entry for entry in metadata["files"] if entry["name"] == "cnpjs.parquet"
    ).copy()
    duplicate["sha1"] = "0" * 40
    metadata["files"].insert(0, duplicate)
    calls: list[str] = []

    def fake_fetch(month: str) -> dict:
        calls.append(month)
        return metadata

    monkeypatch.setattr("ficha_etl.monthly_sharded.fetch_item_metadata", fake_fetch)
    monkeypatch.setattr("ficha_etl.monthly_sharded.time.sleep", lambda _: None)
    with pytest.raises(RuntimeError, match=r"cnpjs\.parquet \(duplicado\)"):
        wait_for_descriptor_remote("2026-06", descriptor, attempts=2, interval_s=0)
    assert calls == ["2026-06", "2026-06"]


def test_wait_for_descriptor_remote_retries_then_accepts_unambiguous_catalog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A transient ambiguous view can recover, without adopting either duplicate."""
    descriptor = _descriptor()
    valid = _metadata_from_descriptor(descriptor)
    ambiguous = {"files": [*valid["files"], valid["files"][0].copy()]}
    catalogs = iter((ambiguous, valid))
    calls: list[str] = []

    def fake_fetch(month: str) -> dict:
        calls.append(month)
        return next(catalogs)

    monkeypatch.setattr("ficha_etl.monthly_sharded.fetch_item_metadata", fake_fetch)
    monkeypatch.setattr("ficha_etl.monthly_sharded.time.sleep", lambda _: None)
    assert wait_for_descriptor_remote("2026-06", descriptor, attempts=2, interval_s=0) is valid
    assert calls == ["2026-06", "2026-06"]


@pytest.mark.parametrize(
    "bad_size",
    [11.9, True, "11.0", "+11", " 11", "١١", 0, -11, "9" * 5000],
)
def test_local_descriptor_rejects_nonintegral_size(tmp_path: Path, bad_size: object) -> None:
    """Invalid local size must fail before any remote identity comparison."""
    descriptor = _descriptor()
    descriptor["files"]["cnpjs"]["size"] = bad_size
    path = tmp_path / "descriptor.json"
    path.write_text(json.dumps(descriptor), encoding="utf-8")

    with pytest.raises(ValueError, match=r"files\.cnpjs: invalid size"):
        _load_descriptor(path, "2026-06")


@pytest.mark.parametrize("valid_size", [11, "11", "00011"])
def test_local_descriptor_preserves_valid_byte_sizes(tmp_path: Path, valid_size: object) -> None:
    descriptor = _descriptor()
    descriptor["files"]["cnpjs"]["size"] = valid_size
    path = tmp_path / "descriptor.json"
    path.write_text(json.dumps(descriptor), encoding="utf-8")

    assert _load_descriptor(path, "2026-06") == descriptor


def _valid_shard_receipt() -> dict:
    return {
        "month": "2026-06",
        "prefix": "00",
        "name": PUBLIC_COMPANIES_GEOMETRY.shard_name("00"),
        "size": 11,
        "sha1": "1" * 40,
        "materialization_id": "a" * 64,
    }


@pytest.mark.parametrize(
    "bad_size",
    [11.9, True, "11.0", "+11", " 11", "١١", 0, -11, "9" * 5000],
)
def test_shard_receipt_rejects_nonintegral_size(tmp_path: Path, bad_size: object) -> None:
    receipt = _valid_shard_receipt()
    receipt["size"] = bad_size
    path = tmp_path / "receipt-00.json"
    path.write_text(json.dumps(receipt), encoding="utf-8")

    with pytest.raises(ValueError, match="invalid byte identity in receipt"):
        _load_receipt(path, "2026-06", "00")


@pytest.mark.parametrize("valid_size", [11, "11", "00011"])
def test_shard_receipt_accepts_integral_size(tmp_path: Path, valid_size: object) -> None:
    receipt = _valid_shard_receipt()
    receipt["size"] = valid_size
    path = tmp_path / "receipt-00.json"
    path.write_text(json.dumps(receipt), encoding="utf-8")

    assert _load_receipt(path, "2026-06", "00") == receipt


def test_finalize_rejects_malformed_receipt_before_remote_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The finalizer must reject local receipt identity before contacting IA."""
    descriptor_path = tmp_path / "descriptor.json"
    descriptor_path.write_text(json.dumps(_descriptor()), encoding="utf-8")
    receipts_dir = tmp_path / "receipts"
    receipts_dir.mkdir()
    receipt = _valid_shard_receipt()
    receipt["size"] = 11.9
    (receipts_dir / "receipt-00.json").write_text(json.dumps(receipt), encoding="utf-8")
    calls: list[str] = []

    def must_not_fetch(*args: object, **kwargs: object) -> None:
        calls.append("remote")
        raise AssertionError("invalid local receipt must not touch remote metadata")

    monkeypatch.setattr("ficha_etl.monthly_sharded.wait_for_descriptor_remote", must_not_fetch)
    monkeypatch.setattr(
        "ficha_etl.monthly_sharded._require_source_attestation", lambda *a, **kw: None
    )
    # Preserve malformed-receipt coverage after the independent raw custody gate.
    monkeypatch.setattr(
        "ficha_etl.monthly_sharded._require_raw_custody_authorization",
        lambda *a, **kw: None,
    )
    args = argparse.Namespace(
        month="2026-06",
        descriptor=str(descriptor_path),
        source_receipt=str(tmp_path / "source-receipt.json"),
        receipts_dir=str(receipts_dir),
        snapshot_entry=str(tmp_path / "snapshot.json"),
        verification=str(tmp_path / "verification.json"),
        manifest=str(tmp_path / "manifest.json"),
        attempts=2,
        interval_seconds=0,
    )
    with pytest.raises(ValueError, match="invalid byte identity in receipt"):
        command_finalize(args)
    assert calls == []


def test_monthly_workflow_persists_receipts_before_remote_writes() -> None:
    workflow = (Path(__file__).parents[2] / ".github" / "workflows" / "etl-monthly.yml").read_text(
        encoding="utf-8"
    )

    descriptor_artifact = workflow.index("Persist production descriptor before upload")
    outputs_upload = workflow.index("Upload derived outputs exactly as produced")
    receipt_artifact = workflow.index("Persist shard production receipt before PUT")
    shard_submit = workflow.index("Submit exactly the receipted bytes")

    assert descriptor_artifact < outputs_upload
    assert receipt_artifact < shard_submit


@pytest.mark.parametrize("opt_in", [False, True])
@pytest.mark.parametrize("versioned_name", [False, True])
def test_monthly_receipt_namespace_is_explicit(
    tmp_path: Path, opt_in: bool, versioned_name: bool
) -> None:
    receipt = _valid_shard_receipt()
    if versioned_name:
        receipt["name"] = "wire-1.1/" + receipt["name"]
    path = tmp_path / "receipt-00.json"
    path.write_text(json.dumps(receipt), encoding="utf-8")
    if opt_in == versioned_name:
        assert _load_receipt(path, "2026-06", "00", opt_in_v11=opt_in) == receipt
    else:
        with pytest.raises(ValueError, match="invalid receipt"):
            _load_receipt(path, "2026-06", "00", opt_in_v11=opt_in)


def test_opt_in_prepare_preserves_local_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    descriptor = tmp_path / "descriptor.json"
    descriptor.write_text(json.dumps(_descriptor()), encoding="utf-8")
    output = tmp_path / "shards"
    output.mkdir()
    artifact = output / "companies-00.zip"
    data = b"synthetic local materialization"
    artifact.write_bytes(data)
    prepared = PreparedShard(
        prefix="00",
        name=artifact.name,
        path=artifact,
        materialization_id="a" * 64,
        size=len(data),
        sha1=hashlib.sha1(data).hexdigest(),
    )
    session = SimpleNamespace(
        geometry=PUBLIC_COMPANIES_GEOMETRY,
        wire_version="1.1.0",
        shard_by="cnpj_base_prefix_or_base36_mod_100_v1",
        materialization_spec=lambda *a, **kw: SimpleNamespace(
            materialization_id=lambda: prepared.materialization_id
        ),
    )
    monkeypatch.setattr(monthly, "ShardPackSession", lambda *a, **kw: nullcontext(session))
    monkeypatch.setattr(monthly, "prepare_one_shard", lambda *a, **kw: prepared)
    receipt = tmp_path / "receipt-00.json"
    args = monthly.build_parser().parse_args(
        [
            "prepare-shard",
            "--opt-in-v11",
            "--month",
            "2026-06",
            "--prefix",
            "00",
            "--descriptor",
            str(descriptor),
            "--output-dir",
            str(output),
            "--receipt",
            str(receipt),
        ]
    )
    args.func(args)
    saved = _load_receipt(receipt, "2026-06", "00", opt_in_v11=True)
    assert saved["name"] == "wire-1.1/companies-00.zip"
    assert saved["size"] == len(data)
    assert saved["sha1"] == prepared.sha1
    assert saved["materialization_id"] == prepared.materialization_id
    assert artifact.read_bytes() == data
    assert list(output.iterdir()) == [artifact]


@pytest.mark.parametrize("mixed_receipt", [False, True])
def test_opt_in_finalize_preserves_legacy_and_checks_receipt_namespace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mixed_receipt: bool
) -> None:
    descriptor = _descriptor()
    descriptor["files"]["lookups"]["url"] = (
        "https://archive.org/download/ficha-2026-06/lookups.json"
    )
    descriptor_path = tmp_path / "descriptor.json"
    descriptor_path.write_text(json.dumps(descriptor), encoding="utf-8")
    receipts_dir = tmp_path / "receipts"
    receipts_dir.mkdir()
    results = []
    for number in range(100):
        prefix = f"{number:02d}"
        name = f"wire-1.1/companies-{prefix}.zip"
        receipt = {
            **_valid_shard_receipt(),
            "prefix": prefix,
            "name": name,
            "sha1": f"{number + 1:040x}",
        }
        if mixed_receipt and number == 99:
            receipt["name"] = f"companies-{prefix}.zip"
        (receipts_dir / f"receipt-{prefix}.json").write_text(json.dumps(receipt), encoding="utf-8")
        results.append(
            ShardTransferResult(
                prefix=prefix,
                name=name,
                action=ShardTransferAction.VERIFIED,
                materialization_id=receipt["materialization_id"],
                size=receipt["size"],
                sha1=receipt["sha1"],
            )
        )

    calls: list[str] = []

    def fake_wait(*args: object, **kwargs: object) -> None:
        calls.append("wait")

    def fake_verify(*args: object, **kwargs: object) -> tuple:
        assert kwargs["opt_in_v11"] is True
        calls.append("verify")
        return tuple(results)

    monkeypatch.setattr(monthly, "_require_source_attestation", lambda *a, **kw: None)
    monkeypatch.setattr(monthly, "_require_raw_custody_authorization", lambda *a, **kw: None)
    monkeypatch.setattr(monthly, "wait_for_descriptor_remote", fake_wait)
    monkeypatch.setattr(monthly, "verify_all_shards", fake_verify)
    monkeypatch.setattr(monthly, "ShardPackSession", lambda *a, **kw: object())
    legacy = tmp_path / "manifest.json"
    legacy.write_bytes(b"legacy unchanged")
    index = tmp_path / "manifest-atomic-v1.1.json"
    args = argparse.Namespace(
        month="2026-06",
        descriptor=str(descriptor_path),
        source_receipt=str(tmp_path / "source-receipt.json"),
        receipts_dir=str(receipts_dir),
        snapshot_entry=str(tmp_path / "snapshot.json"),
        verification=str(tmp_path / "verification.json"),
        manifest=str(index),
        attempts=1,
        interval_seconds=0,
        opt_in_v11=True,
    )
    if mixed_receipt:
        with pytest.raises(ValueError, match="invalid receipt"):
            command_finalize(args)
        assert calls == []
        assert not index.exists()
    else:
        command_finalize(args)
        assert calls == ["wait", "verify"]
        manifest = json.loads(index.read_text(encoding="utf-8"))
        assert manifest["current"] == "2026-06"
        shards = manifest["snapshots"][0]["files"]["companies"]["shards"]
        assert len(shards) == 100
        for result, shard in zip(results, shards, strict=True):
            assert shard["url"].endswith("/" + result.name)
            assert shard["sha1"] == result.sha1
            assert shard["size"] == result.size
    assert legacy.read_bytes() == b"legacy unchanged"


@pytest.mark.parametrize(
    ("opt_in", "name"),
    [(False, "manifest-atomic-v1.1.json"), (True, "manifest.json"), (True, "other.json")],
)
def test_finalize_rejects_wrong_profile_destination_before_inputs(
    tmp_path: Path, opt_in: bool, name: str
) -> None:
    args = argparse.Namespace(month="2026-06", manifest=str(tmp_path / name), opt_in_v11=opt_in)
    with pytest.raises(ValueError, match="finalize profile and manifest path disagree"):
        command_finalize(args)


@pytest.mark.parametrize(
    "case", ["authorized", "hold", "pending", "unknown", "legacy-receipt", "legacy-profile"]
)
def test_monthly_submit_explicit_v11(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    descriptor = _descriptor()
    descriptor["source_attestation"] = {
        "schema": "ficha-parsed-source-receipt-binding-v1",
        "month": "2026-06",
        "run_id": "github:123:1",
        "raw_upload_status": case if case in ("pending", "unknown") else "complete",
    }
    descriptor_path = tmp_path / "descriptor.json"
    descriptor_path.write_text(json.dumps(descriptor), encoding="utf-8")
    receipt = _valid_shard_receipt()
    if case != "legacy-receipt":
        receipt["name"] = "wire-1.1/" + receipt["name"]
    receipt_path = tmp_path / "receipt-00.json"
    artifact = tmp_path / "companies-00.zip"
    data = b"versioned shard"
    artifact.write_bytes(data)
    receipt["size"] = len(data)
    receipt["sha1"] = hashlib.sha1(data).hexdigest()
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
    summary = tmp_path / "summary.json"
    args = [
        "submit-shard",
        "--month",
        "2026-06",
        "--prefix",
        "00",
        "--descriptor",
        str(descriptor_path),
        "--receipt",
        str(receipt_path),
        "--shard-path",
        str(artifact),
        "--summary",
        str(summary),
    ]
    if case != "legacy-profile":
        args.append("--opt-in-v11")
    calls: list[str] = []
    monkeypatch.setattr(monthly, "COMPANIES_WIRE_VERSION", "1.1.0")
    monkeypatch.setattr(monthly, "COMPANIES_SHARD_BY", "cnpj_base_prefix_or_base36_mod_100_v1")

    def forbidden(*a: object, **kw: object) -> None:
        pytest.fail("rejected submission reached remote transport")

    monkeypatch.setattr(monthly, "fetch_item_metadata", forbidden)
    monkeypatch.setattr(monthly, "fetch_remote_shard_meta", forbidden)
    monkeypatch.setattr(monthly, "ShardPackSession", forbidden)
    monkeypatch.setattr(monthly, "_shard_uploader", forbidden)
    monkeypatch.setattr(monthly, "submit_prepared_shard", forbidden)
    if case == "authorized":

        def authorize(month: str, received: dict) -> None:
            assert month == "2026-06"
            assert received == descriptor
            calls.append("custody")

        def session(month: str, geometry: object) -> object:
            assert calls == ["custody"]
            assert month == "2026-06"
            assert geometry is PUBLIC_COMPANIES_GEOMETRY
            calls.append("session")
            return sentinel

        sentinel = object()

        def uploader(month: str):
            assert calls == ["custody", "session"]
            assert month == "2026-06"
            calls.append("uploader")
            return forbidden

        def submit(session: object, prepared: PreparedShard, **kwargs: object):
            assert session is sentinel
            assert kwargs["opt_in_v11"] is True
            assert kwargs["pinned_inputs"] == materialization_inputs_from_descriptor(descriptor)
            assert kwargs["upload"] is forbidden
            assert prepared.name == "wire-1.1/companies-00.zip"
            assert prepared.path.read_bytes() == data
            assert prepared.size == len(data)
            assert prepared.sha1 == receipt["sha1"]
            assert prepared.materialization_id == receipt["materialization_id"]
            calls.append("submit")
            return ShardTransferResult(
                prefix="00",
                name=prepared.name,
                action=ShardTransferAction.SUBMITTED,
                materialization_id=prepared.materialization_id,
                size=prepared.size,
                sha1=prepared.sha1,
            )

        monkeypatch.setattr(monthly, "_require_raw_custody_authorization", authorize)
        monkeypatch.setattr(monthly, "ShardPackSession", session)
        monkeypatch.setattr(monthly, "_shard_uploader", uploader)
        monkeypatch.setattr(monthly, "submit_prepared_shard", submit)
        assert monthly.main(args) == 0
        assert calls == ["custody", "session", "uploader", "submit"]
        saved = json.loads(summary.read_text(encoding="utf-8"))
        assert saved == {**receipt, "action": str(ShardTransferAction.SUBMITTED)}
    else:
        if case in ("pending", "unknown"):
            monkeypatch.setattr(monthly, "_require_raw_custody_authorization", forbidden)
        error, pattern = {
            "hold": (ValueError, "raw custody v2 required"),
            "pending": (ValueError, "raw source upload did not complete"),
            "unknown": (ValueError, "raw source upload did not complete"),
            "legacy-receipt": (ValueError, "invalid receipt"),
            "legacy-profile": (ShardPublishError, "refusing unversioned"),
        }[case]
        with pytest.raises(error, match=pattern):
            monthly.main(args)
        assert not summary.exists()
    assert artifact.read_bytes() == data
    assert json.loads(receipt_path.read_text(encoding="utf-8")) == receipt
