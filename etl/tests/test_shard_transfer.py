from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

import pytest

from ficha_etl.materialization import MaterializationSpec, ShardRange
from ficha_etl.shard_publish import ShardPublishError, pin_materialization_inputs
from ficha_etl.shard_remote import PUBLIC_COMPANIES_GEOMETRY, SHARD_INPUT_NAMES
from ficha_etl.shard_transfer import (
    ShardTransferAction,
    submit_one_shard,
    verify_all_shards,
    verify_one_shard,
)
from ficha_etl.upload_identity import LocalIdentity


def _sha1(data: bytes) -> str:
    return hashlib.sha1(data, usedforsecurity=False).hexdigest()


def _inputs() -> list[dict]:
    return [
        {"name": name, "size": str(index), "sha1": f"{index:040x}"}
        for index, name in enumerate(SHARD_INPUT_NAMES, start=1)
    ]


@dataclass
class _Artifact:
    path: Path


class _Session:
    geometry = PUBLIC_COMPANIES_GEOMETRY
    month = "2026-05"
    wire_version = "1.0.0"
    shard_by = "cnpj_base_prefix_2"

    def __init__(self) -> None:
        self.pack_calls: list[str] = []

    def materialization_spec(self, prefix: str, *, input_sha1s) -> MaterializationSpec:
        return MaterializationSpec(
            snapshot=self.month,
            shard_range=ShardRange(prefix),
            inputs=input_sha1s,
            descriptor_sha256="d" * 64,
        )

    def pack(self, prefix: str, output_dir: Path, *, materialization) -> _Artifact:
        self.pack_calls.append(prefix)
        output_dir.mkdir(parents=True, exist_ok=True)
        path = output_dir / self.geometry.shard_name(prefix)
        path.write_bytes((prefix + materialization.materialization_id()).encode())
        return _Artifact(path)


class _Remote:
    def __init__(self) -> None:
        self.visible: dict[str, bytes] = {}
        self.accepted: dict[str, bytes] = {}
        self.uploads: list[str] = []

    def metadata(self) -> dict:
        files = _inputs()
        for name, data in self.visible.items():
            files.append({"name": name, "size": str(len(data)), "sha1": _sha1(data)})
        return {"files": files}

    def direct(self, name: str) -> LocalIdentity | None:
        data = self.visible.get(name)
        if data is None:
            return None
        return LocalIdentity(size=len(data), sha1=_sha1(data))

    def upload_without_visibility(self, name: str, path: Path) -> None:
        self.accepted[name] = path.read_bytes()
        self.uploads.append(name)


def _spec(session: _Session, pinned: dict[str, str], prefix: str = "07") -> MaterializationSpec:
    return session.materialization_spec(prefix, input_sha1s=pinned)


def _meta(spec: MaterializationSpec) -> dict:
    return {
        "materialization": {
            "id": spec.materialization_id(),
            "spec": spec.as_document(),
        }
    }


def _prefix_from_name(name: str) -> str:
    return name.removeprefix("companies-").removesuffix(".zip")


def test_submit_returns_submitted_without_waiting_for_remote_visibility(tmp_path):
    session = _Session()
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)

    result = submit_one_shard(
        session,
        "07",
        tmp_path / "out",
        pinned_inputs=pinned,
        fetch_metadata=remote.metadata,
        fetch_meta=lambda _: None,
        upload=remote.upload_without_visibility,
        fetch_direct=remote.direct,
    )

    data = remote.accepted["companies-07.zip"]
    assert result.action is ShardTransferAction.SUBMITTED
    assert result.size == len(data)
    assert result.sha1 == _sha1(data)
    assert remote.uploads == ["companies-07.zip"]
    assert session.pack_calls == ["07"]
    assert not (tmp_path / "out" / "companies-07.zip").exists()


def test_submit_existing_verified_shard_never_uploads(tmp_path):
    session = _Session()
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)
    spec = _spec(session, pinned)
    remote.visible["companies-07.zip"] = b"already durable"

    result = submit_one_shard(
        session,
        "07",
        tmp_path / "out",
        pinned_inputs=pinned,
        fetch_metadata=remote.metadata,
        fetch_meta=lambda _: _meta(spec),
        upload=lambda name, path: pytest.fail("verified shard cannot be overwritten"),
        fetch_direct=remote.direct,
    )

    assert result.action is ShardTransferAction.VERIFIED
    assert session.pack_calls == []
    assert remote.uploads == []


def test_submit_unknown_remote_never_packs_or_uploads(tmp_path):
    session = _Session()
    remote = _Remote()
    remote.visible["companies-07.zip"] = b"unknown materialization"
    pinned = pin_materialization_inputs(remote.metadata)

    with pytest.raises(ShardPublishError):
        submit_one_shard(
            session,
            "07",
            tmp_path / "out",
            pinned_inputs=pinned,
            fetch_metadata=remote.metadata,
            fetch_meta=lambda _: None,
            upload=lambda name, path: pytest.fail("unknown remote cannot be overwritten"),
            fetch_direct=remote.direct,
        )

    assert session.pack_calls == []
    assert remote.uploads == []


def test_verify_uses_ia_catalog_identity_without_direct_download():
    session = _Session()
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)
    spec = _spec(session, pinned)
    data = b"durable bytes represented by IA metadata"
    remote.visible["companies-07.zip"] = data

    result = verify_one_shard(
        session,
        "07",
        pinned_inputs=pinned,
        fetch_metadata=remote.metadata,
        fetch_meta=lambda _: _meta(spec),
    )

    assert result.action is ShardTransferAction.VERIFIED
    assert result.size == len(data)
    assert result.sha1 == _sha1(data)


def test_verify_absent_is_read_only_failure():
    session = _Session()
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)

    with pytest.raises(ShardPublishError, match="metadata do Internet Archive"):
        verify_one_shard(
            session,
            "07",
            pinned_inputs=pinned,
            fetch_metadata=remote.metadata,
            fetch_meta=lambda _: None,
        )

    assert session.pack_calls == []
    assert remote.uploads == []


def test_verify_mismatching_materialization_fails_closed():
    session = _Session()
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)
    remote.visible["companies-07.zip"] = b"wrong semantic identity"

    with pytest.raises(ShardPublishError):
        verify_one_shard(
            session,
            "07",
            pinned_inputs=pinned,
            fetch_metadata=remote.metadata,
            fetch_meta=lambda _: {"materialization": {"id": "f" * 64, "spec": {}}},
        )


def test_verify_all_shards_reads_ia_catalog_exactly_once():
    session = _Session()
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)

    for prefix in session.geometry.prefixes():
        remote.visible[session.geometry.shard_name(prefix)] = f"durable-{prefix}".encode()

    metadata_calls = 0

    def metadata() -> dict:
        nonlocal metadata_calls
        metadata_calls += 1
        return remote.metadata()

    def meta(name: str) -> dict:
        return _meta(_spec(session, pinned, _prefix_from_name(name)))

    results = verify_all_shards(
        session,
        pinned_inputs=pinned,
        fetch_metadata=metadata,
        fetch_meta=meta,
    )

    assert metadata_calls == 1
    assert len(results) == 100
    assert [result.prefix for result in results] == list(session.geometry.prefixes())
    assert all(result.action is ShardTransferAction.VERIFIED for result in results)


def test_verify_all_shards_reports_incomplete_catalog_without_downloading():
    session = _Session()
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)

    for prefix in session.geometry.prefixes():
        if prefix != "42":
            remote.visible[session.geometry.shard_name(prefix)] = f"durable-{prefix}".encode()

    def meta(name: str) -> dict:
        return _meta(_spec(session, pinned, _prefix_from_name(name)))

    with pytest.raises(ShardPublishError, match=r"1/100 shards.*companies-42\.zip"):
        verify_all_shards(
            session,
            pinned_inputs=pinned,
            fetch_metadata=remote.metadata,
            fetch_meta=meta,
        )


@pytest.mark.parametrize("old_version", [2, 3])
def test_old_producer_receipt_refused_before_file_or_remote(tmp_path, monkeypatch, old_version):
    from dataclasses import replace

    from ficha_etl.shard_transfer import PreparedShard, submit_prepared_shard

    session = _Session()
    pinned = pin_materialization_inputs(_Remote().metadata)
    current = _spec(session, pinned)
    old = replace(current, packer_format_version=old_version)
    prepared = PreparedShard(
        prefix="07",
        name="companies-07.zip",
        path=tmp_path / "not-read.zip",
        materialization_id=old.materialization_id(),
        size=123,
        sha1="a" * 40,
    )

    def forbidden(*args, **kwargs):
        pytest.fail("obsolete receipt reached file or remote I/O")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "exists", forbidden)
        with pytest.raises(ShardPublishError, match="prepared materialization_id"):
            submit_prepared_shard(
                session,
                prepared,
                pinned_inputs=pinned,
                fetch_metadata=forbidden,
                fetch_meta=forbidden,
                upload=forbidden,
                fetch_direct=forbidden,
            )
    if session.pack_calls:
        pytest.fail("obsolete receipt caused repack")


@pytest.mark.parametrize("visible", ["legacy", "versioned", "both", "neither"])
def test_opt_in_v11_prepared_submit_namespace(tmp_path, visible):
    from ficha_etl.shard_transfer import (
        PreparedShard,
        plan_opt_in_v11_shard,
        submit_prepared_shard,
    )

    session = _Session()
    session.wire_version = "1.1.0"
    session.shard_by = "cnpj_base_prefix_or_base36_mod_100_v1"
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)
    spec = _spec(session, pinned)
    data = b"versioned bytes"
    path = tmp_path / "companies-07.zip"
    path.write_bytes(data)
    legacy = "companies-07.zip"
    versioned = "wire-1.1/companies-07.zip"
    prepared = plan_opt_in_v11_shard(
        session,
        PreparedShard("07", legacy, path, spec.materialization_id(), len(data), _sha1(data)),
        pinned_inputs=pinned,
    )
    if visible in ("legacy", "both"):
        remote.visible[legacy] = b"unrelated legacy bytes"
    if visible in ("versioned", "both"):
        remote.visible[versioned] = data
    direct_calls = []
    meta_calls = []
    uploads = []

    def direct(name):
        direct_calls.append(name)
        return remote.direct(name)

    def meta(name):
        meta_calls.append(name)
        return _meta(spec)

    def upload(name, stream):
        uploads.append((name, stream.read()))

    result = submit_prepared_shard(
        session,
        prepared,
        pinned_inputs=pinned,
        fetch_metadata=remote.metadata,
        fetch_meta=meta,
        fetch_direct=direct,
        upload=upload,
        opt_in_v11=True,
    )
    assert result.name == versioned
    assert all(name == versioned for name in direct_calls + meta_calls)
    if visible in ("versioned", "both"):
        assert result.action is ShardTransferAction.VERIFIED
        assert not uploads
    else:
        assert result.action is ShardTransferAction.SUBMITTED
        assert uploads == [(versioned, data)]
        assert direct_calls == [versioned, versioned]


def test_opt_in_v11_verify_does_not_fall_back_to_legacy():
    session = _Session()
    session.wire_version = "1.1.0"
    session.shard_by = "cnpj_base_prefix_or_base36_mod_100_v1"
    remote = _Remote()
    pinned = pin_materialization_inputs(remote.metadata)
    spec = _spec(session, pinned)
    legacy = "companies-07.zip"
    versioned = "wire-1.1/companies-07.zip"
    remote.visible[legacy] = b"legacy"
    with pytest.raises(ShardPublishError, match="wire-1.1"):
        verify_one_shard(
            session,
            "07",
            pinned_inputs=pinned,
            fetch_metadata=remote.metadata,
            fetch_meta=lambda _: pytest.fail("legacy must not be read"),
            opt_in_v11=True,
        )
    remote.visible[versioned] = b"versioned"
    result = verify_one_shard(
        session,
        "07",
        pinned_inputs=pinned,
        fetch_metadata=remote.metadata,
        fetch_meta=lambda name: _meta(spec) if name == versioned else pytest.fail(name),
        opt_in_v11=True,
    )
    assert result.name == versioned
    assert result.sha1 == _sha1(b"versioned")


@pytest.mark.parametrize("mode", ["stale-match", "stale-mismatch", "wrong-receipt"])
def test_opt_in_v11_direct_reconciliation_isolation(tmp_path, mode):
    from ficha_etl.shard_transfer import PreparedShard, submit_prepared_shard

    session = _Session()
    session.wire_version = "1.1.0"
    session.shard_by = "cnpj_base_prefix_or_base36_mod_100_v1"
    remote = _Remote()
    legacy = "companies-07.zip"
    versioned = "wire-1.1/companies-07.zip"
    remote.visible[legacy] = b"legacy"
    pinned = pin_materialization_inputs(remote.metadata)
    spec = _spec(session, pinned)
    data = b"versioned bytes"
    path = tmp_path / legacy
    path.write_bytes(data)
    prepared = PreparedShard(
        "07",
        legacy if mode == "wrong-receipt" else versioned,
        path,
        spec.materialization_id(),
        len(data),
        _sha1(data),
    )
    calls = []

    def direct(name):
        calls.append(name)
        assert name == versioned
        observed = b"wrong bytes" if mode == "stale-mismatch" else data
        return LocalIdentity(size=len(observed), sha1=_sha1(observed))

    def run():
        return submit_prepared_shard(
            session,
            prepared,
            pinned_inputs=pinned,
            fetch_metadata=remote.metadata,
            fetch_meta=lambda name: _meta(spec) if name == versioned else pytest.fail(name),
            fetch_direct=direct,
            upload=lambda *_: pytest.fail("an existing object must not be overwritten"),
            opt_in_v11=True,
        )

    if mode == "stale-match":
        assert run().action is ShardTransferAction.VERIFIED
        assert calls == [versioned]
    else:
        with pytest.raises(ShardPublishError):
            run()
        assert calls == ([] if mode == "wrong-receipt" else [versioned])
