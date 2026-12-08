"""Historical canonical shadow orchestration tests."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import struct
import zipfile
from pathlib import Path

import httpx
import pytest

from ficha_etl import canonical_history, canonical_shadow, registry, zip_admission
from ficha_etl.sources import RemoteFile


def _row(**overrides: str) -> dict[str, str]:
    row = {name: "" for name in registry.ESTABELECIMENTO_COLUMNS}
    row.update(
        {
            "cnpj_basico": "00000001",
            "cnpj_ordem": "0001",
            "cnpj_dv": "91",
            "identificador_matriz_filial": "1",
            "situacao_cadastral": "02",
            "data_situacao_cadastral": "20260719",
            "data_inicio_atividade": "19991231",
        }
    )
    row.update(overrides)
    return row


def _zip_bytes(rows: list[dict[str, str]], *, extra_file: bool = False) -> bytes:
    csv_buffer = io.StringIO(newline="")
    writer = csv.writer(
        csv_buffer,
        delimiter=";",
        quotechar='"',
        quoting=csv.QUOTE_ALL,
        lineterminator="\n",
    )
    writer.writerows([[row[name] for name in registry.ESTABELECIMENTO_COLUMNS] for row in rows])
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("K3241.K03200Y0.D60719.ESTABELE", csv_buffer.getvalue().encode("latin-1"))
        if extra_file:
            archive.writestr("unexpected.txt", b"extra")
    return output.getvalue()


def _write_zip(path: Path, rows: list[dict[str, str]], *, extra_file: bool = False) -> None:
    path.write_bytes(_zip_bytes(rows, extra_file=extra_file))


def test_remote_contract_uses_historical_ia_raw_path():
    remote = canonical_history.estabelecimento_remote("2026-04", 3)
    assert remote.name == "Estabelecimentos3.zip"
    assert remote.kind == "estabelecimentos"
    assert remote.url.endswith("/ficha-2026-04/raw/Estabelecimentos3.zip")

    with pytest.raises(ValueError, match="YYYY-MM"):
        canonical_history.estabelecimento_remote("April-2026", 0)
    with pytest.raises(ValueError, match="between 0 and 9"):
        canonical_history.estabelecimento_remote("2026-04", 10)


def test_local_override_writes_manifest_and_reuses_checksums(tmp_path, monkeypatch):
    zip_path = tmp_path / "fixture.zip"
    root = tmp_path / "run"
    _write_zip(zip_path, [_row(nome_fantasia="Linha 1\nLinha 2")])

    first = canonical_history.run_historical_shadow(
        "2026-04",
        0,
        root,
        zip_override=zip_path,
        sample_size=10,
    )
    assert first.reused is False
    assert first.output_path.exists()
    manifest = json.loads(first.manifest_path.read_text())
    assert manifest["status"] == "ok"
    assert manifest["source"]["acquisition"] == "local-override"
    assert manifest["source"]["name"] == "Estabelecimentos0.zip"
    assert manifest["sample_size"] == 10
    assert len(manifest["source"]["zip"]["sha256"]) == 64
    assert len(manifest["output"]["sha256"]) == 64
    assert not (root / "extracted").exists()

    def should_not_run(*_args, **_kwargs):
        raise AssertionError("writer ran despite a valid checksummed checkpoint")

    monkeypatch.setattr(canonical_shadow, "run_shadow_part", should_not_run)
    second = canonical_history.run_historical_shadow(
        "2026-04",
        0,
        root,
        zip_override=zip_path,
        sample_size=10,
    )
    assert second.reused is True
    assert second.manifest == manifest


def test_downloads_from_ia_url_with_mock_transport(tmp_path):
    payload = _zip_bytes([_row()])
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(
            200,
            content=payload,
            headers={"content-length": str(len(payload))},
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = canonical_history.run_historical_shadow(
            "2026-04",
            2,
            tmp_path / "run",
            client=client,
            sample_size=1,
        )

    assert result.reused is False
    assert seen == ["https://archive.org/download/ficha-2026-04/raw/Estabelecimentos2.zip"]
    assert result.manifest["source"]["acquisition"] == "downloaded"


def test_tampered_output_invalidates_resume_but_reuses_cached_zip(tmp_path, monkeypatch):
    zip_path = tmp_path / "fixture.zip"
    root = tmp_path / "run"
    _write_zip(zip_path, [_row()])
    with httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=zip_path.read_bytes()))
    ) as client:
        first = canonical_history.run_historical_shadow("2026-04", 0, root, client=client)
    first.output_path.write_bytes(b"tampered")

    calls = 0
    original = canonical_shadow.run_shadow_part

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(canonical_shadow, "run_shadow_part", counted)
    with httpx.Client(
        transport=httpx.MockTransport(lambda _: pytest.fail("unexpected download"))
    ) as client:
        second = canonical_history.run_historical_shadow("2026-04", 0, root, client=client)

    assert calls == 1
    assert second.reused is False
    assert second.manifest["source"]["acquisition"] == "local-cache"
    assert second.output_path.read_bytes() != b"tampered"


def test_multiple_zip_members_fail_with_durable_history_evidence(tmp_path):
    zip_path = tmp_path / "fixture.zip"
    root = tmp_path / "run"
    _write_zip(zip_path, [_row()], extra_file=True)

    with pytest.raises(RuntimeError, match="expected exactly one extracted CSV"):
        canonical_history.run_historical_shadow(
            "2026-04",
            0,
            root,
            zip_override=zip_path,
        )

    failure_path = root / "evidence" / "part-0.history.failure.json"
    failure = json.loads(failure_path.read_text())
    assert failure["status"] == "failed"
    assert failure["source"]["name"] == "Estabelecimentos0.zip"
    assert len(failure["source"]["zip"]["sha256"]) == 64
    assert "expected exactly one" in failure["error"]


def test_sample_size_or_code_change_invalidates_resume(tmp_path, monkeypatch):
    zip_path = tmp_path / "fixture.zip"
    root = tmp_path / "run"
    _write_zip(zip_path, [_row()])
    canonical_history.run_historical_shadow(
        "2026-04",
        0,
        root,
        zip_override=zip_path,
        sample_size=1,
    )

    calls = 0
    original = canonical_shadow.run_shadow_part

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(canonical_shadow, "run_shadow_part", counted)
    changed_sample = canonical_history.run_historical_shadow(
        "2026-04",
        0,
        root,
        sample_size=0,
        zip_override=zip_path,
    )
    assert changed_sample.reused is False
    assert calls == 1

    original_fingerprints = canonical_history._code_fingerprints  # noqa: SLF001
    monkeypatch.setattr(
        canonical_history,
        "_code_fingerprints",
        lambda: {**original_fingerprints(), "canonical_history": "changed"},
    )
    changed_code = canonical_history.run_historical_shadow(
        "2026-04",
        0,
        root,
        sample_size=0,
        zip_override=zip_path,
    )
    assert changed_code.reused is False
    assert calls == 2


def test_admission_mode_is_part_of_checkpoint_identity(tmp_path):
    zip_path = tmp_path / "fixture.zip"
    root = tmp_path / "run"
    _write_zip(zip_path, [_row()])
    first = canonical_history.run_historical_shadow("2026-04", 0, root, zip_override=zip_path)
    second = canonical_history.run_historical_shadow(
        "2026-04", 0, root, zip_override=zip_path, admission_mode="b"
    )
    assert not second.reused
    assert second.manifest["source"]["csv"]["sha256"] == first.manifest["source"]["csv"]["sha256"]
    assert second.manifest["code"]["zip_admission_mode"] == "b"
    assert len(second.manifest["code"]["zip_admission"]) == 64
    assert len(second.manifest["code"]["raw_preflight"]) == 64
    third = canonical_history.run_historical_shadow(
        "2026-04", 0, root, zip_override=zip_path, admission_mode="b"
    )
    assert third.reused
    fourth = canonical_history.run_historical_shadow("2026-04", 0, root, zip_override=zip_path)
    assert not fourth.reused
    assert "zip_admission_mode" not in fourth.manifest["code"]


def test_b_checkpoint_rebuilds_when_admission_runtime_changes(tmp_path):
    zip_path = tmp_path / "fixture.zip"
    root = tmp_path / "run"
    _write_zip(zip_path, [_row()])

    first = canonical_history.run_historical_shadow(
        "2026-04", 0, root, zip_override=zip_path, admission_mode="b"
    )
    runtime = first.manifest["code"]["zip_admission_runtime"]
    assert runtime
    stale = json.loads(first.manifest_path.read_text())
    stale["code"]["zip_admission_runtime"] = "previous-runtime"
    first.manifest_path.write_text(json.dumps(stale))

    rebuilt = canonical_history.run_historical_shadow(
        "2026-04", 0, root, zip_override=zip_path, admission_mode="b"
    )
    assert rebuilt.reused is False
    assert rebuilt.manifest["code"]["zip_admission_runtime"] == runtime
    assert rebuilt.manifest["source"]["zip"]["sha256"] == first.manifest["source"]["zip"]["sha256"]
    reused = canonical_history.run_historical_shadow(
        "2026-04", 0, root, zip_override=zip_path, admission_mode="b"
    )
    assert reused.reused is True


def test_changed_override_invalidates_checkpoint(tmp_path):
    first_zip = tmp_path / "first.zip"
    second_zip = tmp_path / "second.zip"
    root = tmp_path / "run"
    _write_zip(first_zip, [_row(nome_fantasia="First")])
    _write_zip(second_zip, [_row(nome_fantasia="Second")])
    first = canonical_history.run_historical_shadow("2026-04", 0, root, zip_override=first_zip)
    second = canonical_history.run_historical_shadow("2026-04", 0, root, zip_override=second_zip)
    assert not second.reused
    expected_zip = hashlib.sha256(second_zip.read_bytes()).hexdigest()
    assert second.manifest["source"]["zip"]["sha256"] == expected_zip
    assert second.manifest["source"]["csv"]["sha256"] != first.manifest["source"]["csv"]["sha256"]
    with zipfile.ZipFile(second_zip) as archive:
        expected_csv = archive.read(archive.namelist()[0])
    assert second.manifest["source"]["csv"]["sha256"] == hashlib.sha256(expected_csv).hexdigest()


@pytest.mark.parametrize("force", [False, True])
@pytest.mark.parametrize("missing", [False, True])
def test_bad_override_does_not_reuse_or_poison_valid_cache(tmp_path, force, missing):
    valid = tmp_path / "valid.zip"
    bad = tmp_path / "bad.zip"
    root = tmp_path / "run"
    _write_zip(valid, [_row()])
    first = canonical_history.run_historical_shadow("2026-04", 0, root, zip_override=valid)
    cached = Path(first.manifest["source"]["zip"]["path"])
    if not missing:
        bad.write_bytes(b"not a ZIP")
    error = FileNotFoundError if missing else RuntimeError
    with pytest.raises(error):
        canonical_history.run_historical_shadow("2026-04", 0, root, zip_override=bad, force=force)
    assert cached.read_bytes() == valid.read_bytes()
    assert json.loads(first.manifest_path.read_text()) == first.manifest


@pytest.mark.parametrize("force", [False, True])
def test_same_root_different_months_use_distinct_raw_cache(tmp_path, force):
    root = tmp_path / "run"
    payloads = {
        "2026-04": _zip_bytes([_row(nome_fantasia="April")]),
        "2026-05": _zip_bytes([_row(nome_fantasia="May")]),
    }
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        month = str(request.url).split("/ficha-")[1].split("/")[0]
        seen.append((month, request.headers.get("range")))
        payload = payloads[month]
        return httpx.Response(200, content=payload, headers={"content-length": str(len(payload))})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        first = canonical_history.run_historical_shadow("2026-04", 0, root, client=client)
        second = canonical_history.run_historical_shadow(
            "2026-05", 0, root, force=force, client=client
        )
        same = canonical_history.run_historical_shadow("2026-05", 0, root, client=client)
        back = canonical_history.run_historical_shadow("2026-04", 0, root, client=client)

    assert seen == [("2026-04", None), ("2026-05", None)]
    assert not second.reused
    assert same.reused
    assert not back.reused
    assert second.manifest["source"]["acquisition"] == "downloaded"
    assert back.manifest["source"]["acquisition"] == "local-cache"
    for result, month in ((first, "2026-04"), (second, "2026-05"), (back, "2026-04")):
        source = result.manifest["source"]
        assert result.manifest["month"] == month
        assert source["zip"]["sha256"] == hashlib.sha256(payloads[month]).hexdigest()
        assert Path(source["zip"]["path"]).read_bytes() == payloads[month]
        with zipfile.ZipFile(io.BytesIO(payloads[month])) as archive:
            csv_bytes = archive.read(archive.namelist()[0])
        assert source["csv"]["sha256"] == hashlib.sha256(csv_bytes).hexdigest()


@pytest.mark.parametrize(
    ("name", "kind"),
    [
        ("Estabelecimentos0.zip", "estabelecimentos"),
        ("Empresas0.zip", "empresas"),
        ("Simples.zip", "simples"),
    ],
)
def test_shared_raw_cache_does_not_resume_partial_from_another_url(tmp_path, name, kind):
    raw = tmp_path / "raw"
    a = RemoteFile(name=name, url=f"https://example.test/2026-04/{name}", kind=kind)
    b = RemoteFile(name=name, url=f"https://example.test/2026-05/{name}", kind=kind)
    a_dir = canonical_history._raw_cache_dir(raw, a)  # noqa: SLF001
    a_dir.mkdir(parents=True)
    (a_dir / name).write_bytes(b"partial from April")
    # A legacy flat ZIP cannot prove the source URL either.
    (raw / name).write_bytes(_zip_bytes([_row(nome_fantasia="Legacy")]))
    payload = _zip_bytes([_row(nome_fantasia="May")])
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((str(request.url), request.headers.get("range")))
        return httpx.Response(200, content=payload, headers={"content-length": str(len(payload))})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        target, acquisition = canonical_history._ensure_zip(  # noqa: SLF001
            b, raw, zip_override=None, client=client
        )
    assert seen == [(b.url, None)]
    assert acquisition == "downloaded"
    assert target.read_bytes() == payload
    assert (a_dir / name).read_bytes() == b"partial from April"
    assert target != raw / name


@pytest.mark.parametrize("force", [False, True])
@pytest.mark.parametrize("defect", ["crc", "extra-member"])
def test_b_rejected_staged_override_preserves_prior_cache(tmp_path, monkeypatch, force, defect):
    valid = tmp_path / "valid.zip"
    other = tmp_path / "other.zip"
    bad = tmp_path / "bad.zip"
    root = tmp_path / "run"
    _write_zip(valid, [_row(nome_fantasia="A")])
    _write_zip(other, [_row(nome_fantasia="B")])
    first = canonical_history.run_historical_shadow(
        "2026-04", 0, root, zip_override=valid, admission_mode="b"
    )
    cached = Path(first.manifest["source"]["zip"]["path"])
    evidence = {
        p: p.read_bytes()
        for p in (first.output_path, first.quality_path, first.metrics_path, first.manifest_path)
    }
    if defect == "extra-member":
        _write_zip(bad, [_row(nome_fantasia="B")], extra_file=True)
        expected_error = "expected exactly one extracted CSV"
    else:
        with zipfile.ZipFile(other) as archive:
            name = archive.namelist()[0]
            csv_bytes = archive.read(name)
        with zipfile.ZipFile(bad, "w", compression=zipfile.ZIP_STORED) as archive:
            archive.writestr(name, csv_bytes)
        raw = bytearray(bad.read_bytes())
        name_len, extra_len = struct.unpack_from("<HH", raw, 26)
        raw[30 + name_len + extra_len] ^= 1
        bad.write_bytes(raw)
        expected_error = "CRC failed"
    assert zipfile.is_zipfile(bad)
    calls = 0
    extract = zip_admission.extract_admitted_zip

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return extract(*args, **kwargs)

    monkeypatch.setattr(zip_admission, "extract_admitted_zip", counted)
    with pytest.raises(RuntimeError, match=expected_error):
        canonical_history.run_historical_shadow(
            "2026-04", 0, root, zip_override=bad, admission_mode="b", force=force
        )
    assert calls == 1
    assert cached.read_bytes() == valid.read_bytes()
    for path, original in evidence.items():
        assert path.read_bytes() == original
    failure = json.loads((root / "evidence" / "part-0.history.failure.json").read_text())
    assert failure["source"]["attempted_override"] == {
        "bytes": bad.stat().st_size,
        "sha256": hashlib.sha256(bad.read_bytes()).hexdigest(),
    }
    assert not list((root / "raw").rglob("*.tmp"))
    again = canonical_history.run_historical_shadow(
        "2026-04", 0, root, zip_override=valid, admission_mode="b"
    )
    assert again.reused
    assert calls == 1
    second = canonical_history.run_historical_shadow(
        "2026-04", 0, root, zip_override=other, admission_mode="b"
    )
    assert not second.reused
    assert calls == 2
    expected_sha = hashlib.sha256(other.read_bytes()).hexdigest()
    assert second.manifest["source"]["zip"]["sha256"] == expected_sha


@pytest.mark.parametrize("cold", [False, True])
@pytest.mark.parametrize("force", [False, True])
def test_override_never_supplies_remote_history(tmp_path, cold, force):
    root = tmp_path / "run"
    payload = _zip_bytes([_row(nome_fantasia="Remote")])
    override = tmp_path / "override.zip"
    _write_zip(override, [_row(nome_fantasia="Explicit")])
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(200, content=payload)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        if not cold:
            initial = canonical_history.run_historical_shadow("2026-04", 0, root, client=client)
            assert initial.manifest["source"]["acquisition"] == "downloaded"
        explicit = canonical_history.run_historical_shadow(
            "2026-04", 0, root, zip_override=override, client=client
        )
        remote = canonical_history.run_historical_shadow(
            "2026-04", 0, root, force=force, client=client
        )
        same = canonical_history.run_historical_shadow("2026-04", 0, root, client=client)

    assert seen == [canonical_history.estabelecimento_remote("2026-04", 0).url]
    assert not explicit.reused
    assert not remote.reused
    assert same.reused
    source = remote.manifest["source"]
    assert source["acquisition"] == ("downloaded" if cold else "local-cache")
    assert source["zip"]["sha256"] == hashlib.sha256(payload).hexdigest()
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        csv_bytes = archive.read(archive.namelist()[0])
    assert source["csv"]["sha256"] == hashlib.sha256(csv_bytes).hexdigest()
    explicit_path = Path(explicit.manifest["source"]["zip"]["path"])
    assert explicit_path != Path(source["zip"]["path"])
    assert explicit_path.read_bytes() == override.read_bytes()
    assert Path(source["zip"]["path"]).read_bytes() == payload
