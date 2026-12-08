"""Offline A/B pilot: exercise the real opt-in callers with frozen fixtures."""

import hashlib
import json
import zipfile
from pathlib import Path

import duckdb
import pytest

from ficha_etl import canonical_history, fetcher, raw_preflight, transform, zip_admission
from ficha_etl.zip_admission import AdmissionBudget as _PilotBudget
from ficha_etl.zip_admission import extract_admitted_zip as _extract_b

from .test_canonical_history import _row, _write_zip
from .test_transform import (
    ESTABELECIMENTO_ROWS,
    _build_full_fixture_zips,
    _ZipDirFetcher,
    _zip_with_csv,
)


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _witness_extract(extract, expected, calls):
    def traced(zip_path, dest_dir):
        name = Path(zip_path).name
        calls.append(name)
        zip_sha, members = expected[name]
        assert _sha(zip_path) == zip_sha
        paths = extract(zip_path, dest_dir)
        assert paths == [dest_dir / name for name, _, _ in members]
        actual = [(p.name, p.stat().st_size, _sha(p)) for p in paths]
        assert actual == members
        return paths

    return traced


def _parquet_bag_equal(con, a, b):
    schema_a = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(a)]).fetchall()
    schema_b = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(b)]).fetchall()
    assert schema_a == schema_b
    for left, right in ((a, b), (b, a)):
        assert (
            con.execute(
                "SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)",
                [str(left), str(right)],
            ).fetchall()
            == []
        )


def test_monthly_real_transform_and_source_bag(tmp_path, monkeypatch):
    source = tmp_path / "zips"
    _build_full_fixture_zips(source)
    # Keep canonical parent names and distinct rows; exercise #116, including
    # identical internal filenames across independent ZIPs.
    for part in range(1, 10):
        row = list(ESTABELECIMENTO_ROWS[0])
        row[1] = f"{1000 + part:04}"
        row[15] = str(100 + part)
        _zip_with_csv(source / f"Estabelecimentos{part}.zip", "shared.csv", [tuple(row)])
    # Freeze identical bytes before both arms. Re-encode with fixed timestamp
    # and STORED to make fixture hashes independent of runtime zlib version.
    expected = {}
    for path in sorted(source.glob("*.zip")):
        with zipfile.ZipFile(path) as archive:
            entries = [(entry.filename, archive.read(entry)) for entry in archive.infolist()]
        with zipfile.ZipFile(path, "w") as archive:
            for name, data in entries:
                info = zipfile.ZipInfo(name)
                info.create_system = 3
                archive.writestr(info, data)
        members = [(name, len(data), hashlib.sha256(data).hexdigest()) for name, data in entries]
        expected[path.name] = (_sha(path), members)
    frozen = {name: zip_sha for name, (zip_sha, _) in expected.items()}
    assert len(frozen) == 37
    print("monthly fixture SHA256:", json.dumps(frozen, sort_keys=True))

    def run(root, admission_mode="a"):
        transform.transform_snapshot(
            "2026-04",
            cache_dir=root / "cache",
            output_dir=root / "output",
            chain=fetcher.ChainedFetcher(fetchers=[_ZipDirFetcher(source)]),
            skip_unimplemented=False,
            reject_empty_estabelecimentos=True,
            admission_mode=admission_mode,
        )

    def tree_sha(root):
        return {p.relative_to(root): _sha(p) for p in root.rglob("*") if p.is_file()}

    extract_a = transform.extract_zip
    calls_a = []
    monkeypatch.setattr(transform, "extract_zip", _witness_extract(extract_a, expected, calls_a))
    a_root = tmp_path / "a"
    run(a_root)
    assert sorted(calls_a) == sorted(frozen)
    assert {p.name: _sha(p) for p in source.glob("*.zip")} == frozen
    a_frozen = tree_sha(a_root)

    # The actual B caller owns one budget and a fresh extraction root per
    # attempt. Retry the same cache after partial admission; no extraction
    # monkeypatch selects B and no raw fixture is modified.
    b_root = tmp_path / "b"
    month_cache = b_root / "cache" / "2026-04"
    legacy = month_cache / "extracted" / "sentinel.txt"
    legacy.parent.mkdir(parents=True)
    legacy.write_bytes(b"previous extraction")
    monkeypatch.delenv("FICHA_DROP_ZIPS_AFTER_LOAD", raising=False)
    failed_calls = []
    failed_budgets = []

    def witness_b(calls, budgets):
        def traced(zip_path, dest_dir, *, budget):
            budgets.append(budget)
            return _witness_extract(
                lambda path, dest: _extract_b(path, dest, budget=budget),
                expected,
                calls,
            )(zip_path, dest_dir)

        return traced

    def forbidden_connect(*args, **kwargs):
        pytest.fail("DuckDB must not be opened after a failed admission")

    with monkeypatch.context() as scoped:
        scoped.setattr(raw_preflight, "_MAX_RAW_MEMBERS", 1)
        scoped.setattr(duckdb, "connect", forbidden_connect)
        scoped.setattr(
            zip_admission, "extract_admitted_zip", witness_b(failed_calls, failed_budgets)
        )
        with pytest.raises(RuntimeError, match="invalid ZIP member count"):
            run(b_root, "b")
    assert len(failed_calls) == 2
    assert failed_budgets[0] is failed_budgets[1]
    assert failed_budgets[0].members == 1
    assert not (b_root / "output").exists()
    assert not (b_root / "evidence" / "monthly-estabelecimento-source-bag.json").exists()
    assert (month_cache / "metrics" / "transform_metrics.json").is_file()
    assert list(month_cache.glob("extracted-b-*")) == []
    assert legacy.read_bytes() == b"previous extraction"
    assert tree_sha(a_root) == a_frozen

    calls_b = []
    budgets_b = []
    monkeypatch.setattr(zip_admission, "extract_admitted_zip", witness_b(calls_b, budgets_b))
    run(b_root, "b")
    assert sorted(calls_b) == sorted(frozen)
    budget_b = budgets_b[0]
    assert all(budget is budget_b for budget in budgets_b)
    assert budget_b is not failed_budgets[0]
    assert budget_b.members == 37
    assert budget_b.expanded == sum(
        size for _, entries in expected.values() for _, size, _ in entries
    )
    assert sorted(calls_a) == sorted(frozen)
    assert {p.name: _sha(p) for p in source.glob("*.zip")} == frozen
    assert tree_sha(a_root) == a_frozen
    assert list(month_cache.glob("extracted-b-*")) == []
    assert legacy.read_bytes() == b"previous extraction"

    a, b = (tmp_path / arm / "output" for arm in ("a", "b"))
    files = sorted(p.relative_to(a) for p in a.rglob("*.parquet"))
    required = {
        Path(name)
        for name in (
            "cnpjs.parquet",
            "cnpj_cnaes.parquet",
            "raizes.parquet",
            "socios.parquet",
            "cnpj_contatos.parquet",
            "enderecos.parquet",
        )
    }
    required.update(Path("lookups") / f"{kind}.parquet" for kind in transform._LOOKUP_KINDS)
    assert required <= set(files)
    assert files == sorted(p.relative_to(b) for p in b.rglob("*.parquet"))
    with duckdb.connect() as con:
        for relative in files:
            _parquet_bag_equal(con, a / relative, b / relative)
        for root in (a, b):
            rows = con.execute(
                "SELECT cnpj, numero FROM read_parquet(?)", [str(root / "enderecos.parquet")]
            ).fetchall()
            expected_rows = [("".join(row[:3]), row[15]) for row in ESTABELECIMENTO_ROWS]
            expected_rows.extend(
                (
                    ESTABELECIMENTO_ROWS[0][0] + f"{1000 + part:04}" + ESTABELECIMENTO_ROWS[0][2],
                    str(100 + part),
                )
                for part in range(1, 10)
            )
            assert sorted(rows) == sorted(expected_rows)
    assert json.loads((a / "lookups.json").read_text()) == json.loads(
        (b / "lookups.json").read_text()
    )
    receipts = [
        json.loads(
            (tmp_path / arm / "evidence" / "monthly-estabelecimento-source-bag.json").read_text()
        )
        for arm in ("a", "b")
    ]
    assert receipts[0] == receipts[1]
    assert receipts[0]["status"] == "ok"
    assert len(receipts[0]["parts"]) == 10


def test_historical_real_transform_fresh_roots(tmp_path, monkeypatch):
    source = tmp_path / "fixture.zip"
    _write_zip(source, [_row(nome_fantasia="Linha 1\nLinha 2")])
    with zipfile.ZipFile(source) as archive:
        entry = archive.infolist()[0]
        name = entry.filename
        payload = archive.read(entry)
    info = zipfile.ZipInfo(name)
    info.create_system = 3
    info.compress_type = zipfile.ZIP_DEFLATED
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr(info, payload)
    frozen = _sha(source)
    print("historical fixture SHA256:", frozen)
    outputs = []
    members = [(name, len(payload), hashlib.sha256(payload).hexdigest())]
    expected = {"Estabelecimentos0.zip": (frozen, members)}
    extract_a = transform.extract_zip
    calls_a = []
    calls_b = []

    def traced_b(path, dest):
        calls_b.append(path)
        assert _sha(path) == frozen
        paths = _extract_b(path, dest)
        assert paths == [dest / name]
        assert paths[0].read_bytes() == payload
        return paths

    monkeypatch.setattr(transform, "extract_zip", _witness_extract(extract_a, expected, calls_a))
    monkeypatch.setattr(zip_admission, "extract_admitted_zip", traced_b)
    for arm in ("a", "b"):
        result = canonical_history.run_historical_shadow(
            "2026-04",
            0,
            tmp_path / arm,
            zip_override=source,
            sample_size=10,
            admission_mode=arm,
        )
        assert result.reused is False
        assert result.manifest["source"]["acquisition"] == "local-override"
        assert result.manifest["source"]["name"] == "Estabelecimentos0.zip"
        if arm == "a":
            assert calls_b == []
            assert "zip_admission_mode" not in result.manifest["code"]
        else:
            assert len(calls_b) == 1
            assert calls_b[0].name.endswith(".tmp")
            assert not calls_b[0].exists()
            assert result.manifest["code"]["zip_admission_mode"] == "b"
        assert calls_a == ["Estabelecimentos0.zip"]
        assert result.manifest["source"]["zip"]["sha256"] == frozen
        assert result.manifest["source"]["csv"]["sha256"] == hashlib.sha256(payload).hexdigest()
        assert result.manifest["source"]["csv"]["bytes"] == len(payload)
        assert _sha(source) == frozen
        outputs.append(result.output_path)
    with duckdb.connect() as con:
        _parquet_bag_equal(con, *outputs)
        for output in outputs:
            rows = con.execute(
                "SELECT cnpj_basico, cnpj_ordem, cnpj_dv, nome_fantasia, "
                "_source_file, _source_snapshot FROM read_parquet(?)",
                [str(output)],
            ).fetchall()
            expected = (
                "00000001",
                "0001",
                "91",
                "Linha 1\nLinha 2",
                "Estabelecimentos0.zip",
                "2026-04",
            )
            assert rows == [expected]


def test_late_crc_leaves_no_admitted_paths(tmp_path):
    source = tmp_path / "fixture.zip"
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr("first.csv", b"first")
        archive.writestr("second.csv", b"x" * (2 * 1024 * 1024))
    with zipfile.ZipFile(source) as archive:
        member = archive.infolist()[1]
    data = bytearray(source.read_bytes())
    data[member.header_offset + 30 + len(member.filename) + member.file_size - 1] ^= 1
    source.write_bytes(data)
    with pytest.raises(RuntimeError, match="ZIP CRC failed"):
        _extract_b(source, tmp_path / "b")
    assert sorted(p.name for p in tmp_path.iterdir()) == [source.name]


@pytest.mark.parametrize("failure", ["short", "close"])
def test_operational_sink_failure_is_not_admitted(tmp_path, failure):
    source = tmp_path / "fixture.zip"
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr("data.csv", b"123")

    class BrokenSink:
        def write(self, chunk):
            return len(chunk) - (1 if failure == "short" else 0)

        def close(self):
            if failure == "close":
                raise OSError("close failed")

    with pytest.raises(OSError, match="short write|close failed"):
        _extract_b(source, tmp_path / "b", open_sink=lambda path: BrokenSink())
    assert sorted(p.name for p in tmp_path.iterdir()) == [source.name]


def test_member_sinks_close_before_next_and_never_suppress_crc(tmp_path):
    source = tmp_path / "fixture.zip"
    with zipfile.ZipFile(source, "w") as archive:
        for i in range(5):
            archive.writestr(f"{i}.csv", bytes([i]) * 100)
    active = 0
    peak = 0

    class Sink:
        def __init__(self, path):
            nonlocal active, peak
            self.handle = path.open("xb")
            active += 1
            peak = max(peak, active)

        def write(self, chunk):
            return self.handle.write(chunk)

        def close(self):
            nonlocal active
            self.handle.close()
            active -= 1

        def __exit__(self, exc_type, exc, tb):
            return True

    paths = _extract_b(source, tmp_path / "valid", open_sink=Sink)
    assert [p.read_bytes() for p in paths] == [bytes([i]) * 100 for i in range(5)]
    assert (active, peak) == (0, 1)
    with zipfile.ZipFile(source) as archive:
        member = archive.infolist()[-1]
    data = bytearray(source.read_bytes())
    data[member.header_offset + 30 + len(member.filename)] ^= 1
    source.write_bytes(data)
    with pytest.raises(RuntimeError, match="ZIP CRC failed"):
        _extract_b(source, tmp_path / "invalid", open_sink=Sink)
    assert (active, peak) == (0, 1)
    assert not (tmp_path / "invalid").exists()


@pytest.mark.parametrize("with_sink", [False, True])
def test_physical_budget_accumulates_across_archives(tmp_path, monkeypatch, with_sink):
    first = tmp_path / "first.zip"
    second = tmp_path / "second.zip"
    for path, data in ((first, b"abc"), (second, b"defg")):
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", data)

    def check(path, expanded, members):
        if not with_sink:
            return raw_preflight._raw_zip_crc_and_budget(path, expanded=expanded, members=members)
        with zipfile.ZipFile(path) as archive:
            return raw_preflight._check_zip_members(
                archive, expanded=expanded, members=members, sink_for=lambda _: lambda _: None
            )

    monkeypatch.setattr(raw_preflight, "_MAX_RAW_UNCOMPRESSED_BYTES", 7)
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_MEMBERS", 2)
    first_totals = check(first, 0, 0)
    assert first_totals == (3, 1)
    assert check(second, *first_totals) == (7, 2)

    monkeypatch.setattr(raw_preflight, "_MAX_RAW_UNCOMPRESSED_BYTES", 6)
    with pytest.raises(RuntimeError, match="global uncompressed limit"):
        check(second, *first_totals)

    monkeypatch.setattr(raw_preflight, "_MAX_RAW_UNCOMPRESSED_BYTES", 7)
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_MEMBERS", 1)
    with pytest.raises(RuntimeError, match="invalid ZIP member count"):
        check(second, *first_totals)


@pytest.mark.parametrize("failure", ["crc", "close"])
@pytest.mark.parametrize("keep_extracted", [False, True])
def test_historical_failed_admission_never_reaches_writer(
    tmp_path, monkeypatch, failure, keep_extracted
):
    """Exercise the real historical caller, not only the provisional sink."""
    source = tmp_path / "fixture.zip"
    _write_zip(source, [_row(nome_fantasia="admission witness")])
    with zipfile.ZipFile(source) as archive:
        entry = archive.infolist()[0]
        name, payload = entry.filename, archive.read(entry)
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr(zipfile.ZipInfo(name), payload)
    if failure == "crc":
        with zipfile.ZipFile(source) as archive:
            entry = archive.infolist()[0]
        data = bytearray(source.read_bytes())
        data[entry.header_offset + 30 + len(name.encode("ascii")) + len(payload) - 1] ^= 1
        source.write_bytes(data)
    frozen = _sha(source)

    class CloseFailure:
        def __init__(self, path):
            self.handle = path.open("xb")

        def write(self, chunk):
            return self.handle.write(chunk)

        def close(self):
            self.handle.close()
            raise OSError("historical sink close failed")

    budget = _PilotBudget(expanded=11, members=2)
    calls = []

    def extract(path, dest):
        calls.append(path)
        assert _sha(path) == frozen
        kwargs = {"open_sink": CloseFailure} if failure == "close" else {}
        return _extract_b(path, dest, budget=budget, **kwargs)

    def forbidden_writer(*args, **kwargs):
        pytest.fail("historical writer reached after rejected ZIP admission")

    monkeypatch.setattr(zip_admission, "extract_admitted_zip", extract)
    monkeypatch.setattr(canonical_history.canonical_shadow, "run_shadow_part", forbidden_writer)
    root = tmp_path / "attempt"
    error = RuntimeError if failure == "crc" else OSError
    message = "ZIP CRC failed" if failure == "crc" else "historical sink close failed"
    with pytest.raises(error, match=message):
        canonical_history.run_historical_shadow(
            "2026-04",
            0,
            root,
            zip_override=source,
            keep_extracted=keep_extracted,
            admission_mode="b",
        )

    paths = canonical_history._paths(root, 0)
    assert len(calls) == 1
    assert calls[0].name.endswith(".tmp")
    assert not calls[0].exists()
    assert (budget.expanded, budget.members) == (11, 2)
    assert not paths["extract_dir"].exists()
    for key in ("output", "quality", "metrics", "manifest"):
        assert not paths[key].exists()
    receipt = json.loads(paths["failure"].read_text(encoding="utf-8"))
    assert receipt["status"] == "failed"
    assert message in receipt["error"]
    assert receipt["source"]["attempted_override"] == {
        "bytes": source.stat().st_size,
        "sha256": frozen,
    }
    assert "zip" not in receipt["source"]
    assert "csv" not in receipt["source"]
    assert _sha(source) == frozen
    remote = canonical_history.estabelecimento_remote("2026-04", 0)
    raw_zip = (
        canonical_history._raw_cache_dir(paths["raw_dir"], remote, explicit_override=True)
        / remote.name
    )
    assert not raw_zip.exists()
