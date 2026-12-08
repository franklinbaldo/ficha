"""Replay the #481 physical witnesses against raw admission and offline B.

Synthetic ZIPs only. No production route is selected by these tests.
"""

import struct
import zipfile
from pathlib import Path

import pytest

from ficha_etl.raw_preflight import _raw_zip_crc_and_budget
from ficha_etl.zip_admission import AdmissionBudget, extract_admitted_zip


def _alter_member_deflate(path: Path, replacement: bytes) -> None:
    """Replace exactly the compressed payload, correcting ZIP size/offset fields."""
    with zipfile.ZipFile(path) as archive:
        member = archive.infolist()[0]
        old_central_start = archive.start_dir

    raw = bytearray(path.read_bytes())
    local = struct.unpack_from("<IHHHHHIIIHH", raw, member.header_offset)
    if local[0] != 0x04034B50 or member.compress_type != zipfile.ZIP_DEFLATED:
        raise AssertionError("expected ordinary DEFLATE local header")
    data_start = member.header_offset + 30 + local[-2] + local[-1]
    raw[data_start : data_start + member.compress_size] = replacement
    new_central_start = old_central_start + len(replacement) - member.compress_size
    if raw[new_central_start : new_central_start + 4] != b"PK\x01\x02":
        raise AssertionError("central directory lost")

    # Local compressed_size; central compressed_size; EOCD central offset.
    struct.pack_into("<I", raw, member.header_offset + 18, len(replacement))
    struct.pack_into("<I", raw, new_central_start + 20, len(replacement))
    end_record = raw.rfind(b"PK\x05\x06")
    if end_record < 0:
        raise AssertionError("missing EOCD")
    struct.pack_into("<I", raw, end_record + 16, new_central_start)
    path.write_bytes(raw)


def _insert_unclaimed_stored_bytes(path: Path, extra: bytes) -> None:
    """Insert bytes before central directory without extending declared member."""
    with zipfile.ZipFile(path) as archive:
        central_start = archive.start_dir
    raw = bytearray(path.read_bytes())
    raw[central_start:central_start] = extra
    end_record = raw.rfind(b"PK\x05\x06")
    if end_record < 0:
        raise AssertionError("missing EOCD")
    struct.pack_into("<I", raw, end_record + 16, central_start + len(extra))
    path.write_bytes(raw)


def _require_equal(actual, expected):
    if actual != expected:
        raise AssertionError(f"expected {expected!r}, got {actual!r}")


@pytest.mark.parametrize("payload", [b"", b"1;2\n"], ids=["empty", "nonempty"])
@pytest.mark.parametrize(
    ("kind", "message"),
    [
        ("stored_clean", None),
        ("deflate_clean", None),
        ("stored_gap", "unclaimed ZIP payload bytes"),
        ("deflate_truncated", "truncated ZIP deflate stream"),
        ("deflate_trailing", "trailing ZIP deflate bytes"),
    ],
)
def test_framing_witnesses_raw_and_b(tmp_path, payload, kind, message):
    source = tmp_path / "fixture.zip"
    name = "DATA.ESTABELE" if payload else "empty.CSV"
    member = zipfile.ZipInfo(name)
    member.create_system = 3
    member.compress_type = zipfile.ZIP_STORED if kind.startswith("stored") else zipfile.ZIP_DEFLATED
    with zipfile.ZipFile(source, "w") as archive:
        archive.writestr(member, payload)
    if kind == "stored_gap":
        _insert_unclaimed_stored_bytes(source, b"JUNK")
    elif kind in {"deflate_truncated", "deflate_trailing"}:
        with zipfile.ZipFile(source) as archive:
            entry = archive.infolist()[0]
        raw = source.read_bytes()
        local = struct.unpack_from("<IHHHHHIIIHH", raw, entry.header_offset)
        offset = entry.header_offset + 30 + local[-2] + local[-1]
        compressed = raw[offset : offset + entry.compress_size]
        replacement = compressed[:-1] if kind == "deflate_truncated" else compressed + b"JUNK"
        _alter_member_deflate(source, replacement)

    # The permissive reader accepts these exact bytes even for the negatives.
    with zipfile.ZipFile(source) as archive:
        _require_equal(archive.testzip(), None)
        _require_equal(archive.read(name), payload)
    _check_both(source, tmp_path, {name: payload}, len(payload), 1, message)


@pytest.mark.parametrize("damaged", [False, True], ids=["aux-clean", "aux-crc"])
def test_ignored_directory_crc_raw_and_b(tmp_path, damaged):
    source = tmp_path / "fixture.zip"
    payload = b"1;2\n"
    with zipfile.ZipFile(source, "w") as archive:
        for name, data in (("aux/", b"aux"), ("DATA.ESTABELE", payload)):
            member = zipfile.ZipInfo(name)
            member.create_system = 3
            archive.writestr(member, data)
    if damaged:
        with zipfile.ZipFile(source) as archive:
            offset = archive.infolist()[0].header_offset
        raw = bytearray(source.read_bytes())
        local = struct.unpack_from("<IHHHHHIIIHH", raw, offset)
        raw[offset + 30 + local[-2] + local[-1]] ^= 1
        source.write_bytes(raw)
    with zipfile.ZipFile(source) as archive:
        _require_equal(archive.testzip(), "aux/" if damaged else None)
        _require_equal(archive.read("DATA.ESTABELE"), payload)
    message = "ZIP CRC failed" if damaged else None
    _check_both(source, tmp_path, {"DATA.ESTABELE": payload}, 7, 2, message)


def _check_both(source, root, expected_files, expanded, members, message):
    frozen = source.read_bytes()
    budget = AdmissionBudget(expanded=17, members=3)
    dest = root / "admitted"
    if message is not None:
        with pytest.raises(RuntimeError, match=message):
            _raw_zip_crc_and_budget(source, expanded=17, members=3)
        with pytest.raises(RuntimeError, match=message):
            extract_admitted_zip(source, dest, budget=budget)
        _require_equal((budget.expanded, budget.members), (17, 3))
        _require_equal(sorted(root.iterdir()), [source])
    else:
        totals = (17 + expanded, 3 + members)
        _require_equal(_raw_zip_crc_and_budget(source, expanded=17, members=3), totals)
        paths = extract_admitted_zip(source, dest, budget=budget)
        _require_equal(paths, [dest / name for name in expected_files])
        _require_equal({p.name: p.read_bytes() for p in dest.iterdir()}, expected_files)
        _require_equal((budget.expanded, budget.members), totals)
        _require_equal(sorted(root.iterdir()), sorted([source, dest]))
    _require_equal(source.read_bytes(), frozen)
