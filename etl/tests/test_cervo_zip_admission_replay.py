"""Replay the 76 frozen #499 configurations through the actual A/raw/B routes.

Source: #499@674f253ffad7d626e119b7bc85eecbee16843493.
No additional fixture combinations; the 12 matching/split fixtures use a fixed
timestamp. This characterizes the pilot, not the final semantic name policy.
"""

from __future__ import annotations

import hashlib
import io
import struct
import zipfile
import zlib
from itertools import product

import pytest

from ficha_etl import raw_preflight, transform
from ficha_etl.zip_admission import AdmissionBudget as _PilotBudget
from ficha_etl.zip_admission import extract_admitted_zip as _extract_b

_NAME = "K3241.K03200Y2.D60808.EMPRECSV"
_PAYLOAD = b"1;2\n"


class _NonSeekable(io.BytesIO):
    def seek(self, *_args, **_kwargs):
        raise OSError("force bit-3 ZIP descriptor")


def _make_zip(method: int, bit3: bool, alias: str, *, change_local: bool) -> bytes:
    """Central raw name remains A, Unicode Path advertises B; local is A/B."""
    original = _NAME.encode("ascii")
    alternative = alias.encode("ascii")
    if len(original) != len(alternative):
        raise ValueError("alias must preserve name width for precise local mutation")
    sink = _NonSeekable() if bit3 else io.BytesIO()
    with zipfile.ZipFile(sink, "w", compression=method) as archive:
        member = zipfile.ZipInfo(_NAME)
        member.compress_type = method
        archive.writestr(member, _PAYLOAD)
    raw = bytearray(sink.getvalue())
    name_len, extra_len = struct.unpack_from("<HH", raw, 26)
    if name_len != len(original) or extra_len:
        raise RuntimeError("unexpected local filename/extra layout")
    if change_local:
        raw[30 : 30 + len(original)] = alternative
    central = raw.find(b"PK\x01\x02")
    eocd = raw.rfind(b"PK\x05\x06")
    if central <= 0 or eocd <= central:
        raise RuntimeError("cannot locate ZIP directory")
    central_name_len, central_extra_len, comment_len = struct.unpack_from("<HHH", raw, central + 28)
    if central_name_len != len(original) or central_extra_len or comment_len:
        raise RuntimeError("unexpected central filename/extra layout")
    value = b"\x01" + struct.pack("<I", zlib.crc32(original)) + alternative
    field = struct.pack("<HH", 0x7075, len(value)) + value
    insertion = central + 46 + len(original)
    raw[insertion:insertion] = field
    struct.pack_into("<H", raw, central + 30, len(field))
    eocd += len(field)
    central_size = struct.unpack_from("<I", raw, eocd + 12)[0]
    struct.pack_into("<I", raw, eocd + 12, central_size + len(field))
    return bytes(raw)


def _unicode_field(name: str, alias: str | None, *, active: bool = True) -> bytes:
    if alias is None:
        return b""
    crc = zlib.crc32(name.encode("ascii")) ^ (0 if active else 1)
    value = b"\x01" + struct.pack("<I", crc) + alias.encode("utf-8")
    return struct.pack("<HH", 0x7075, len(value)) + value


def _paired_zip(
    method: int, bit3: bool, central_zip64: bool, local: bytes, central: bytes
) -> bytes:
    """Keep physical names equal, independently set each boundary's extras."""
    sink = _NonSeekable() if bit3 else io.BytesIO()
    member = zipfile.ZipInfo(_NAME, date_time=(1980, 1, 1, 0, 0, 0))
    member.compress_type = method
    member.extra = local
    with zipfile.ZipFile(sink, "w") as archive:
        archive.writestr(member, _PAYLOAD)
    raw = bytearray(sink.getvalue())
    start = raw.find(b"PK\x01\x02")
    eocd = raw.rfind(b"PK\x05\x06")
    name_len, extra_len, comment_len = struct.unpack_from("<HHH", raw, start + 28)
    if extra_len != len(local) or comment_len or name_len != len(_NAME):
        raise AssertionError("unexpected central layout")
    if central_zip64:
        compressed, uncompressed = struct.unpack_from("<II", raw, start + 20)
        central = struct.pack("<HHQQ", 1, 16, uncompressed, compressed) + central
        struct.pack_into("<II", raw, start + 20, 0xFFFFFFFF, 0xFFFFFFFF)
        struct.pack_into("<H", raw, start + 6, 45)
    offset = start + 46 + name_len
    raw[offset : offset + extra_len] = central
    struct.pack_into("<H", raw, start + 30, len(central))
    delta = len(central) - extra_len
    eocd += delta
    size = struct.unpack_from("<I", raw, eocd + 12)[0]
    struct.pack_into("<I", raw, eocd + 12, size + delta)
    return bytes(raw)


_B = "renamed.CSV"
_C = "other.CSV"
_D = "renamed/"


_PAIRS = (
    ("same", _NAME, _NAME, True, True),
    ("both-b", _B, _B, True, True),
    ("local-b", _B, None, True, True),
    ("central-b", None, _B, True, True),
    ("different", _C, _B, True, True),
    ("inactive-central", _B, _B, True, False),
    ("inactive-local", _B, _B, False, True),
    ("class-flip", _D, _D, True, True),
)
_METHODS = ((zipfile.ZIP_STORED, "stored"), (zipfile.ZIP_DEFLATED, "deflated"))


def _alias_selected():
    alias = "Z" * len(_NAME)
    raw = _make_zip(zipfile.ZIP_STORED, False, alias, change_local=False)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        info = archive.infolist()[0]
        if info.orig_filename != _NAME or info.filename not in (_NAME, alias):
            raise AssertionError("unexpected ZIP Unicode Path interpretation")
        return info.filename == alias


_ALIAS_SELECTED = _alias_selected()


class _KnownRawSplitAcceptance(Exception):
    """Only the exact known raw-route defect may be classified XFAIL."""


def _cases():
    for (method, method_id), bit3 in product(_METHODS, (False, True)):
        framing = f"{method_id}-{'descriptor' if bit3 else 'no-descriptor'}"
        yield pytest.param("matching", method, bit3, False, None, id=f"matching-{framing}")
        for kind in ("benign", "traversal"):
            yield pytest.param(
                "split",
                method,
                bit3,
                False,
                kind,
                id=f"split-{kind}-{framing}",
                marks=pytest.mark.xfail(
                    _ALIAS_SELECTED,
                    strict=True,
                    raises=_KnownRawSplitAcceptance,
                    reason="#477: raw accepts physically split name on alias-aware runtime",
                ),
            )
        for central_zip64, pair in product((False, True), _PAIRS):
            profile = "central-zip64" if central_zip64 else "classic"
            yield pytest.param(
                "paired",
                method,
                bit3,
                central_zip64,
                pair,
                id=f"{pair[0]}-{framing}-{profile}",
            )


_CASES = tuple(_cases())
if len(_CASES) != 76:
    raise AssertionError("frozen #499 corpus changed")


@pytest.mark.parametrize("kind,method,bit3,central_zip64,detail", _CASES)
def test_frozen_unicode_corpus_routes(tmp_path, kind, method, bit3, central_zip64, detail):
    if kind == "matching":
        raw = _make_zip(method, bit3, _NAME, change_local=False)
        effective = _NAME
    elif kind == "split":
        alias = "Z" * len(_NAME) if detail == "benign" else "../" + "X" * (len(_NAME) - 3)
        raw = _make_zip(method, bit3, alias, change_local=True)
        effective = alias if _ALIAS_SELECTED else _NAME
    else:
        _, local_alias, central_alias, local_active, central_active = detail
        raw = _paired_zip(
            method,
            bit3,
            central_zip64,
            _unicode_field(_NAME, local_alias, active=local_active),
            _unicode_field(_NAME, central_alias, active=central_active),
        )
        effective = (
            central_alias
            if _ALIAS_SELECTED and central_active and central_alias is not None
            else _NAME
        )
    source = tmp_path / "source.zip"
    source.write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    print(f"ZIP fixture SHA256: {digest}")
    a = tmp_path / "a"
    b = tmp_path / "b"

    with zipfile.ZipFile(source) as archive:
        info = archive.infolist()[0]
        assert (info.orig_filename, info.filename) == (_NAME, effective)

    # A is the real current transform extractor, not a projected result.
    if kind == "split":
        with pytest.raises(zipfile.BadZipFile, match="differ"):
            transform.extract_zip(source, a)
        assert a.is_dir() and list(a.iterdir()) == []
    elif effective.endswith("/"):
        assert transform.extract_zip(source, a) == []
        assert a.is_dir() and list(a.iterdir()) == []
    else:
        assert transform.extract_zip(source, a) == [a / effective]
        assert (a / effective).read_bytes() == _PAYLOAD
        assert list(a.iterdir()) == [a / effective]
    assert source.read_bytes() == raw

    # B must not publish a path or advance its cumulative budget on rejection.
    budget = _PilotBudget(expanded=11, members=2)
    if effective == _NAME and kind != "split":
        assert _extract_b(source, b, budget=budget) == [b / _NAME]
        assert (b / _NAME).read_bytes() == _PAYLOAD
        assert list(b.iterdir()) == [b / _NAME]
        assert (budget.expanded, budget.members) == (11 + len(_PAYLOAD), 3)
    else:
        if effective != _NAME and not effective.endswith("/"):
            with pytest.raises(ValueError, match="outside pilot fixture domain"):
                _extract_b(source, b, budget=budget)
        else:
            with pytest.raises(RuntimeError, match="name mismatch|name disagreement"):
                _extract_b(source, b, budget=budget)
        assert not b.exists()
        assert (budget.expanded, budget.members) == (11, 2)
    assert source.read_bytes() == raw
    assert {p.name for p in tmp_path.iterdir()} == (
        {"source.zip", "a", "b"} if b.exists() else {"source.zip", "a"}
    )

    # Current raw route still conflates effective aliases and physical names.
    # For split names the sole expected XFAIL is the precise known defect.
    # No generic assertion or earlier A/B error is covered by that marker.
    if kind == "split":
        try:
            raw_preflight._raw_zip_crc_and_budget(source, expanded=11, members=2)
        except RuntimeError as exc:
            assert "name mismatch" in str(exc) or "name disagreement" in str(exc)
        else:
            assert source.read_bytes() == raw
            raise _KnownRawSplitAcceptance("raw accepted physically split central/local names")
    elif effective != _NAME:
        with pytest.raises(RuntimeError, match="name mismatch|name disagreement"):
            raw_preflight._raw_zip_crc_and_budget(source, expanded=11, members=2)
    else:
        assert raw_preflight._raw_zip_crc_and_budget(source, expanded=11, members=2) == (
            11 + len(_PAYLOAD),
            3,
        )
    assert source.read_bytes() == raw
