"""37/37 RFB preflight component with synthetic HTTP; no publication."""

from __future__ import annotations

import hashlib
import io
import os
import struct
import tempfile
import zipfile
import zlib
from collections import Counter
from pathlib import Path
from xml.etree import ElementTree

import httpx
import pytest

from ficha_etl import raw_preflight, upload
from ficha_etl.sources import canonical_inventory


def require_replay(report: Path, cases: list[tuple[str, str, str]]) -> None:
    expected = Counter((Path(file).stem, node, status) for file, node, status in cases)
    if not report.is_file():
        pytest.fail("optimized replay did not produce JUnit XML")
    observed = Counter()
    for case in ElementTree.parse(report).iter("testcase"):
        module = case.attrib.get("classname", "").rsplit(".", 1)[-1]
        name = case.attrib.get("name", "")
        skipped = case.find("skipped")
        status = "PASSED"
        if case.find("failure") is not None or case.find("error") is not None:
            status = "FAILED"
        elif skipped is not None:
            status = "XFAIL" if skipped.get("type") == "pytest.xfail" else "SKIPPED"
        observed[module, name, status] += 1
    if observed != expected:
        pytest.fail(f"optimized replay expected {expected!r}, got {observed!r}")


def _equal(actual, expected) -> None:
    # Explicit failure remains live in python -O, unlike bare assert.
    if actual != expected:
        raise AssertionError(f"expected {expected!r}, got {actual!r}")


def _source_zip(number: int) -> bytes:
    payload = f"DATA-{number:02d}".encode()
    memory = io.BytesIO()
    with zipfile.ZipFile(memory, "w", compression=zipfile.ZIP_STORED) as archive:
        archive.writestr(f"source-{number:02d}.csv", payload)
    return memory.getvalue()


def _offline(
    monkeypatch,
    *,
    bad_crc=False,
    status_37=None,
    bad_length=False,
    redirect_37=None,
    source_37=None,
    content_range_37=None,
    length_text_37=None,
):
    monkeypatch.setenv("FICHA_RFB_BASE_URL", "https://rfb.example")
    specs = canonical_inventory()
    _equal(len(specs), 37)
    streams = [_source_zip(i) for i in range(37)]
    if source_37 is not None:
        streams[-1] = source_37
    if bad_crc:
        source = bytearray(streams[-1])
        offset = source.index(b"DATA-36")
        source[offset] ^= 1  # same byte length and ZIP directory, invalid CRC
        streams[-1] = bytes(source)
    seen: dict[str, object] = {"gets": [], "puts": [], "received": [], "staged": []}
    names = {spec.name: i for i, spec in enumerate(specs)}

    def respond(request: httpx.Request):
        name = request.url.path.rsplit("/", 1)[-1]
        index = names[name]
        _equal(request.method, "GET")
        _equal(str(request.url), f"https://rfb.example/public.php/webdav/2026-07/{name}")
        _equal(request.headers.get("Accept-Encoding"), "identity")
        _equal(name, specs[len(seen["gets"])].name)
        seen["gets"].append(name)
        if index == 36 and redirect_37 is not None and len(seen["gets"]) == 37:
            return httpx.Response(302, headers={"Location": redirect_37}, request=request)
        if index == 36 and status_37 is not None:
            return httpx.Response(status_37, request=request)
        source = streams[index]
        length = len(source) + (1 if bad_length and index == 36 else 0)
        headers = {"Content-Length": str(length)}
        if index == 36:
            if content_range_37 is not None:
                headers["Content-Range"] = content_range_37
            if length_text_37 is not None:
                headers["Content-Length"] = length_text_37
        return httpx.Response(
            200,
            headers=headers,
            stream=httpx.ByteStream(source),
            request=request,
        )

    seen["transport"] = httpx.MockTransport(respond)

    def forbid(*args, **kwargs):
        pytest.fail("preflight crossed the publication boundary")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", forbid)
    monkeypatch.setattr(upload.upstream, "discover_token", forbid)
    monkeypatch.setattr(upload, "_existing_raw_files_on_ia", forbid)
    monkeypatch.setattr(upload, "_ia_s3_put", forbid)
    return seen, streams


def _run(tmp_path: Path, seen, *, specs=None):
    # Exercise the real parser, not the now-inaccessible historical streamer.
    # This owns scratch cleanup; it does not certify a sealed inode or PUT.
    if specs is None:
        specs = list(canonical_inventory())
    with tempfile.TemporaryDirectory(dir=tmp_path) as scratch:
        staged = raw_preflight.stage_all(
            specs,
            "2026-07",
            "fake-token",
            Path(scratch),
            synthetic_transport=seen["transport"],
        )
        _equal(len(seen["gets"]), 37)
        for name, (path, size, digest) in staged.items():
            data = path.read_bytes()
            _equal(len(data), size)
            _equal(hashlib.sha256(data).hexdigest(), digest)
            seen["staged"].append(name)
            seen["received"].append(data)


def test_preflight_admits_exact_37_before_any_put(monkeypatch, tmp_path):
    seen, sources = _offline(monkeypatch)
    _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(seen["staged"], [s.name for s in canonical_inventory()])
    _equal(seen["puts"], [])
    _equal(seen["received"], sources)
    _equal(list(tmp_path.iterdir()), [])


@pytest.mark.skipif(os.name == "nt", reason="replacing an open file is POSIX-specific")
@pytest.mark.parametrize("position", [0, 36], ids=["first-zip", "last-zip"])
def test_file_chunks_preserves_open_descriptor_after_pathname_swap(monkeypatch, tmp_path, position):
    """Lower-level descriptor property; not the former integrated PUT proof."""
    seen, sources = _offline(monkeypatch)
    specs = list(canonical_inventory())
    with tempfile.TemporaryDirectory(dir=tmp_path) as scratch:
        staged = raw_preflight.stage_all(
            specs,
            "2026-07",
            "fake-token",
            Path(scratch),
            synthetic_transport=seen["transport"],
        )
        _equal(len(seen["gets"]), 37)
        path, size, digest = staged[specs[position].name]
        with path.open("rb") as handle:
            _equal(hashlib.file_digest(handle, "sha256").hexdigest(), digest)
            handle.seek(0)
            candidate = path.with_name(path.name + ".replacement")
            different = bytearray(sources[position])
            different[0] ^= 1
            candidate.write_bytes(different)
            candidate.replace(path)
            _equal(path.read_bytes(), bytes(different))
            transmitted = b"".join(raw_preflight.file_chunks(handle))
            _equal(len(transmitted), size)
            _equal(transmitted, sources[position])
    _equal(seen["puts"], [])
    _equal(list(tmp_path.iterdir()), [])


@pytest.mark.parametrize(
    "case,reason",
    [("bad_crc", "CRC"), ("status_37", "404"), ("bad_length", "length mismatch")],
)
def test_final_zip_failure_cannot_partial_publish(monkeypatch, tmp_path, case, reason):
    options = {case: 404 if case == "status_37" else True}
    seen, _ = _offline(monkeypatch, **options)
    with pytest.raises((RuntimeError, httpx.HTTPStatusError), match=reason):
        _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(seen["puts"], [])
    _equal(list(tmp_path.iterdir()), [])


@pytest.mark.parametrize(
    "origin",
    [
        "https://other.example",
        "http://arquivos.receitafederal.gov.br",
        "https://arquivos.receitafederal.gov.br",
    ],
)
def test_redirected_final_rfb_zip_is_not_admitted(monkeypatch, tmp_path, origin):
    # Last case covers even a same-origin HTTPS redirect. Every 3xx is denied.
    last_name = canonical_inventory()[-1].name
    target = f"{origin}/public.php/webdav/2026-07/{last_name}"
    seen, _ = _offline(monkeypatch, redirect_37=target)
    with pytest.raises(RuntimeError, match="redirected RFB source"):
        _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)  # The redirect target must not be requested.
    _equal(seen["puts"], [])
    _equal(list(tmp_path.iterdir()), [])


@pytest.mark.parametrize(
    "field,value,reason",
    [
        ("content_range_37", "bytes 1-10/500", "unexpected RFB Content-Range"),
        ("length_text_37", "9" * 5000, "invalid RFB length"),
    ],
    ids=["range", "overlong-length"],
)
def test_final_zip_ambiguous_http_headers_cannot_publish(
    monkeypatch, tmp_path, field, value, reason
):
    # Mock HTTP 200 with abnormal source headers at ZIP 37.
    # Neither case should reach an S3 PUT; the length case must be contextual.
    seen, _ = _offline(monkeypatch, **{field: value})
    with pytest.raises(RuntimeError, match=reason):
        _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(seen["puts"], [])
    _equal(list(tmp_path.iterdir()), [])


def _oversized_source_37(
    compression: int, *, forge_header: bool, forge_compressed: bool = False
) -> bytes:
    """Synthetic malicious ZIP: 65536 expanded bytes but claims one byte."""
    memory = io.BytesIO()
    with zipfile.ZipFile(memory, "w", compression=compression) as archive:
        archive.writestr("source-36.csv", b"A" * 65536)
    if not forge_header:
        return memory.getvalue()
    raw = bytearray(memory.getvalue())
    local = raw.index(b"PK\x03\x04")
    central = raw.index(b"PK\x01\x02")
    prefix_crc = zlib.crc32(b"A")
    struct.pack_into("<I", raw, local + 14, prefix_crc)
    struct.pack_into("<I", raw, local + 22, 1)
    struct.pack_into("<I", raw, central + 16, prefix_crc)
    struct.pack_into("<I", raw, central + 24, 1)
    if forge_compressed:
        struct.pack_into("<I", raw, local + 18, 1)
        struct.pack_into("<I", raw, central + 20, 1)
    return bytes(raw)


@pytest.mark.parametrize("method", [zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED])
def test_underreported_final_zip_cannot_partial_publish(monkeypatch, tmp_path, method):
    forged = _oversized_source_37(method, forge_header=True)
    # The first 36 members are seven bytes each; allow just one more.
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_UNCOMPRESSED_BYTES", 36 * 7 + 1)
    seen, _ = _offline(monkeypatch, source_37=forged)
    with pytest.raises(RuntimeError, match="global uncompressed limit"):
        _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(seen["puts"], [])
    _equal(list(tmp_path.iterdir()), [])


@pytest.mark.parametrize("method", [zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED])
def test_complete_final_zip_at_actual_expansion_limit(monkeypatch, tmp_path, method):
    valid = _oversized_source_37(method, forge_header=False)
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_UNCOMPRESSED_BYTES", 36 * 7 + 65536)
    seen, sources = _offline(monkeypatch, source_37=valid)
    _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(len(seen["staged"]), 37)
    _equal(seen["received"], sources)


@pytest.mark.parametrize("method", [zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED])
def test_double_underreport_cannot_hide_unclaimed_zip_bytes(monkeypatch, tmp_path, method):
    forged = _oversized_source_37(method, forge_header=True, forge_compressed=True)
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_UNCOMPRESSED_BYTES", 36 * 7 + 1)
    seen, _ = _offline(monkeypatch, source_37=forged)
    with pytest.raises(RuntimeError, match="unclaimed ZIP payload bytes"):
        _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(seen["puts"], [])
    _equal(list(tmp_path.iterdir()), [])


def test_deflate_data_descriptor_remains_valid(monkeypatch, tmp_path):
    # ZIP writers on unseekable streams use a signed data descriptor.
    class NonSeekable(io.BytesIO):
        def seekable(self):
            return False

        def seek(self, *args):
            raise OSError("unseekable")

    sink = NonSeekable()
    with zipfile.ZipFile(sink, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("source-36.csv", b"DATA-36")
    seen, sources = _offline(monkeypatch, source_37=sink.getvalue())
    _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(len(seen["staged"]), 37)
    _equal(seen["received"], sources)


@pytest.mark.parametrize("method", [zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED])
@pytest.mark.parametrize(
    "local_offset",
    [14, 18, 22],
    ids=["local-crc", "local-compressed-size", "local-uncompressed-size"],
)
def test_final_zip_local_header_conflict_cannot_publish(
    monkeypatch, tmp_path, method, local_offset
):
    # Keep the central directory and payload intact. Only one local field
    # contradicts the authority used by zipfile.ZipInfo (Castor R133).
    memory = io.BytesIO()
    with zipfile.ZipFile(memory, "w", compression=method) as archive:
        archive.writestr("source-36.csv", b"DATA-36")
    forged = bytearray(memory.getvalue())
    _equal(forged[:4], b"PK\x03\x04")
    _equal(struct.unpack_from("<H", forged, 6)[0] & 8, 0)
    struct.pack_into("<I", forged, local_offset, 0)
    seen, _ = _offline(monkeypatch, source_37=bytes(forged))
    with pytest.raises(RuntimeError, match="ZIP local CRC/size mismatch"):
        _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(seen["puts"], [])
    _equal(list(tmp_path.iterdir()), [])


def test_valid_zip64_local_sizes_without_descriptor_remain_admissible(monkeypatch, tmp_path):
    # force_zip64 sets the local 32-bit sizes to 0xffffffff even for 7 bytes.
    memory = io.BytesIO()
    with zipfile.ZipFile(memory, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        with archive.open("source-36.csv", "w", force_zip64=True) as writer:
            writer.write(b"DATA-36")
    source = memory.getvalue()
    _equal(struct.unpack_from("<I", source, 18)[0], 0xFFFFFFFF)
    _equal(struct.unpack_from("<I", source, 22)[0], 0xFFFFFFFF)
    seen, sources = _offline(monkeypatch, source_37=source)
    _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(len(seen["staged"]), 37)
    _equal(seen["received"], sources)


def test_duplicate_zip_bytes_under_two_source_names_cannot_publish(monkeypatch, tmp_path):
    seen, _ = _offline(monkeypatch, source_37=_source_zip(0))
    with pytest.raises(RuntimeError, match="duplicate source SHA-256"):
        _run(tmp_path, seen)
    _equal(len(seen["gets"]), 37)
    _equal(seen["puts"], [])
    _equal(list(tmp_path.iterdir()), [])


def test_expansion_cap_global_not_per_zip(monkeypatch, tmp_path):
    seen, _ = _offline(monkeypatch)
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_UNCOMPRESSED_BYTES", 35)
    with pytest.raises(RuntimeError, match="global uncompressed limit"):
        _run(tmp_path, seen)
    _equal(seen["puts"], [])


def test_compressed_cap_global_not_per_zip(monkeypatch, tmp_path):
    seen, _ = _offline(monkeypatch)
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_COMPRESSED_BYTES", 2 * len(_source_zip(0)))
    with pytest.raises(RuntimeError, match="global compressed limit"):
        _run(tmp_path, seen)
    _equal(seen["puts"], [])


def test_canonical_duplicate_is_rejected_before_get(monkeypatch, tmp_path):
    seen, _ = _offline(monkeypatch)
    expected = canonical_inventory()
    with pytest.raises(RuntimeError, match="canonical inventory"):
        _run(tmp_path, seen, specs=list(expected[:-1] + expected[:1]))
    _equal(seen["gets"], [])
    _equal(seen["puts"], [])


def test_no_explicit_spool_denies_get_and_put(monkeypatch):
    seen, _ = _offline(monkeypatch)
    with pytest.raises(upload.RawCustodyCapabilityUnproven):
        upload.stream_raw_zips_to_ia("2026-07", access_key="x", secret_key="x")
    _equal(seen["gets"], [])
    _equal(seen["puts"], [])


def test_optimized_python_replays_zip37_local_guard(tmp_path):
    """Replay the six local-header negatives and positive controls with -O.

    A normal pytest run must not be mistaken for a test of optimized Python.
    Run the exact tests from this checkout in a child interpreter with -O,
    keeping the synthetic HTTP transport and specific lower-level oracles.
    """
    import subprocess
    import sys

    source = str(Path(__file__).resolve())
    cases = [
        (f"test_final_zip_local_header_conflict_cannot_publish[{field}-{method}]", "PASSED")
        for field in ("local-crc", "local-compressed-size", "local-uncompressed-size")
        for method in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)
    ]
    cases += [
        ("test_valid_zip64_local_sizes_without_descriptor_remain_admissible", "PASSED"),
        ("test_deflate_data_descriptor_remains_valid", "PASSED"),
        ("test_final_zip_ambiguous_http_headers_cannot_publish[range]", "PASSED"),
        ("test_final_zip_ambiguous_http_headers_cannot_publish[overlong-length]", "PASSED"),
    ]
    cases += [
        (
            f"test_file_chunks_preserves_open_descriptor_after_pathname_swap[{position}]",
            "SKIPPED" if os.name == "nt" else "PASSED",
        )
        for position in ("first-zip", "last-zip")
    ]
    report = tmp_path / "optimized.xml"
    replay = subprocess.run(
        [
            sys.executable,
            "-O",
            "-m",
            "pytest",
            "-vv",
            f"--junitxml={report}",
            "-o",
            "xfail_strict=true",
            *(f"{source}::{node}" for node, _ in cases),
        ],
        env={k: v for k, v in os.environ.items() if k not in ("PYTEST_ADDOPTS", "PYTEST_PLUGINS")},
        capture_output=True,
        text=True,
        check=False,
        timeout=180,
    )
    if replay.returncode != 0:
        raise AssertionError(replay.stdout + "\n" + replay.stderr)
    require_replay(report, [(Path(source).name, node, status) for node, status in cases])


@pytest.mark.parametrize("mode", ["a", "b"])
def test_preflight_cohort_extracts_same_37_without_refetch(monkeypatch, tmp_path, mode):
    """Connect real HTTP staging to local extraction without a second fetch."""
    from ficha_etl import transform
    from ficha_etl.raw_cohort import RawCohort

    seen, sources = _offline(monkeypatch)
    specs = list(canonical_inventory())

    def forbid_fetch(*args, **kwargs):
        pytest.fail("pinned extraction attempted a second fetch")

    monkeypatch.setattr(transform.fetcher_mod, "default_chain", forbid_fetch)
    with tempfile.TemporaryDirectory(dir=tmp_path) as scratch:
        root = Path(scratch)
        staged = raw_preflight.stage_all(
            specs, "2026-07", "fake-token", root, synthetic_transport=seen["transport"]
        )
        cohort = RawCohort.from_staged("2026-07", "synthetic-run", root, staged)
        results = transform.extract_all(
            "2026-07", None, tmp_path / "extracted", cohort=cohort, admission_mode=mode
        )
        _equal([item.zip_name for item in results], [spec.name for spec in specs])
        for index, (item, pin) in enumerate(zip(results, cohort.pins, strict=True)):
            _equal(item.csv_path.read_bytes(), f"DATA-{index:02d}".encode())
            _equal(pin.sha256, hashlib.sha256(sources[index]).hexdigest())
            with cohort.open_verified(pin.name) as handle:
                _equal(b"".join(raw_preflight.file_chunks(handle)), sources[index])
        _equal(seen["gets"], [spec.name for spec in specs])
        _equal(seen["puts"], [])
