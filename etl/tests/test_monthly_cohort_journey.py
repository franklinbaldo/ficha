"""Offline composition of the producer, pinned transport and independent readback."""

import hashlib
import json
import zipfile

import httpx
import pytest

from ficha_etl import monthly_sharded as cli
from ficha_etl.monthly_source_bag_gate import EXPECTED_PARTS, _write_receipt
from ficha_etl.raw_cohort_readback import observe_descriptor_http_readback
from ficha_etl.raw_cohort_transport import consume_pinned_cohort
from ficha_etl.raw_readback import RawReadbackError


@pytest.mark.parametrize("corrupt", [False, True])
def test_produce_returns_same_pins_for_transport_and_readback(tmp_path, monkeypatch, corrupt):
    monkeypatch.setenv("FICHA_SOURCE_RUN_ID", "test:run:7")
    root = tmp_path / "raw"
    out = tmp_path / "out"
    descriptor = tmp_path / "descriptor.json"
    checkpoint = tmp_path / "checkpoint.sqlite"
    acquired = []
    transformed = []
    mirror = {}
    reads = []

    def forbid(*args, **kwargs):
        pytest.fail("no legacy upload, second acquisition or credentials")

    def stage(specs, month, token, target):
        acquired.append(month)
        assert target == root
        staged = {}
        for spec in specs:
            path = target / spec.name
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("data.csv", spec.name)
            body = path.read_bytes()
            staged[spec.name] = (path, len(body), hashlib.sha256(body).hexdigest())
        return staged

    def transform(month, **kwargs):
        cohort = kwargs["cohort"]
        transformed.append(cohort)
        files = cli.transform.extract_all(
            month, None, kwargs["cache_dir"] / "extract", cohort=cohort
        )
        assert len(files) == 37
        for file in files:
            assert file.csv_path.read_text() == file.zip_name
        _write_receipt(
            cli._source_receipt_path(out),
            {
                "schema": "ficha-parsed-rfb-key-multiset-v1",
                "month": month,
                "identity_level": "parsed-duckdb-source-not-zip-custody",
                "status": "ok",
                "parts": [
                    {"zip_name": name, "parsed_csv_size": 100 + i, "parsed_csv_rows": 1}
                    for i, name in enumerate(EXPECTED_PARTS)
                ],
                "parsed_source_rows": 10,
                "produced_rows": 10,
                "source_only_key_exists": False,
                "output_only_key_exists": False,
            },
        )

    def handle(request):
        name = request.url.path.rsplit("/", 1)[-1]
        assert request.method == "GET"
        reads.append(name)
        body = mirror[name]
        if corrupt and name == sorted(mirror)[-1]:
            body = bytes([body[0] ^ 1]) + body[1:]
        return httpx.Response(200, stream=httpx.ByteStream(body))

    def consume(pin, chunks):
        assert pin.name not in mirror
        mirror[pin.name] = b"".join(chunks)

    monkeypatch.setattr(cli.upstream, "discover_token", lambda: "synthetic")
    monkeypatch.setattr(cli.raw_preflight, "stage_all", stage)
    monkeypatch.setattr(cli.transform, "transform_snapshot", transform)
    monkeypatch.setattr(cli.transform.fetcher_mod, "default_chain", forbid)
    monkeypatch.setattr(cli, "_require_secret", forbid)
    monkeypatch.setattr(cli.upload, "stream_raw_zips_to_ia", forbid)
    monkeypatch.setattr(cli, "run_monthly_gate", lambda *args: None)
    monkeypatch.setattr(
        cli,
        "build_production_descriptor",
        lambda *args: {
            "date": "2026-07",
            "row_counts": {"cnpjs": 10},
            "files": {"cnpjs": {"sha256": "1" * 64}},
        },
    )
    args = cli.build_parser().parse_args(
        [
            "produce",
            "--month",
            "2026-07",
            "--output-dir",
            str(out),
            "--descriptor",
            str(descriptor),
            "--raw-cohort-dir",
            str(root),
            "--skip-raw-upload",
            "--no-verify",
        ]
    )
    cohort = cli.command_produce(args)
    assert cohort is not None and cohort is transformed[0]
    assert acquired == ["2026-07"]
    assert consume_pinned_cohort(cohort, consume) == sum(p.size for p in cohort.pins)
    assert len(mirror) == 37
    raw = descriptor.read_bytes()
    with httpx.Client(transport=httpx.MockTransport(handle), trust_env=False) as client:
        if corrupt:
            with pytest.raises(RawReadbackError, match="body differs"):
                observe_descriptor_http_readback(client, cohort, descriptor, checkpoint)
            assert not checkpoint.exists()
        else:
            observed = observe_descriptor_http_readback(client, cohort, descriptor, checkpoint)
            assert observed.cohort_sha256 == cohort.identity
            assert observed.descriptor_sha256 == hashlib.sha256(raw).hexdigest()
            assert checkpoint.exists()
    assert reads == sorted(mirror)
    assert descriptor.read_bytes() == raw
    payload = json.loads(raw)
    assert payload["source_attestation"]["raw_upload_status"] == "pending"
    with pytest.raises(ValueError, match="raw source upload did not complete"):
        cli._require_source_attestation("2026-07", out, payload)


@pytest.mark.parametrize("layout", ["nested", "alias", "descriptor", "inside_output"])
def test_invalid_cohort_layout_does_not_create_attempt(tmp_path, monkeypatch, layout):
    root = tmp_path / "raw"
    out = tmp_path / "out"
    descriptor = tmp_path / "descriptor.json"
    if layout == "nested":
        out = root / "out"
    elif layout == "alias":
        out = tmp_path / "other" / ".." / "raw" / "out"
    elif layout == "descriptor":
        descriptor = root / "descriptor.json"
    else:
        root = out / "raw"

    def forbid(*args, **kwargs):
        pytest.fail("invalid layout must stop before writing or acquisition")

    monkeypatch.setattr(cli, "_write_receipt", forbid)
    monkeypatch.setattr(cli.upstream, "discover_token", forbid)
    args = cli.build_parser().parse_args(
        [
            "produce",
            "--month",
            "2026-07",
            "--output-dir",
            str(out),
            "--descriptor",
            str(descriptor),
            "--raw-cohort-dir",
            str(root),
            "--skip-raw-upload",
        ]
    )
    with pytest.raises(ValueError, match="must be separate"):
        cli.command_produce(args)
    assert not root.exists()
