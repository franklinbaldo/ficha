"""Synthetic transport for the same pinned bytes used by extraction."""

import hashlib
import json
import sqlite3
import zipfile
from contextlib import closing

import httpx
import pytest

from ficha_etl.raw_cohort import RawCohort
from ficha_etl.raw_cohort_readback import observe_descriptor_http_readback
from ficha_etl.raw_cohort_transport import consume_pinned_cohort
from ficha_etl.raw_readback import RawReadbackError
from ficha_etl.sources import canonical_inventory


@pytest.fixture
def cohort(tmp_path):
    staged = {}
    for spec in canonical_inventory():
        path = tmp_path / spec.name
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("data.csv", spec.name.encode() + b"x" * 70000)
        body = path.read_bytes()
        staged[spec.name] = (path, len(body), hashlib.sha256(body).hexdigest())
    return RawCohort.from_staged("2026-08", "run-a", tmp_path, staged)


@pytest.mark.parametrize("mode", ["success", "short", "corrupt-remote"])
def test_pinned_transport_and_independent_readback(cohort, tmp_path, mode):
    stored = {}
    calls = []
    expected = {pin.name: pin for pin in cohort.pins}
    last = cohort.pins[-1].name

    def sink(request):
        name = request.url.path.rsplit("/", 1)[-1]
        calls.append(("PUT", name))
        assert request.url.host == "storage.invalid"
        assert int(request.headers["content-length"]) == expected[name].size
        stored[name] = request.read()
        return httpx.Response(201)

    def reader(request):
        name = request.url.path.rsplit("/", 1)[-1]
        calls.append(("GET", name))
        assert request.url.host == "archive.org"
        body = stored[name]
        if mode == "corrupt-remote" and name == last:
            body = bytes([body[0] ^ 1]) + body[1:]
        return httpx.Response(200, stream=httpx.ByteStream(body))

    descriptor = tmp_path / "descriptor.json"
    descriptor.write_text(
        json.dumps(
            {
                "date": cohort.month,
                "source_attestation": {
                    "schema": "ficha-parsed-source-receipt-binding-v1",
                    "month": cohort.month,
                    "run_id": cohort.run_id,
                    "local_cohort_sha256": cohort.identity,
                    "raw_upload_status": "pending",
                },
            }
        )
    )
    original = descriptor.read_bytes()
    checkpoint = tmp_path / "checkpoint.sqlite"
    with (
        httpx.Client(transport=httpx.MockTransport(sink), trust_env=False) as put,
        httpx.Client(transport=httpx.MockTransport(reader), trust_env=False) as get,
    ):

        def consume(pin, chunks):
            if mode == "short" and pin.name == last:
                next(chunks)
                return
            response = put.put(
                f"https://storage.invalid/raw/{pin.name}",
                content=chunks,
                headers={"Content-Length": str(pin.size)},
            )
            response.raise_for_status()

        if mode == "short":
            with pytest.raises(ValueError, match="did not receive pinned bytes"):
                consume_pinned_cohort(cohort, consume)
            assert calls == [("PUT", p.name) for p in cohort.pins[:-1]]
        else:
            assert consume_pinned_cohort(cohort, consume) == sum(p.size for p in cohort.pins)
            assert calls == [("PUT", p.name) for p in cohort.pins]
            for name, data in stored.items():
                assert hashlib.sha256(data).hexdigest() == expected[name].sha256
            if mode == "corrupt-remote":
                with pytest.raises(RawReadbackError, match="body differs"):
                    observe_descriptor_http_readback(get, cohort, descriptor, checkpoint)
            else:
                result = observe_descriptor_http_readback(get, cohort, descriptor, checkpoint)
                assert result.descriptor_sha256 == hashlib.sha256(original).hexdigest()
                assert calls[37:] == [("GET", name) for name in sorted(expected)]
                with closing(sqlite3.connect(checkpoint)) as db:
                    assert db.execute("SELECT * FROM raw_readback_observation").fetchall() == [
                        (cohort.month, cohort.run_id, cohort.identity, result.descriptor_sha256)
                    ]
    assert descriptor.read_bytes() == original
    assert checkpoint.exists() == (mode == "success")


def test_pinned_transport_rejects_mutated_local_file(cohort):
    pin = cohort.pins[0]
    path = cohort.root / pin.name
    data = path.read_bytes()
    path.write_bytes(bytes([data[0] ^ 1]) + data[1:])
    calls = []
    with pytest.raises(ValueError, match="digest changed"):
        consume_pinned_cohort(cohort, lambda pin, chunks: calls.append(pin.name))
    assert not calls
