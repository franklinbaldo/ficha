"""Offline integration of the real HTTP batch reader and cohort checkpoint."""

import hashlib
import sqlite3
import zipfile
from contextlib import closing

import httpx
import pytest

from ficha_etl.raw_cohort import RawCohort
from ficha_etl.raw_cohort_readback import observe_http_readback
from ficha_etl.raw_readback import RawReadbackError, readback_raw_batch
from ficha_etl.sources import canonical_inventory


def test_cohort_http_readback_checkpoint(tmp_path):
    root = tmp_path / "stage"
    root.mkdir()
    staged = {}
    bodies = {}
    for spec in canonical_inventory():
        path = root / spec.name
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("data.csv", spec.name)
        body = path.read_bytes()
        bodies[spec.name] = body
        staged[spec.name] = (path, len(body), hashlib.sha256(body).hexdigest())
    cohort = RawCohort.from_staged("2026-08", "run-a", root, staged)
    checkpoint = tmp_path / "checkpoint.sqlite"
    requests = []
    corrupt = set()

    def handler(request):
        name = request.url.path.rsplit("/", 1)[-1]
        requests.append((request.method, name))
        assert request.headers["accept-encoding"] == "identity"
        body = bodies[name]
        if name in corrupt:
            body = bytes([body[0] ^ 1]) + body[1:]
        return httpx.Response(200, stream=httpx.ByteStream(body))

    expected_gets = [("GET", name) for name in sorted(bodies)]
    with httpx.Client(transport=httpx.MockTransport(handler), trust_env=False) as client:
        with pytest.raises(RawReadbackError, match="canonical inventory"):
            readback_raw_batch(client, month=cohort.month, pins=cohort.pins)
        assert not requests
        with pytest.raises(ValueError, match="descriptor"):
            observe_http_readback(client, cohort, "x" * 64, checkpoint)
        assert not requests and not checkpoint.exists()

        corrupt.add(sorted(bodies)[-1])
        with pytest.raises(RawReadbackError, match="body differs"):
            observe_http_readback(client, cohort, "a" * 64, checkpoint)
        assert requests == expected_gets and not checkpoint.exists()

        corrupt.clear()
        for _ in range(2):
            requests.clear()
            observation = observe_http_readback(client, cohort, "a" * 64, checkpoint)
            assert requests == expected_gets
            assert observation.cohort_sha256 == cohort.identity

        corrupt.add(sorted(bodies)[-1])
        requests.clear()
        with pytest.raises(RawReadbackError, match="body differs"):
            observe_http_readback(client, cohort, "b" * 64, checkpoint)
        assert requests == expected_gets

    with closing(sqlite3.connect(checkpoint)) as db:
        assert db.execute("SELECT * FROM raw_readback_observation").fetchall() == [
            (cohort.month, cohort.run_id, cohort.identity, "a" * 64)
        ]
