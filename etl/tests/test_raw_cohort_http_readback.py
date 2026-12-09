"""Offline integration of the real HTTP batch reader and cohort checkpoint."""

import hashlib
import json
import sqlite3
import zipfile
from contextlib import closing

import httpx
import pytest

from ficha_etl.manifest import write_production_descriptor
from ficha_etl.raw_cohort import RawCohort
from ficha_etl.raw_cohort_readback import (
    consume_and_observe_descriptor,
    observe_descriptor_http_readback,
    observe_http_readback,
)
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

        # The new boundary hashes the descriptor bytes on disk, not a caller's
        # arbitrary digest, and validates the exact local cohort before I/O.
        corrupt.clear()
        descriptor_path = tmp_path / "descriptor.json"
        descriptor_checkpoint = tmp_path / "descriptor.sqlite"
        source = {
            "schema": "ficha-parsed-source-receipt-binding-v1",
            "month": cohort.month,
            "run_id": cohort.run_id,
            "local_cohort_sha256": cohort.identity,
            "local_cohort": cohort.identity_payload(),
            "raw_upload_status": "pending",
        }
        descriptor = {"date": cohort.month, "source_attestation": source}
        for key, bad in (
            ("local_cohort_sha256", "0" * 64),
            ("run_id", "other-run"),
            ("month", "2026-07"),
            ("raw_upload_status", "complete"),
        ):
            requests.clear()
            write_production_descriptor(
                descriptor_path, {**descriptor, "source_attestation": {**source, key: bad}}
            )
            with pytest.raises(ValueError, match="descriptor"):
                observe_descriptor_http_readback(
                    client, cohort, descriptor_path, descriptor_checkpoint
                )
            assert not requests and not descriptor_checkpoint.exists()

        valid = json.dumps(descriptor).encode()
        malformed = (
            b'{"date":"other",' + valid[1:],
            valid.replace(b'"run_id":', b'"run_id":"other", "run_id":'),
            b'{"raw_custody":null,' + valid[1:],
            b'{"extra":NaN,' + valid[1:],
            b'{"extra":1e999,' + valid[1:],
        )

        def forbid_consume(*args):
            pytest.fail("invalid pending descriptor reached consumer")

        preimage = cohort.identity_payload()
        pins = preimage["pins"]
        wrong_preimages = (
            None,
            [],
            {**preimage, "month": "2026-07"},
            {**preimage, "run_id": "other-run"},
            {**preimage, "pins": list(reversed(pins))},
            {**preimage, "pins": pins[:-1]},
            {**preimage, "pins": [*pins[:-1], [*pins[-1][:2], "0" * 64]]},
            {**preimage, "pins": [[pins[0][0], float(pins[0][1]), pins[0][2]], *pins[1:]]},
        )
        for wrong in wrong_preimages:
            requests.clear()
            write_production_descriptor(
                descriptor_path,
                {**descriptor, "source_attestation": {**source, "local_cohort": wrong}},
            )
            with pytest.raises(ValueError, match="preimage disagrees"):
                observe_descriptor_http_readback(
                    client, cohort, descriptor_path, descriptor_checkpoint
                )
            with pytest.raises(ValueError, match="preimage disagrees"):
                consume_and_observe_descriptor(
                    client, cohort, descriptor_path, descriptor_checkpoint, forbid_consume
                )
            assert not requests and not descriptor_checkpoint.exists()

        for raw in malformed:
            requests.clear()
            descriptor_path.write_bytes(raw)
            with pytest.raises(ValueError):
                observe_descriptor_http_readback(
                    client, cohort, descriptor_path, descriptor_checkpoint
                )
            with pytest.raises(ValueError):
                consume_and_observe_descriptor(
                    client, cohort, descriptor_path, descriptor_checkpoint, forbid_consume
                )
            assert not requests and not descriptor_checkpoint.exists()
            assert descriptor_path.read_bytes() == raw

        write_production_descriptor(descriptor_path, descriptor)
        requests.clear()
        with httpx.Client(
            transport=httpx.MockTransport(handler),
            trust_env=False,
            headers={"Authorization": "synthetic"},
        ) as invalid_client:
            with pytest.raises(RawReadbackError, match="unauthenticated client"):
                consume_and_observe_descriptor(
                    invalid_client, cohort, descriptor_path, descriptor_checkpoint, forbid_consume
                )
        assert not requests and not descriptor_checkpoint.exists()
        with httpx.Client(transport=httpx.MockTransport(handler), trust_env=False) as closed_client:
            closed_client.close()
            with pytest.raises(RawReadbackError, match="requires an open client"):
                consume_and_observe_descriptor(
                    closed_client, cohort, descriptor_path, descriptor_checkpoint, forbid_consume
                )
        assert not requests and not descriptor_checkpoint.exists()
        for _ in range(2):
            raw = descriptor_path.read_bytes()
            requests.clear()
            observed = observe_descriptor_http_readback(
                client, cohort, descriptor_path, descriptor_checkpoint
            )
            assert requests == expected_gets
            assert observed.descriptor_sha256 == hashlib.sha256(raw).hexdigest()
            assert descriptor_path.read_bytes() == raw
            assert json.loads(raw)["source_attestation"]["raw_upload_status"] == "pending"
            # Semantically identical JSON but a distinct byte observation.
            descriptor_path.write_bytes(raw + b"\n")
        with closing(sqlite3.connect(descriptor_checkpoint)) as db:
            rows = db.execute(
                "SELECT month, run_id, cohort_sha256, descriptor_sha256 "
                "FROM raw_readback_observation"
            ).fetchall()
        final_raw = descriptor_path.read_bytes()
        assert set(rows) == {
            (cohort.month, cohort.run_id, cohort.identity, hashlib.sha256(raw).hexdigest())
            for raw in (final_raw[:-1], final_raw[:-2])
        }

    with closing(sqlite3.connect(checkpoint)) as db:
        assert db.execute("SELECT * FROM raw_readback_observation").fetchall() == [
            (cohort.month, cohort.run_id, cohort.identity, "a" * 64)
        ]
