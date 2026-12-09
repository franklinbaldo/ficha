"""Offline readback of a pinned cohort; observations do not authorize publication."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

import httpx

from . import raw_readback
from .raw_cohort import RawCohort, RawPin
from .raw_cohort_transport import consume_pinned_cohort


@dataclass(frozen=True)
class ReadbackObservation:
    month: str
    run_id: str
    cohort_sha256: str
    descriptor_sha256: str


def observe_readback(
    cohort: RawCohort,
    descriptor_sha256: str,
    open_object: Callable[[RawPin], BinaryIO],
    checkpoint: Path,
) -> ReadbackObservation:
    """Verify all bytes via the injected reader, then record a historical observation.

    The caller owns transport, descriptor authentication and immutable namespace.
    A checkpoint never skips readback or proves current availability or authority.
    """
    if len(descriptor_sha256) != 64 or any(c not in "0123456789abcdef" for c in descriptor_sha256):
        raise ValueError("invalid descriptor digest")
    observation = ReadbackObservation(
        cohort.month, cohort.run_id, cohort.identity, descriptor_sha256
    )
    for pin in cohort.pins:
        digest = hashlib.sha256()
        count = 0
        with open_object(pin) as stream:
            while chunk := stream.read(65536):
                count += len(chunk)
                if count > pin.size:
                    raise ValueError(f"readback exceeds pin: {pin.name}")
                digest.update(chunk)
        if count != pin.size or digest.hexdigest() != pin.sha256:
            raise ValueError(f"readback differs from pin: {pin.name}")
    _record_observation(observation, checkpoint)
    return observation


def observe_http_readback(
    client: httpx.Client,
    cohort: RawCohort,
    descriptor_sha256: str,
    checkpoint: Path,
) -> ReadbackObservation:
    """Compose the existing batch reader with a historical cohort checkpoint.

    For offline integration tests, inject MockTransport. Do not wire this to
    publication until independent source, intent and fence proofs exist.
    No checkpoint can skip a read or grant publication authority.
    """
    observation, _ = observe_http_readback_with_batch(client, cohort, descriptor_sha256, checkpoint)
    return observation


def observe_http_readback_with_batch(
    client: httpx.Client,
    cohort: RawCohort,
    descriptor_sha256: str,
    checkpoint: Path,
) -> tuple[ReadbackObservation, raw_readback.RawBatchObservation]:
    """Retain the verified physical observations without a second readback."""
    if len(descriptor_sha256) != 64 or any(c not in "0123456789abcdef" for c in descriptor_sha256):
        raise ValueError("invalid descriptor digest")
    observation = ReadbackObservation(
        cohort.month, cohort.run_id, cohort.identity, descriptor_sha256
    )
    pins = tuple(raw_readback.RawPin(p.name, p.size, p.sha256) for p in cohort.pins)
    batch = raw_readback.readback_raw_batch(client, month=cohort.month, pins=pins)
    expected = sorted((p.name, p.size, p.sha256) for p in pins)
    observed = sorted((p.name, p.size, p.sha256) for p in batch.objects)
    if (
        batch.month != cohort.month
        or observed != expected
        or batch.total_size != sum(p.size for p in pins)
    ):
        raise ValueError("readback differs from cohort")
    _record_observation(observation, checkpoint)
    return observation, batch


def observe_descriptor_http_readback(
    client: httpx.Client,
    cohort: RawCohort,
    descriptor_path: Path,
    checkpoint: Path,
) -> ReadbackObservation:
    """Observe the exact serialized local production descriptor, not a supplied hash.

    The descriptor and its local cohort binding are observations, not an
    authenticated source or a publication authority. The caller must use
    run-owned staging and an isolated transport for offline tests.
    """
    raw = descriptor_path.read_bytes()
    digest = _pending_descriptor_digest(cohort, raw)
    return observe_http_readback(client, cohort, digest, checkpoint)


def _unique_pending_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate pending descriptor key")
        result[key] = value
    return result


def _pending_descriptor_digest(cohort: RawCohort, raw: bytes) -> str:
    descriptor = json.loads(raw, object_pairs_hook=_unique_pending_object)
    if not isinstance(descriptor, dict) or descriptor.get("date") != cohort.month:
        raise ValueError("descriptor does not match cohort month")
    if "raw_custody" in descriptor:
        raise ValueError("pending descriptor already contains custody claims")
    # Match the envelope parser before consumption, including float overflow.
    json.dumps(descriptor, allow_nan=False)
    source = descriptor.get("source_attestation")
    if not isinstance(source, dict) or (
        source.get("schema") != "ficha-parsed-source-receipt-binding-v1"
        or source.get("month") != cohort.month
        or source.get("run_id") != cohort.run_id
        or source.get("local_cohort_sha256") != cohort.identity
        or source.get("raw_upload_status") != "pending"
    ):
        raise ValueError("descriptor lacks matching pending local cohort binding")
    # Historical descriptors may lack the preimage; new producers persist it.
    # Never record an observation whose transported inventory contradicts its digest.
    if "local_cohort" in source:
        preimage = json.dumps(source["local_cohort"], sort_keys=True, separators=(",", ":"))
        if hashlib.sha256(preimage.encode()).hexdigest() != cohort.identity:
            raise ValueError("descriptor local cohort preimage disagrees with pins")
    return hashlib.sha256(raw).hexdigest()


def consume_and_observe_descriptor(
    client: httpx.Client,
    cohort: RawCohort,
    descriptor_path: Path,
    checkpoint: Path,
    consume: Callable[[RawPin, Iterator[bytes]], None],
) -> ReadbackObservation:
    """Compose the returned producer pins and independent readback in-process.

    Validate the existing pending binding before invoking the consumer. Record
    an observation of the initial descriptor bytes, never publication authority.
    The caller must own the staging and inject an authorized consumer/reader;
    offline callers use synthetic transports. Prior effects are not rolled back.
    """
    observation, _ = consume_and_observe_descriptor_with_batch(
        client, cohort, descriptor_path, checkpoint, consume
    )
    return observation


def consume_and_observe_descriptor_with_batch(
    client: httpx.Client,
    cohort: RawCohort,
    descriptor_path: Path,
    checkpoint: Path,
    consume: Callable[[RawPin, Iterator[bytes]], None],
) -> tuple[ReadbackObservation, raw_readback.RawBatchObservation]:
    """Return the same readback and its historical per-object evidence."""
    raw = descriptor_path.read_bytes()
    digest = _pending_descriptor_digest(cohort, raw)
    # Reject an inadmissible reader before any potentially irreversible consumption.
    raw_readback._check_client(client)
    consume_pinned_cohort(cohort, consume)
    if descriptor_path.read_bytes() != raw:
        raise ValueError("descriptor changed during pinned consumption")
    return observe_http_readback_with_batch(client, cohort, digest, checkpoint)


def _record_observation(observation: ReadbackObservation, checkpoint: Path) -> None:
    insert_sql = "INSERT INTO raw_readback_observation VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING"
    db = sqlite3.connect(checkpoint)
    try:
        with db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS raw_readback_observation ("
                "month TEXT NOT NULL, run_id TEXT NOT NULL, cohort_sha256 TEXT NOT NULL, "
                "descriptor_sha256 TEXT NOT NULL, "
                "PRIMARY KEY(month, run_id, cohort_sha256, descriptor_sha256))"
            )
            db.execute(
                insert_sql,
                (
                    observation.month,
                    observation.run_id,
                    observation.cohort_sha256,
                    observation.descriptor_sha256,
                ),
            )
    finally:
        db.close()
