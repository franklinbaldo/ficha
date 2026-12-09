"""Compose monthly production and raw readback in one process (#433).

This is a local composition primitive, not a production authority adapter.
The caller must supply an independently admitted consumer and reader.
"""

from __future__ import annotations

import argparse
import hashlib
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

import httpx

from . import monthly_sharded
from .monthly_custody_artifact import persist_observed_binding
from .monthly_observed_binding import ObservedCustodyAuthority
from .monthly_source_authorization import require_custody_run_id
from .raw_cohort import RawPin
from .raw_cohort_readback import ReadbackObservation, consume_and_observe_descriptor_with_batch
from .raw_readback import RawBatchObservation, _check_client


@dataclass(frozen=True)
class ObservedProduction:
    pending_descriptor: bytes
    observation: ReadbackObservation
    pins: tuple[RawPin, ...]
    batch: RawBatchObservation


def produce_and_observe(
    args: argparse.Namespace,
    *,
    client: httpx.Client,
    checkpoint: Path,
    consume: Callable[[RawPin, Iterator[bytes]], None],
) -> ObservedProduction:
    """Acquire once, produce, consume and observe the exact pending descriptor.

    Return immutable pending bytes alongside their historical observation for
    the independent authority layer. Do not create or promote a final envelope.
    Prior consumer effects and readback observations are not rolled back.
    """
    if not args.skip_raw_upload or not getattr(args, "raw_cohort_dir", None):
        raise ValueError("cohort job requires raw_cohort_dir and skip_raw_upload")
    descriptor = Path(args.descriptor)
    if checkpoint.resolve() == descriptor.resolve():
        raise ValueError("checkpoint aliases pending descriptor")
    # Reuse readback admission before staging or transforming the 37 ZIPs.
    # The later checks remain necessary because the client is mutable.
    _check_client(client)
    cohort = monthly_sharded.command_produce(args)
    if cohort is None:
        raise ValueError("cohort job did not return the acquired pins")
    pending = descriptor.read_bytes()
    observation, batch = consume_and_observe_descriptor_with_batch(
        client, cohort, descriptor, checkpoint, consume
    )
    if (
        observation.descriptor_sha256 != hashlib.sha256(pending).hexdigest()
        or descriptor.read_bytes() != pending
    ):
        raise ValueError("pending descriptor changed during cohort job")
    # Both inventories are evidence for an independent authority, not authority.
    return ObservedProduction(pending, observation, cohort.pins, batch)


def produce_and_authorize(
    args: argparse.Namespace,
    *,
    client: httpx.Client,
    checkpoint: Path,
    consume: Callable[[RawPin, Iterator[bytes]], None],
    resolve_claims: Callable[[ObservedProduction], dict],
    authority: ObservedCustodyAuthority,
) -> Path:
    """Compose the first job; preserve pending and write a distinct authorized envelope.

    The injected resolver and authority must consult independent custody records.
    The observations alone never authorize publication. No default adapter exists.
    """
    if authority is None:
        raise ValueError("independent custody authority unavailable")
    descriptor = Path(args.descriptor)
    if descriptor.name != "pending.json":
        raise ValueError("authorized cohort job requires a pending.json descriptor")
    directory = descriptor.parent
    for name in ("pending.json", "observation.json", "authorized.json"):
        artifact = directory / name
        if artifact.exists() or artifact.is_symlink():
            raise FileExistsError(f"custody artifact already exists: {name}")
        if checkpoint.resolve() == artifact.resolve():
            raise ValueError(f"checkpoint aliases custody artifact: {name}")
    require_custody_run_id()
    production = produce_and_observe(args, client=client, checkpoint=checkpoint, consume=consume)
    claims = resolve_claims(production)
    return persist_observed_binding(
        directory,
        production.pending_descriptor,
        production.observation,
        claims,
        authority=authority,
    )
