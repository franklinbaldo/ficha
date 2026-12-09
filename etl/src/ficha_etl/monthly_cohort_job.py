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
from .raw_cohort import RawPin
from .raw_cohort_readback import ReadbackObservation, consume_and_observe_descriptor_with_batch
from .raw_readback import RawBatchObservation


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
