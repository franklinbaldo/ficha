"""Stream pinned local bytes to an injected consumer, without remote admission.

No credentials, network client, retries or publication authority are provided.
The consumer is trusted and must only be invoked under an appropriate admission
policy; offline integration uses a synthetic transport. A returned count is
local consumption, not an upload receipt or remote custody proof.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterator
from typing import BinaryIO

from .raw_cohort import RawCohort, RawPin

_CHUNK = 64 * 1024


def consume_pinned_cohort(
    cohort: RawCohort, consume: Callable[[RawPin, Iterator[bytes]], None]
) -> int:
    """Consume each pin once using its verified open descriptor.

    A successful callback alone is insufficient: check the bytes yielded to
    it, including mutations during the read, and recheck the descriptor on
    context exit. A failure stops the batch; prior consumer effects are not
    rolled back. The caller must discard derived results on failure.
    """
    total = 0
    for pin in cohort.pins:
        with cohort.open_verified(pin.name) as handle:
            count, digest = _consume_pin(pin, handle, consume)
            if count != pin.size or digest != pin.sha256:
                raise ValueError(f"consumer did not receive pinned bytes: {pin.name}")
        total += count
    return total


def _consume_pin(
    pin: RawPin, handle: BinaryIO, consume: Callable[[RawPin, Iterator[bytes]], None]
) -> tuple[int, str]:
    count = 0
    digest = hashlib.sha256()

    def chunks() -> Iterator[bytes]:
        nonlocal count
        while chunk := handle.read(_CHUNK):
            count += len(chunk)
            if count > pin.size:
                raise ValueError(f"consumer body exceeds pin: {pin.name}")
            digest.update(chunk)
            yield chunk

    body = chunks()
    try:
        consume(pin, body)
    finally:
        body.close()
    return count, digest.hexdigest()
