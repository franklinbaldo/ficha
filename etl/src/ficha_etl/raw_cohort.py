"""Local raw cohort shared by extraction and a later transport adapter.

A pin is evidence of observed bytes, not independent remote custody. This
module cannot authorize a real PUT, finalize a descriptor, or prove a fence.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

from .sources import canonical_inventory, is_valid_month


@dataclass(frozen=True)
class RawPin:
    name: str
    size: int
    sha256: str


@dataclass(frozen=True)
class RawCohort:
    """Exact canonical inventory, in a run-owned staging directory."""

    month: str
    run_id: str
    root: Path
    pins: tuple[RawPin, ...]

    def __post_init__(self) -> None:
        expected = tuple(spec.name for spec in canonical_inventory())
        if not is_valid_month(self.month) or not self.run_id.strip():
            raise ValueError("cohort requires month and run_id")
        if tuple(pin.name for pin in self.pins) != expected or len(expected) != 37:
            raise ValueError("cohort requires exact canonical inventory")
        for pin in self.pins:
            if (
                type(pin.size) is not int
                or pin.size <= 0
                or len(pin.sha256) != 64
                or any(c not in "0123456789abcdef" for c in pin.sha256)
            ):
                raise ValueError("invalid cohort pin")
        if len({pin.sha256 for pin in self.pins}) != 37:
            raise ValueError("duplicate cohort digest")

    @classmethod
    def from_staged(
        cls,
        month: str,
        run_id: str,
        root: Path,
        staged: Mapping[str, tuple[Path, int, str]],
    ) -> RawCohort:
        """Consume the result of raw_preflight.stage_all without another GET."""
        root = root.resolve(strict=True)
        names = tuple(spec.name for spec in canonical_inventory())
        if set(staged) != set(names):
            raise ValueError("incomplete or unexpected staged inventory")
        pins = []
        for name in names:
            path, size, digest = staged[name]
            if path.name != name or path.parent.resolve(strict=True) != root:
                raise ValueError("staged path outside canonical cohort")
            pins.append(RawPin(name, size, digest))
        cohort = cls(month, run_id, root, tuple(pins))
        for pin in cohort.pins:
            with cohort._open_regular(pin.name) as handle:
                cohort._verify(handle, pin)
        return cohort

    def identity_payload(self) -> dict:
        """Return the local digest preimage without reopening any ZIP."""
        return {
            "month": self.month,
            "run_id": self.run_id,
            "pins": [[p.name, p.size, p.sha256] for p in self.pins],
        }

    @property
    def identity(self) -> str:
        """Internal digest candidate; not a public receipt schema."""
        return hashlib.sha256(
            json.dumps(self.identity_payload(), sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

    @staticmethod
    def _verify(handle: BinaryIO, pin: RawPin) -> None:
        if os.fstat(handle.fileno()).st_size != pin.size:
            raise ValueError(f"cohort size changed: {pin.name}")
        handle.seek(0)
        if hashlib.file_digest(handle, "sha256").hexdigest() != pin.sha256:
            raise ValueError(f"cohort digest changed: {pin.name}")
        handle.seek(0)

    @contextmanager
    def open_verified(self, name: str) -> Iterator[BinaryIO]:
        """Use one descriptor for verification and consumption.

        Callers must discard derived results on failure. This detects persistent
        changes, not an adversarial writer that mutates and restores bytes
        during consumption. Run-owned staging is required; no remote claim.
        """
        pin = next((p for p in self.pins if p.name == name), None)
        if pin is None:
            raise ValueError("name not in cohort")
        with self._open_regular(name) as handle:
            self._verify(handle, pin)
            yield handle
            self._verify(handle, pin)

    @contextmanager
    def _open_regular(self, name: str) -> Iterator[BinaryIO]:
        path = self.root / name
        if not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError("cohort entry is not a regular file")
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        fd = os.open(path, flags)
        # Avoid stale BufferedReader bytes when the same descriptor is rehashed.
        with os.fdopen(fd, "rb", buffering=0) as handle:
            if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                raise ValueError("cohort descriptor is not a regular file")
            yield handle
