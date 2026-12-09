"""Transport the observed pending descriptor and its separately authorized envelope."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

from .monthly_observed_binding import (
    ObservedCustodyAuthority,
    build_bound_envelope,
    require_bound_envelope,
)
from .raw_cohort_readback import ReadbackObservation


def _unique(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate observation key")
        result[key] = value
    return result


def _json_bytes(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, allow_nan=False).encode() + b"\n"


def _write_new(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        stream.write(data)


def persist_observed_binding(
    directory: Path,
    pending: bytes,
    observation: ReadbackObservation,
    claims: dict,
    *,
    authority: ObservedCustodyAuthority | None = None,
) -> Path:
    """The producer already wrote pending.json; never replace it or an old envelope."""
    if (directory / "pending.json").read_bytes() != pending:
        raise ValueError("pending artifact differs from observed production")
    envelope = build_bound_envelope(pending, observation, claims, authority=authority)
    if (directory / "pending.json").read_bytes() != pending:
        raise ValueError("pending artifact changed during authority confirmation")
    _write_new(directory / "observation.json", _json_bytes(asdict(observation)))
    target = directory / "authorized.json"
    _write_new(target, _json_bytes(envelope))
    return target


def require_transported_binding(
    directory: Path,
    descriptor: dict,
    *,
    month: str,
    run_id: str | None,
    authority: ObservedCustodyAuthority | None = None,
) -> None:
    """Use the actual descriptor being consumed, not a second substitute descriptor."""
    pending = (directory / "pending.json").read_bytes()
    fields = json.loads((directory / "observation.json").read_bytes(), object_pairs_hook=_unique)
    names = {"month", "run_id", "cohort_sha256", "descriptor_sha256"}
    if (
        not isinstance(fields, dict)
        or set(fields) != names
        or any(type(fields[key]) is not str or not fields[key] for key in names)
    ):
        raise ValueError("invalid observation artifact")
    if not run_id or fields["month"] != month or fields["run_id"] != run_id:
        raise ValueError("custody artifact belongs to another execution attempt")
    for key in ("cohort_sha256", "descriptor_sha256"):
        if len(fields[key]) != 64 or any(c not in "0123456789abcdef" for c in fields[key]):
            raise ValueError("invalid observation digest")
    require_bound_envelope(pending, ReadbackObservation(**fields), descriptor, authority=authority)
