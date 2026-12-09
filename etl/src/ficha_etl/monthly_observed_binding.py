"""Bind a custody envelope to the exact observed pending production (#433)."""

from __future__ import annotations

import hashlib
import json
from typing import TYPE_CHECKING, Protocol

from .monthly_raw_custody_authorization import _require_raw_custody_authorization

if TYPE_CHECKING:
    from .raw_cohort_readback import ReadbackObservation


class ObservedCustodyAuthority(Protocol):
    """Independent authority; must verify both identities against its own state."""

    def confirm_bound(
        self,
        *,
        month: str,
        run_id: str,
        claims: dict,
        pending_sha256: str,
        cohort_sha256: str,
    ) -> bool: ...


def _unique_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate descriptor key")
        result[key] = value
    return result


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _expected_envelope(
    pending: bytes, observation: ReadbackObservation, claims: dict
) -> dict:
    original = json.loads(pending, object_pairs_hook=_unique_object)
    if not isinstance(original, dict):
        raise ValueError("pending descriptor is not an object")
    source = original.get("source_attestation")
    digest = hashlib.sha256(pending).hexdigest()
    if (
        "raw_custody" in original
        or original.get("date") != observation.month
        or not isinstance(source, dict)
        or source.get("schema") != "ficha-parsed-source-receipt-binding-v1"
        or source.get("month") != observation.month
        or source.get("run_id") != observation.run_id
        or source.get("local_cohort_sha256") != observation.cohort_sha256
        or source.get("raw_upload_status") != "pending"
        or digest != observation.descriptor_sha256
        or claims.get("pending_descriptor_sha256") != digest
        or claims.get("local_cohort_sha256") != observation.cohort_sha256
    ):
        raise ValueError("custody envelope does not bind observed pending production")
    # Only these two fields may change; retain every output pin and extra field.
    source["raw_upload_status"] = "complete"
    original["raw_custody"] = json.loads(_canonical(claims))
    _canonical(original)  # Reject nonfinite numbers anywhere in the descriptor.
    return original


class _BoundAuthority:
    def __init__(
        self, authority: ObservedCustodyAuthority, observation: ReadbackObservation
    ) -> None:
        self.authority = authority
        self.observation = observation

    def confirm(self, *, month: str, run_id: str, claims: dict) -> bool:
        return self.authority.confirm_bound(
            month=month,
            run_id=run_id,
            claims=json.loads(_canonical(claims)),
            pending_sha256=self.observation.descriptor_sha256,
            cohort_sha256=self.observation.cohort_sha256,
        )


def require_bound_envelope(
    pending: bytes,
    observation: ReadbackObservation,
    envelope: dict,
    *,
    authority: ObservedCustodyAuthority | None = None,
) -> None:
    """Recheck the same binding at every derived upload/finalization boundary.

    Observation and pending bytes may be transported as untrusted artifacts.
    The independent authority must not infer approval from them or the claims.
    """
    claims = envelope.get("raw_custody")
    if not isinstance(claims, dict):
        raise ValueError("bound envelope requires raw custody claims")
    expected = _expected_envelope(pending, observation, claims)
    if _canonical(expected) != _canonical(envelope):
        raise ValueError("envelope changes observed production fields")
    _require_raw_custody_authorization(
        observation.month,
        expected,
        authority=None if authority is None else _BoundAuthority(authority, observation),
    )


def build_bound_envelope(
    pending: bytes,
    observation: ReadbackObservation,
    claims: dict,
    *,
    authority: ObservedCustodyAuthority | None = None,
) -> dict:
    """Return a separate envelope only after independent confirmation."""
    envelope = _expected_envelope(pending, observation, claims)
    require_bound_envelope(pending, observation, envelope, authority=authority)
    return envelope
