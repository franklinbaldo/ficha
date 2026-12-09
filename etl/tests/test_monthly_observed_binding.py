import hashlib
import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from ficha_etl.monthly_custody_artifact import persist_observed_binding, require_transported_binding
from ficha_etl.monthly_observed_binding import build_bound_envelope, require_bound_envelope
from ficha_etl.raw_cohort_readback import ReadbackObservation


@pytest.fixture
def production():
    source = {
        "schema": "ficha-parsed-source-receipt-binding-v1",
        "month": "2026-08",
        "run_id": "local:test",
        "local_cohort_sha256": "a" * 64,
        "raw_upload_status": "pending",
    }
    original = {
        "date": "2026-08",
        "source_attestation": source,
        "files": {"cnpjs": {"sha256": "b" * 64, "size": 42}},
        "lookups": {"municipios": {"sha256": "c" * 64}},
        "row_counts": {"cnpjs": 10},
    }
    pending = json.dumps(original, indent=2).encode()
    observation = SimpleNamespace(
        month="2026-08",
        run_id="local:test",
        cohort_sha256="a" * 64,
        descriptor_sha256=hashlib.sha256(pending).hexdigest(),
    )
    claims = {
        "schema": "ficha-raw-custody-receipt-v2",
        "status": "REMOTE_VERSION_CONFIRMED",
        "month": observation.month,
        "run_id": observation.run_id,
        "inventory_count": 37,
        "pin_set_sha256": "d" * 64,
        "cohort_witness_ref": "s",
        "remote_bytes_witness_ref": "r",
        "fence_witness_ref": "f",
        "authority_claim_ref": "auth",
        "pending_descriptor_sha256": observation.descriptor_sha256,
        "local_cohort_sha256": observation.cohort_sha256,
    }
    approved = dict(
        month=observation.month,
        run_id=observation.run_id,
        claims=deepcopy(claims),
        pending_sha256=observation.descriptor_sha256,
        cohort_sha256=observation.cohort_sha256,
    )

    class Authority:
        def confirm_bound(self, **request):
            return request == approved

    return pending, observation, claims, Authority()


def test_bound_envelope_roundtrip(production):
    pending, obs, claims, authority = production
    final = build_bound_envelope(pending, obs, claims, authority=authority)
    require_bound_envelope(pending, obs, final, authority=authority)
    assert json.loads(pending)["source_attestation"]["raw_upload_status"] == "pending"
    assert final["source_attestation"]["raw_upload_status"] == "complete"
    assert final["files"] == json.loads(pending)["files"]


@pytest.mark.parametrize(
    "change", ["output", "lookup", "count", "cohort", "run", "extra", "pending"]
)
def test_reject_envelope_changes(production, change):
    pending, obs, claims, authority = production
    final = build_bound_envelope(pending, obs, claims, authority=authority)
    if change == "output":
        final["files"]["cnpjs"]["sha256"] = "e" * 64
    elif change == "lookup":
        final["lookups"] = {}
    elif change == "count":
        final["row_counts"]["cnpjs"] = 10.0
    elif change == "cohort":
        final["source_attestation"]["local_cohort_sha256"] = "e" * 64
    elif change == "run":
        final["source_attestation"]["run_id"] = "other"
    elif change == "extra":
        final["unknown"] = True
    else:
        final["source_attestation"]["raw_upload_status"] = "pending"
    with pytest.raises(ValueError):
        require_bound_envelope(pending, obs, final, authority=authority)


def test_no_authority(production):
    pending, obs, claims, _ = production
    with pytest.raises(ValueError, match="authority unavailable"):
        build_bound_envelope(pending, obs, claims)


def test_reformatted_pending_is_not_same_bytes(production):
    pending, obs, claims, authority = production
    with pytest.raises(ValueError, match="does not bind"):
        build_bound_envelope(pending + b"\n", obs, claims, authority=authority)


def test_self_consistent_replacement_is_not_independently_approved(production):
    pending, obs, claims, authority = production
    replacement = json.loads(pending)
    replacement["files"]["cnpjs"]["sha256"] = "e" * 64
    pending = json.dumps(replacement).encode()
    obs.descriptor_sha256 = hashlib.sha256(pending).hexdigest()
    claims["pending_descriptor_sha256"] = obs.descriptor_sha256
    with pytest.raises(ValueError, match="did not confirm"):
        build_bound_envelope(pending, obs, claims, authority=authority)


def test_duplicate_pending_rejected(production):
    pending, obs, claims, authority = production
    pending = pending.replace(b'"date":', b'"date": "2026-08", "date":', 1)
    obs.descriptor_sha256 = hashlib.sha256(pending).hexdigest()
    claims["pending_descriptor_sha256"] = obs.descriptor_sha256
    with pytest.raises(ValueError, match="duplicate descriptor key"):
        build_bound_envelope(pending, obs, claims, authority=authority)


@pytest.mark.parametrize("allowed", [True, False])
def test_first_job_persists_separate_bound_artifacts(tmp_path, monkeypatch, production, allowed):
    from ficha_etl import monthly_cohort_job as job

    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)
    monkeypatch.delenv("GITHUB_RUN_ATTEMPT", raising=False)
    monkeypatch.setenv("FICHA_SOURCE_RUN_ID", "local:test")
    pending, obs, claims, authority = production
    path = tmp_path / "pending.json"
    args = SimpleNamespace(descriptor=path)
    observed = SimpleNamespace(
        pending_descriptor=pending,
        observation=ReadbackObservation(
            obs.month, obs.run_id, obs.cohort_sha256, obs.descriptor_sha256
        ),
        pins=(),
        batch=None,
    )
    calls = []

    def produce(*args, **kwargs):
        calls.append("produce")
        path.write_bytes(pending)
        return observed

    def resolve(value):
        assert value is observed
        calls.append("resolve")
        return claims

    class Refuse:
        def confirm_bound(self, **request):
            return False

    monkeypatch.setattr(job, "produce_and_observe", produce)
    options = dict(
        client=None,
        checkpoint=tmp_path / "checkpoint.sqlite",
        consume=None,
        resolve_claims=resolve,
        authority=authority if allowed else Refuse(),
    )
    if allowed:
        result = job.produce_and_authorize(args, **options)
        assert result == tmp_path / "authorized.json"
        envelope = json.loads(result.read_bytes())
        require_transported_binding(
            tmp_path, envelope, month=obs.month, run_id=obs.run_id, authority=authority
        )
        assert (tmp_path / "observation.json").exists()
    else:
        with pytest.raises(ValueError, match="did not confirm"):
            job.produce_and_authorize(args, **options)
        assert not (tmp_path / "authorized.json").exists()
        assert not (tmp_path / "observation.json").exists()
    assert path.read_bytes() == pending
    assert calls == ["produce", "resolve"]
    with pytest.raises(FileExistsError):
        job.produce_and_authorize(args, **options)
    assert calls == ["produce", "resolve"]


def test_pending_changed_during_authority_confirmation(tmp_path, production):
    pending, obs, claims, authority = production
    path = tmp_path / "pending.json"
    path.write_bytes(pending)
    observation = ReadbackObservation(
        obs.month, obs.run_id, obs.cohort_sha256, obs.descriptor_sha256
    )

    class MutatingAuthority:
        def confirm_bound(self, **request):
            approved = authority.confirm_bound(**request)
            path.write_bytes(pending + b"\n")
            return approved

    with pytest.raises(ValueError, match="changed during authority confirmation"):
        persist_observed_binding(
            tmp_path, pending, observation, claims, authority=MutatingAuthority()
        )
    assert path.read_bytes() == pending + b"\n"
    assert not (tmp_path / "authorized.json").exists()
    assert not (tmp_path / "observation.json").exists()
