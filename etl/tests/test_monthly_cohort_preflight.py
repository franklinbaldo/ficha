"""Reject an inadmissible readback client before expensive monthly production."""

from argparse import Namespace

import httpx
import pytest

from ficha_etl import monthly_cohort_job as job
from ficha_etl.raw_readback import RawReadbackError


@pytest.mark.parametrize("authorize", [False, True])
@pytest.mark.parametrize("closed", [False, True])
def test_invalid_reader_stops_before_production(tmp_path, monkeypatch, authorize, closed):
    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)
    monkeypatch.delenv("GITHUB_RUN_ATTEMPT", raising=False)
    monkeypatch.setenv("FICHA_SOURCE_RUN_ID", "test:run:7")

    def forbid(*args, **kwargs):
        pytest.fail("invalid reader must stop before production or any I/O")

    monkeypatch.setattr(job.monthly_sharded, "command_produce", forbid)

    class Authority:
        confirm_bound = staticmethod(forbid)

    args = Namespace(
        skip_raw_upload=True,
        raw_cohort_dir=tmp_path / "raw",
        descriptor=tmp_path / "pending.json",
    )
    checkpoint = tmp_path / "checkpoint.sqlite"
    with httpx.Client(
        transport=httpx.MockTransport(forbid),
        trust_env=False,
        headers={} if closed else {"Authorization": "synthetic"},
    ) as client:
        if closed:
            client.close()
        message = "requires an open client" if closed else "requires an unauthenticated client"
        with pytest.raises(RawReadbackError, match=message):
            if authorize:
                job.produce_and_authorize(
                    args,
                    client=client,
                    checkpoint=checkpoint,
                    consume=forbid,
                    resolve_claims=forbid,
                    authority=Authority(),
                )
            else:
                job.produce_and_observe(args, client=client, checkpoint=checkpoint, consume=forbid)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "name",
    ["pending.json", "observation.json", "authorized.json", "alias", "dangling"],
)
def test_artifact_collision_stops_before_production(tmp_path, monkeypatch, name):
    def forbid(*args, **kwargs):
        pytest.fail("colliding artifact must stop before producer or any I/O")

    monkeypatch.setattr(job, "produce_and_observe", forbid)
    monkeypatch.setattr(job, "require_custody_run_id", lambda: "test:run:7")

    class Authority:
        confirm_bound = staticmethod(forbid)

    checkpoint = tmp_path / name
    if name in {"alias", "dangling"}:
        try:
            if name == "alias":
                checkpoint.symlink_to(tmp_path / "observation.json")
            else:
                (tmp_path / "observation.json").symlink_to(tmp_path / "missing")
        except OSError:
            pytest.skip("symlink creation unavailable")
    args = Namespace(descriptor=tmp_path / "pending.json")
    error = FileExistsError if name == "dangling" else ValueError
    pattern = "artifact already exists" if name == "dangling" else "checkpoint aliases"
    with pytest.raises(error, match=pattern):
        job.produce_and_authorize(
            args,
            client=None,
            checkpoint=checkpoint,
            consume=forbid,
            resolve_claims=forbid,
            authority=Authority(),
        )
    assert not (tmp_path / "pending.json").exists()
    assert not (tmp_path / "authorized.json").exists()


@pytest.mark.parametrize(
    "layout", ["direct", "checkpoint-symlink", "descriptor-symlink", "existing"]
)
def test_observation_checkpoint_alias_stops_before_production(tmp_path, monkeypatch, layout):
    def forbid(*args, **kwargs):
        pytest.fail("checkpoint alias must stop before production or readback")

    monkeypatch.setattr(job.monthly_sharded, "command_produce", forbid)
    monkeypatch.setattr(job, "consume_and_observe_descriptor_with_batch", forbid)

    descriptor = tmp_path / "pending.json"
    checkpoint = tmp_path / "checkpoint.sqlite"
    if layout in {"direct", "existing"}:
        checkpoint = descriptor
        if layout == "existing":
            descriptor.write_bytes(b"original pending bytes")
    else:
        try:
            if layout == "checkpoint-symlink":
                checkpoint.symlink_to(descriptor)
            else:
                descriptor.symlink_to(checkpoint)
        except OSError:
            pytest.skip("symlink creation unavailable")

    before = {
        p.name: (p.is_symlink(), p.read_bytes() if p.exists() else None)
        for p in tmp_path.iterdir()
    }
    args = Namespace(
        skip_raw_upload=True,
        raw_cohort_dir=tmp_path / "raw",
        descriptor=descriptor,
    )
    with httpx.Client(transport=httpx.MockTransport(forbid), trust_env=False) as client:
        with pytest.raises(ValueError, match="checkpoint aliases pending descriptor"):
            job.produce_and_observe(args, client=client, checkpoint=checkpoint, consume=forbid)

    after = {
        p.name: (p.is_symlink(), p.read_bytes() if p.exists() else None)
        for p in tmp_path.iterdir()
    }
    if after != before:
        pytest.fail("checkpoint alias changed the pending descriptor or created files")
