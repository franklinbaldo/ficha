"""Reject an inadmissible readback client before expensive monthly production."""

from argparse import Namespace

import httpx
import pytest

from ficha_etl import monthly_cohort_job as job
from ficha_etl.raw_readback import RawReadbackError


@pytest.mark.parametrize("authorize", [False, True])
def test_invalid_reader_stops_before_production(tmp_path, monkeypatch, authorize):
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
        headers={"Authorization": "synthetic"},
    ) as client:
        with pytest.raises(RawReadbackError, match="requires an unauthenticated client"):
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
                job.produce_and_observe(
                    args, client=client, checkpoint=checkpoint, consume=forbid
                )
    assert not list(tmp_path.iterdir())
