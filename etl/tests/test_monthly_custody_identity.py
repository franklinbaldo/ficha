"""The authorized monthly producer and consumers share the execution identity."""

from types import SimpleNamespace

import pytest

from ficha_etl import monthly_cohort_job, monthly_sharded
from ficha_etl.monthly_source_authorization import (
    _expected_source_run_id,
    require_custody_run_id,
)


@pytest.fixture
def clean_identity(monkeypatch):
    for name in ("FICHA_SOURCE_RUN_ID", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


@pytest.mark.parametrize(
    "env, expected",
    [
        ({"FICHA_SOURCE_RUN_ID": "local:test"}, "local:test"),
        ({"GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "2"}, "github:123:2"),
    ],
)
def test_explicit_custody_identity(clean_identity, env, expected):
    for name, value in env.items():
        clean_identity.setenv(name, value)
    assert require_custody_run_id() == expected


@pytest.mark.parametrize(
    "env, message",
    [
        ({}, "explicit execution identity"),
        ({"FICHA_SOURCE_RUN_ID": " "}, "explicit execution identity"),
        ({"GITHUB_RUN_ID": "123"}, "complete GitHub"),
        ({"GITHUB_RUN_ATTEMPT": "2", "FICHA_SOURCE_RUN_ID": "local:test"}, "complete GitHub"),
        (
            {
                "GITHUB_RUN_ID": "123",
                "GITHUB_RUN_ATTEMPT": "2",
                "FICHA_SOURCE_RUN_ID": "local:test",
            },
            "override",
        ),
        ({"GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "bad"}, "invalid GITHUB"),
    ],
)
def test_invalid_identity_before_production_or_artifact_read(
    tmp_path, clean_identity, env, message
):
    for name, value in env.items():
        clean_identity.setenv(name, value)

    def forbid(*args, **kwargs):
        pytest.fail("invalid identity must not reach acquisition, transport or authority")

    clean_identity.setattr(monthly_cohort_job, "produce_and_observe", forbid)
    clean_identity.setattr(monthly_sharded, "require_transported_binding", forbid)
    args = SimpleNamespace(
        descriptor=tmp_path / "pending.json", custody_dir=tmp_path, custody_authority=object()
    )
    with pytest.raises(ValueError, match=message):
        monthly_cohort_job.produce_and_authorize(
            args,
            client=None,
            checkpoint=tmp_path / "checkpoint.sqlite",
            consume=forbid,
            resolve_claims=forbid,
            authority=object(),
        )
    with pytest.raises(ValueError, match=message):
        monthly_sharded._require_publication_custody(args, "2026-07", {})
    assert not list(tmp_path.iterdir())


def test_legacy_identity_fallback_unchanged(clean_identity):
    assert _expected_source_run_id() is None
    clean_identity.setenv("GITHUB_RUN_ID", "123")
    assert _expected_source_run_id() == "github:123:1"
    clean_identity.setenv("FICHA_SOURCE_RUN_ID", "local:test")
    assert _expected_source_run_id() == "local:test"
