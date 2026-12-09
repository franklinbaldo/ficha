"""Base output submission selects a wire profile, not custody authority."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from ficha_etl import monthly_sharded as monthly
from ficha_etl.shard_publish import ShardPublishError


def _descriptor() -> dict:
    return {
        "date": "2026-06",
        "files": {
            "lookups": {
                "url": "https://archive.org/download/ficha-2026-06/lookups.json",
                "size": 1024 * 1024,
                "sha256": "a" * 64,
            }
        },
    }


@pytest.mark.parametrize(
    ("flag", "wire", "mapping", "case"),
    [
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "authorized"),
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "hold"),
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "source"),
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "oversized"),
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "wrong-month"),
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "sharded"),
        (True, "1.1.0", "cnpj_base_prefix_2", "wrong-profile"),
        (True, "1.0.0", "cnpj_base_prefix_2", "wrong-profile"),
        (False, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "wrong-profile"),
        (False, "1.0.0", "cnpj_base_prefix_2", "authorized"),
    ],
)
def test_upload_outputs_profile_preserves_custody(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    flag: bool,
    wire: str,
    mapping: str,
    case: str,
) -> None:
    monkeypatch.setattr(monthly, "COMPANIES_WIRE_VERSION", wire)
    monkeypatch.setattr(monthly, "COMPANIES_SHARD_BY", mapping)
    descriptor = _descriptor()
    pin = descriptor["files"]["lookups"]
    if case == "oversized":
        pin["size"] += 1
    elif case == "wrong-month":
        pin["url"] = "https://archive.org/download/ficha-2026-07/lookups.json"
    elif case == "sharded":
        pin["shards"] = []
    descriptor_path = tmp_path / "descriptor.json"
    output_dir = tmp_path / "output"
    seen = []

    def load(path, month):
        assert path == descriptor_path
        assert month == "2026-06"
        seen.append("descriptor")
        return descriptor

    def source(month, output, payload):
        assert (month, output, payload) == ("2026-06", output_dir, descriptor)
        seen.append("source")
        if case == "source":
            raise ValueError("source rejected")

    def custody(month, payload):
        assert (month, payload) == ("2026-06", descriptor)
        seen.append("custody")

    def secret(name):
        seen.append(name)
        return "offline"

    def submit(month, output, payload, *, access_key, secret_key):
        assert case == "authorized"
        assert (month, output, payload) == ("2026-06", output_dir, descriptor)
        assert access_key == secret_key == "offline"
        seen.append("submit")
        return SimpleNamespace(upload=(), reuse=())

    monkeypatch.setattr(monthly, "_load_descriptor", load)
    monkeypatch.setattr(monthly, "_require_source_attestation", source)
    if case != "hold":
        monkeypatch.setattr(monthly, "_require_raw_custody_authorization", custody)
    monkeypatch.setattr(monthly, "_require_secret", secret)
    monkeypatch.setattr(monthly, "submit_outputs_fail_closed", submit)

    argv = [
        "upload-outputs",
        "--month",
        "2026-06",
        "--descriptor",
        str(descriptor_path),
        "--output-dir",
        str(output_dir),
    ]
    if flag:
        argv.append("--opt-in-v11")
    if case == "wrong-profile":
        with pytest.raises(ShardPublishError):
            monthly.main(argv)
        assert seen == []
    elif case in ("oversized", "wrong-month", "sharded"):
        with pytest.raises(ValueError, match="invalid opt-in 1.1 lookup pin"):
            monthly.main(argv)
        assert seen == ["descriptor"]
    elif case == "source":
        with pytest.raises(ValueError, match="source rejected"):
            monthly.main(argv)
        assert seen == ["descriptor", "source"]
    elif case == "hold":
        with pytest.raises(ValueError, match="raw custody v2 required"):
            monthly.main(argv)
        assert seen == ["descriptor", "source"]
    else:
        assert monthly.main(argv) == 0
        assert seen == [
            "descriptor",
            "source",
            "custody",
            "IA_ACCESS_KEY",
            "IA_SECRET_KEY",
            "submit",
        ]


@pytest.mark.parametrize(
    ("wire", "mapping", "local", "error"),
    [
        ("1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", True, None),
        (
            "1.1.0",
            "cnpj_base_prefix_or_base36_mod_100_v1",
            True,
            "invalid opt-in 1.1 lookup pin",
        ),
        ("1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", False, "skip-raw-upload"),
        ("1.0.0", "cnpj_base_prefix_2", True, "requires Protobuf 1.1"),
        ("1.1.0", "cnpj_base_prefix_2", True, "requires Protobuf 1.1"),
    ],
)
def test_opt_in_produce_is_explicit_and_local_only(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    wire: str,
    mapping: str,
    local: bool,
    error: str | None,
) -> None:
    monkeypatch.setattr(monthly, "COMPANIES_WIRE_VERSION", wire)
    monkeypatch.setattr(monthly, "COMPANIES_SHARD_BY", mapping)
    seen = []
    descriptor = _descriptor()
    descriptor["source_attestation"] = {"raw_upload_status": "pending"}
    if error == "invalid opt-in 1.1 lookup pin":
        descriptor["files"]["lookups"]["size"] += 1
    output_dir = tmp_path / "output"
    descriptor_path = tmp_path / "descriptor.json"

    def receipt(path, payload):
        assert payload["status"] == "failed"
        seen.append("receipt")

    def transform(month, **kwargs):
        assert month == "2026-06"
        assert kwargs["output_dir"] == output_dir
        seen.append("transform")

    def gate(*args):
        seen.append("gate")

    def build(month, output):
        assert (month, output) == ("2026-06", output_dir)
        seen.append("build")
        return descriptor

    def bind(month, output, payload):
        assert (month, output, payload) == ("2026-06", output_dir, descriptor)
        seen.append("bind")

    def write(path, payload):
        assert path == descriptor_path
        assert payload["source_attestation"]["raw_upload_status"] == "pending"
        seen.append("write")

    def forbidden(*args, **kwargs):
        pytest.fail("opt-in produce must not request credentials or upload")

    monkeypatch.setattr(monthly, "_write_receipt", receipt)
    monkeypatch.setattr(monthly.transform, "transform_snapshot", transform)
    monkeypatch.setattr(monthly, "run_monthly_gate", gate)
    monkeypatch.setattr(monthly, "build_production_descriptor", build)
    monkeypatch.setattr(monthly, "_bind_source_receipt", bind)
    monkeypatch.setattr(monthly, "write_production_descriptor", write)
    monkeypatch.setattr(monthly, "_require_secret", forbidden)
    monkeypatch.setattr(monthly.upload, "stream_raw_zips_to_ia", forbidden)

    argv = [
        "produce",
        "--opt-in-v11",
        "--month",
        "2026-06",
        "--output-dir",
        str(output_dir),
        "--descriptor",
        str(descriptor_path),
    ]
    if local:
        argv.append("--skip-raw-upload")
    if error == "invalid opt-in 1.1 lookup pin":
        with pytest.raises(ValueError, match=error):
            monthly.main(argv)
        assert seen == ["receipt", "transform", "gate", "build"]
    elif error is not None:
        with pytest.raises(ShardPublishError, match=error):
            monthly.main(argv)
        assert seen == []
    else:
        assert monthly.main(argv) == 0
        assert seen == ["receipt", "transform", "gate", "build", "bind", "write"]
