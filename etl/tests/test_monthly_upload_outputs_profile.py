"""Base output submission selects a wire profile, not custody authority."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from ficha_etl import monthly_sharded as monthly
from ficha_etl.shard_publish import ShardPublishError


@pytest.mark.parametrize(
    ("flag", "wire", "mapping", "case"),
    [
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "authorized"),
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "hold"),
        (True, "1.1.0", "cnpj_base_prefix_or_base36_mod_100_v1", "source"),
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
    descriptor = {"date": "2026-06"}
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
        assert seen == ["descriptor", "source", "custody", "IA_ACCESS_KEY", "IA_SECRET_KEY", "submit"]
