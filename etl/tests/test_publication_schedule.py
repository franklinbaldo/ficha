from __future__ import annotations

import json
from pathlib import Path

import pytest

from ficha_etl.publication_schedule import (
    PublicationGapError,
    main,
    next_publication_month,
    parse_available_months,
)


def test_current_before_baseline_starts_at_2026_06() -> None:
    assert (
        next_publication_month(
            "2026-04",
            ["2026-05", "2026-06", "2026-07", "2026-08"],
        )
        == "2026-06"
    )


def test_after_baseline_advances_exactly_one_month() -> None:
    available = ["2026-06", "2026-07", "2026-08"]
    assert next_publication_month("2026-06", available) == "2026-07"
    assert next_publication_month("2026-07", available) == "2026-08"


def test_noop_when_upstream_has_not_reached_expected_month() -> None:
    assert next_publication_month("2026-08", ["2026-06", "2026-07", "2026-08"]) is None


def test_missing_expected_month_never_allows_jump_to_later_snapshot() -> None:
    with pytest.raises(PublicationGapError, match="expected next publication 2026-07"):
        next_publication_month("2026-06", ["2026-06", "2026-08"])


def test_missing_baseline_with_later_months_is_a_gap() -> None:
    with pytest.raises(PublicationGapError, match="expected next publication 2026-06"):
        next_publication_month("2026-04", ["2026-05", "2026-07", "2026-08"])


def test_parser_tolerates_human_output_and_deduplicates() -> None:
    assert parse_available_months("oldest=2023-05 newest=2026-08\n2026-06\n2026-07 2026-08\n") == (
        "2023-05",
        "2026-06",
        "2026-07",
        "2026-08",
    )


def _write_legacy(directory: Path, month: str = "2026-07") -> None:
    (directory / "manifest.json").write_text(
        json.dumps({"current": month, "snapshots": [{"date": month}]}),
        encoding="utf-8",
    )


def _write_v11(directory: Path, month: str) -> None:
    from ficha_etl.manifest import (
        CompanyShardIdentity,
        finalize_sharded_snapshot_entry,
        update_manifest,
    )

    shards = [
        CompanyShardIdentity(
            shard=f"{number:02d}",
            name=f"wire-1.1/companies-{number:02d}.zip",
            size=100 + number,
            sha1=f"{number + 1:040x}",
        )
        for number in range(100)
    ]
    entry = finalize_sharded_snapshot_entry(
        {
            "date": month,
            "files": {
                "lookups": {
                    "url": f"https://archive.org/download/ficha-{month}/lookups.json",
                    "size": 100,
                    "sha256": "a" * 64,
                }
            },
        },
        shards,
        namespace="wire-1.1/",
    )
    update_manifest(directory / "manifest-atomic-v1.1.json", entry, opt_in_v11=True)


def test_profile_cli_progression(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _write_legacy(tmp_path)
    available = tmp_path / "available.txt"
    available.write_text("2026-08 2026-09 2026-10", encoding="utf-8")
    args = ["--manifest-dir", str(tmp_path), "--available-file", str(available)]
    for current, expected in [
        (None, "2026-08"),
        ("2026-08", "2026-09"),
        ("2026-09", "2026-10"),
        ("2026-10", ""),
    ]:
        if current is not None:
            _write_v11(tmp_path, current)
        assert main([*args, "--opt-in-v11"]) == 0
        assert capsys.readouterr().out.strip() == expected
    assert main(args) == 0
    assert capsys.readouterr().out.strip() == "2026-08"


@pytest.mark.parametrize("mutation", ["invalid-json", "wrong-current", "wrong-wire", "empty"])
def test_profile_cli_refuses_corruption(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], mutation: str
) -> None:
    _write_legacy(tmp_path)
    _write_v11(tmp_path, "2026-08")
    index = tmp_path / "manifest-atomic-v1.1.json"
    data = json.loads(index.read_text(encoding="utf-8"))
    if mutation == "wrong-current":
        data["current"] = "2026-09"
    elif mutation == "wrong-wire":
        data["snapshots"][0]["files"]["companies"]["schema_version"] = "1.0.0"
    elif mutation == "empty":
        data["snapshots"] = []
    index.write_text("{" if mutation == "invalid-json" else json.dumps(data), encoding="utf-8")
    available = tmp_path / "available.txt"
    available.write_text("2026-08 2026-09", encoding="utf-8")
    args = ["--manifest-dir", str(tmp_path), "--opt-in-v11", "--available-file", str(available)]
    with pytest.raises(ValueError):
        main(args)
    assert capsys.readouterr().out == ""


def test_profile_cli_gap_and_explicit_current(tmp_path: Path) -> None:
    _write_legacy(tmp_path)
    _write_v11(tmp_path, "2026-08")
    available = tmp_path / "available.txt"
    available.write_text("2026-08 2026-10", encoding="utf-8")
    args = ["--available-file", str(available)]
    with pytest.raises(PublicationGapError):
        main([*args, "--manifest-dir", str(tmp_path), "--opt-in-v11"])
    with pytest.raises(SystemExit) as error:
        main([*args, "--current", "2026-07", "--opt-in-v11"])
    assert error.value.code == 2
    assert main([*args, "--current", "2026-07"]) == 0


@pytest.mark.parametrize(
    "prefix",
    [
        '"current":"2026-09",',
        '"extra":{"x":1,"x":2},',
        '"extra":NaN,',
        '"extra":Infinity,',
        '"extra":-Infinity,',
        '"extra":1e999,',
    ],
)
def test_v11_manifest_strict_json_shared_by_selector_and_writer(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], prefix: str
) -> None:
    from ficha_etl.manifest import update_manifest

    _write_legacy(tmp_path)
    _write_v11(tmp_path, "2026-08")
    index = tmp_path / "manifest-atomic-v1.1.json"
    valid = index.read_text(encoding="utf-8")
    snapshot = json.loads(valid)["snapshots"][0]
    invalid = ("{" + prefix + valid[1:]).encode("utf-8")
    index.write_bytes(invalid)
    available = tmp_path / "available.txt"
    available.write_text("2026-08 2026-09", encoding="utf-8")
    args = ["--manifest-dir", str(tmp_path), "--opt-in-v11", "--available-file", str(available)]
    with pytest.raises(ValueError):
        main(args)
    assert capsys.readouterr().out == ""
    with pytest.raises(ValueError):
        update_manifest(index, snapshot, opt_in_v11=True)
    assert index.read_bytes() == invalid


@pytest.mark.parametrize("month", ["２０２６-08", "٢٠٢٦-08", "2０26-08"])
def test_schedule_rejects_non_ascii_year(month: str) -> None:
    assert parse_available_months(f"2026-08 {month}") == ("2026-08",)
    with pytest.raises(ValueError, match="current must be YYYY-MM"):
        next_publication_month(month, ["2026-09"])
    with pytest.raises(ValueError, match="invalid available months"):
        next_publication_month("2026-07", [month])
