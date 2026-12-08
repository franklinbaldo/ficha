"""Compare real monthly and historical ZIP callers on one offline synthetic corpus.

Run from etl/: uv run python bench/ab_zip_admission.py
No time or memory threshold: report observations, not an adoption gate.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

import duckdb

MONTH = "2026-04"
PART = 1
SCRIPT = Path(__file__).resolve()
ETL = SCRIPT.parents[1]


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def freeze_corpus(source: Path, rows_per_part: int) -> dict:
    sys.path.insert(0, str(ETL))
    from tests.test_transform import (
        ESTABELECIMENTO_ROWS,
        _build_full_fixture_zips,
        _zip_with_csv,
    )

    _build_full_fixture_zips(source)
    for part in range(10):
        rows = list(ESTABELECIMENTO_ROWS) if part == 0 else []
        for index in range(rows_per_part):
            row = list(ESTABELECIMENTO_ROWS[0])
            row[1] = f"{1000 + part * rows_per_part + index:04}"
            row[15] = str(1000 + part * rows_per_part + index)
            rows.append(tuple(row))
        _zip_with_csv(source / f"Estabelecimentos{part}.zip", "shared.csv", rows)
    inventory = {}
    for path in sorted(source.glob("*.zip")):
        with zipfile.ZipFile(path) as archive:
            entries = [(entry.filename, archive.read(entry)) for entry in archive.infolist()]
        with zipfile.ZipFile(path, "w") as archive:
            for name, data in entries:
                info = zipfile.ZipInfo(name)
                info.create_system = 3
                info.compress_type = zipfile.ZIP_DEFLATED
                archive.writestr(info, data)
        inventory[path.name] = {
            "sha256": digest(path),
            "zip_bytes": path.stat().st_size,
            "csv_bytes": sum(len(data) for _, data in entries),
        }
    if len(inventory) != 37:
        raise RuntimeError("expected canonical 37-ZIP fixture")
    return inventory


def worker(source: Path, root: Path, route: str, mode: str) -> None:
    sys.path.insert(0, str(ETL))
    from ficha_etl import canonical_history, fetcher, transform
    from tests.test_transform import _ZipDirFetcher

    root.mkdir(exist_ok=False)
    started = time.monotonic()
    if route == "monthly":
        transform.transform_snapshot(
            MONTH,
            cache_dir=root / "cache",
            output_dir=root / "output",
            chain=fetcher.ChainedFetcher(fetchers=[_ZipDirFetcher(source)]),
            skip_unimplemented=False,
            reject_empty_estabelecimentos=True,
            admission_mode=mode,
        )
        receipt = json.loads(
            (root / "evidence" / "monthly-estabelecimento-source-bag.json").read_text()
        )
        if receipt["status"] != "ok" or len(receipt["parts"]) != 10:
            raise RuntimeError("invalid monthly source-bag receipt")
        evidence = {
            "receipt": receipt,
            "lookups": json.loads((root / "output" / "lookups.json").read_text()),
        }
    else:
        result = canonical_history.run_historical_shadow(
            MONTH,
            PART,
            root,
            zip_override=source / f"Estabelecimentos{PART}.zip",
            sample_size=10,
            admission_mode=mode,
        )
        if result.reused or result.manifest["status"] != "ok":
            raise RuntimeError("historical benchmark must execute a fresh transform")
        code = result.manifest["code"]
        if (code.get("zip_admission_mode") == "b") != (mode == "b"):
            raise RuntimeError("historical admission fingerprint does not match arm")
        evidence = {
            key: result.manifest["source"][key]["sha256"] for key in ("zip", "csv")
        }
    (root / "benchmark_result.json").write_text(
        json.dumps({"caller_seconds": time.monotonic() - started, "evidence": evidence})
    )


def outputs(root: Path) -> dict[Path, Path]:
    return {path.relative_to(root): path for path in sorted(root.rglob("*.parquet"))}


def compare(left: Path, right: Path) -> None:
    a, b = outputs(left), outputs(right)
    if not a or a.keys() != b.keys():
        raise RuntimeError("Parquet inventory differs or is empty")
    with duckdb.connect() as con:
        for relative in a:
            paths = [str(a[relative]), str(b[relative])]
            schemas = [
                con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [path]).fetchall()
                for path in paths
            ]
            if schemas[0] != schemas[1]:
                raise RuntimeError(f"schema differs: {relative}")
            for order in (paths, paths[::-1]):
                difference = con.execute(
                    "SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)",
                    order,
                ).fetchone()
                if difference is not None:
                    raise RuntimeError(f"row bag differs: {relative}")
    evidence = [
        json.loads((root / "benchmark_result.json").read_text())["evidence"]
        for root in (left, right)
    ]
    if evidence[0] != evidence[1]:
        raise RuntimeError("source evidence differs")


def benchmark(root: Path, rows_per_part: int) -> dict:
    source = root / "source"
    inventory = freeze_corpus(source, rows_per_part)
    env = {
        **os.environ,
        "FICHA_DROP_ZIPS_AFTER_LOAD": "0",
        "FICHA_THREADS": "1",
    }
    runs = []
    medians = {}
    for route in ("monthly", "historical"):
        baseline = None
        for index, mode in enumerate("abba"):
            dest = root / f"{route}-{index}-{mode}"
            metrics = root / f"{route}-{index}-{mode}.json"
            subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT.with_name("run_with_peaks.py")),
                    "--json",
                    str(metrics),
                    "--interval",
                    "0.02",
                    "--watch",
                    f"attempt={dest}",
                    "--",
                    sys.executable,
                    str(SCRIPT),
                    "--worker",
                    route,
                    mode,
                    str(source),
                    str(dest),
                ],
                check=True,
                env=env,
            )
            if baseline is None:
                baseline = dest
            else:
                compare(baseline, dest)
            if any(digest(source / name) != entry["sha256"] for name, entry in inventory.items()):
                raise RuntimeError("source corpus changed")
            observed = json.loads(metrics.read_text())
            result = json.loads((dest / "benchmark_result.json").read_text())
            runs.append(
                {
                    "route": route,
                    "mode": mode,
                    "caller_seconds": result["caller_seconds"],
                    "process_seconds": observed["wall_seconds"],
                    "rss_peak_mib": observed["child_rss_peak_mib"],
                    "attempt_peak_bytes": observed["watched_peak_bytes"]["attempt"],
                    "attempt_final_bytes": observed["watched_final_bytes"]["attempt"],
                    "parquet_bytes": sum(p.stat().st_size for p in outputs(dest).values()),
                }
            )
        for mode in ("a", "b"):
            subset = [r for r in runs if r["route"] == route and r["mode"] == mode]
            medians[f"{route}-{mode}"] = {
                key: statistics.median(r[key] for r in subset)
                for key in (
                    "caller_seconds",
                    "process_seconds",
                    "rss_peak_mib",
                    "attempt_peak_bytes",
                    "attempt_final_bytes",
                    "parquet_bytes",
                )
                if all(r[key] is not None for r in subset)
            }
    return {
        "python": sys.version,
        "duckdb": duckdb.__version__,
        "rows_per_estabelecimento_part": rows_per_part,
        "source_inventory": inventory,
        "source_zip_bytes": sum(entry["zip_bytes"] for entry in inventory.values()),
        "source_csv_bytes": sum(entry["csv_bytes"] for entry in inventory.values()),
        "historical_source": inventory[f"Estabelecimentos{PART}.zip"],
        "order_per_route": "abba",
        "disk_sample_seconds": 0.02,
        "disk_scope": "attempt tree, logical bytes incl. scratch; shared source excluded",
        "parity": "schema + bilateral EXCEPT ALL + source evidence",
        "runs": runs,
        "medians": medians,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows-per-part", type=int, default=256)
    parser.add_argument("--worker", nargs=4, metavar=("ROUTE", "MODE", "SOURCE", "ROOT"))
    args = parser.parse_args()
    if args.worker:
        route, mode, source, root = args.worker
        worker(Path(source), Path(root), route, mode)
        return
    if not 1 <= args.rows_per_part <= 900:
        parser.error("--rows-per-part must be 1..900 (unique four-digit fixture orders)")
    with tempfile.TemporaryDirectory(prefix="ficha-zip-ab-") as temporary:
        report = benchmark(Path(temporary), args.rows_per_part)
    print("ZIP_ADMISSION_AB " + json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
