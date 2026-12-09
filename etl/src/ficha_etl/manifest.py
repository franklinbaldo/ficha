"""Geração do descriptor de produção e do manifest público.

A identidade de um snapshot nasce enquanto os bytes ainda são locais. O
``production descriptor`` registra ``size + sha1 + sha256`` e row counts antes
de qualquer upload. A promoção posterior só acrescenta os shards de
``companies`` já produzidos/verificados e publica exatamente essa identidade.

O SHA-1 é o checksum operacional comparável diretamente com o catálogo do
Internet Archive; o SHA-256 continua disponível como digest forte para
consumidores. A identidade semântica dos shards segue validada separadamente
pelo ``MaterializationSpec``.

Schema público: web/src/schemas/v1/manifest.ts.
"""

from __future__ import annotations

import copy
import datetime
import hashlib
import json
import logging
import os
import re
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import duckdb
import httpx

from .cnpj import SHARD_BY
from .manifest_json import loads_strict_manifest
from .pack import SCHEMA_VERSION as COMPANIES_SCHEMA_VERSION
from .mirror import (
    companies_shard_url,
    lookup_parquet_url,
    lookups_url,
    parquet_url,
    raw_file_url,
)
from .shard_remote import PUBLIC_COMPANIES_GEOMETRY
from .transform import _LOOKUP_KINDS

log = logging.getLogger(__name__)

_HTTP_TIMEOUT = httpx.Timeout(connect=15.0, read=30.0, write=15.0, pool=15.0)

SCHEMA_VERSION = "1.0.0"
GENERATOR = "ficha-etl"


@dataclass(frozen=True)
class CompanyShardIdentity:
    """Identidade de bytes já fechada de um ``companies-NN.zip``."""

    shard: str
    name: str
    size: int
    sha1: str


def _sha1(path: Path) -> str:
    """SHA-1 hex operacional de um arquivo local (leitura em blocos de 64 KB)."""
    h = hashlib.sha1(usedforsecurity=False)
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65_536), b""):
            h.update(chunk)
    return h.hexdigest()


def _sha256(path: Path) -> str:
    """SHA-256 hex de um arquivo local (leitura em blocos de 64 KB)."""
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65_536), b""):
            h.update(chunk)
    return h.hexdigest()


def _row_count(parquet_path: Path) -> int:
    """Conta linhas de um Parquet via DuckDB (leitura local, sem copiar)."""
    con = duckdb.connect()
    try:
        return con.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet_path}')").fetchone()[0]
    finally:
        con.close()


def _file_entry(path: Path, url: str) -> dict:
    return {
        "url": url,
        "sha1": _sha1(path),
        "sha256": _sha256(path),
        "size": path.stat().st_size,
    }


def _is_lower_hex(value: str, length: int) -> bool:
    return len(value) == length and all(char in "0123456789abcdef" for char in value)


def _companies_sharded_entry(
    month: str,
    shards: Iterable[CompanyShardIdentity],
    *,
    namespace: str = "",
) -> dict:
    """Build an index from 100 byte identities without renaming remote artifacts."""
    if namespace not in ("", "wire-1.1/"):
        raise ValueError(f"unsupported companies namespace: {namespace!r}")
    geometry = PUBLIC_COMPANIES_GEOMETRY
    by_prefix: dict[str, CompanyShardIdentity] = {}
    for shard in shards:
        prefix = geometry.validate_prefix(shard.shard)
        if prefix in by_prefix:
            raise ValueError(f"duplicate companies shard: {prefix}")
        expected_name = namespace + geometry.shard_name(prefix)
        if shard.name != expected_name:
            raise ValueError(
                f"companies shard {prefix}: artifact name {shard.name!r} != {expected_name!r}"
            )
        if shard.size <= 0:
            raise ValueError(f"companies shard {prefix}: artifact size must be positive")
        if not _is_lower_hex(shard.sha1, 40):
            raise ValueError(f"companies shard {prefix}: invalid sha1")
        by_prefix[prefix] = shard

    expected = list(geometry.prefixes())
    missing = [prefix for prefix in expected if prefix not in by_prefix]
    extra = sorted(set(by_prefix) - set(expected))
    if missing or extra:
        raise ValueError(f"incomplete companies shards: missing={missing} extra={extra}")

    return {
        "shard_by": SHARD_BY,
        "schema_version": COMPANIES_SCHEMA_VERSION,
        "shards": [
            {
                "shard": prefix,
                "url": companies_shard_url(month, by_prefix[prefix].name),
                "sha1": by_prefix[prefix].sha1,
                "size": by_prefix[prefix].size,
            }
            for prefix in expected
        ],
    }


def build_production_descriptor(month: str, output_dir: Path) -> dict:
    """Fecha a identidade dos outputs locais antes de qualquer upload.

    O resultado já contém tudo que é imutável no snapshot exceto os shards de
    ``companies``, cuja identidade nasce individualmente quando cada ZIP é
    materializado. Ele deve ser persistido imediatamente pela orquestração.
    Nenhuma etapa posterior deve recalcular o SHA esperado a partir do remoto.
    """
    cnpjs = output_dir / "cnpjs.parquet"
    cnpj_contatos = output_dir / "cnpj_contatos.parquet"
    cnpj_cnaes = output_dir / "cnpj_cnaes.parquet"
    raizes = output_dir / "raizes.parquet"
    socios = output_dir / "socios.parquet"
    enderecos = output_dir / "enderecos.parquet"
    pessoas = output_dir / "pessoas.parquet"
    lookups = output_dir / "lookups.json"

    required = (
        cnpjs,
        cnpj_contatos,
        cnpj_cnaes,
        raizes,
        socios,
        enderecos,
        pessoas,
        lookups,
    )
    for path in required:
        if not path.exists():
            raise FileNotFoundError(f"arquivo ausente para descriptor: {path}")

    for kind in _LOOKUP_KINDS:
        parquet_path = output_dir / "lookups" / f"{kind}.parquet"
        if not parquet_path.exists():
            raise FileNotFoundError(f"arquivo ausente para descriptor: {parquet_path}")

    log.info("computing row counts for %s", month)
    row_counts = {
        "cnpjs": _row_count(cnpjs),
        "cnpj_contatos": _row_count(cnpj_contatos),
        "cnpj_cnaes": _row_count(cnpj_cnaes),
        "raizes": _row_count(raizes),
        "socios": _row_count(socios),
        "enderecos": _row_count(enderecos),
        "pessoas": _row_count(pessoas),
    }
    log.info("row counts: %s", row_counts)

    log.info("computing SHA-1 + SHA-256 hashes for local snapshot files")
    files: dict[str, object] = {
        "cnpjs": _file_entry(cnpjs, parquet_url(month, "cnpjs")),
        "cnpj_contatos": _file_entry(cnpj_contatos, parquet_url(month, "cnpj_contatos")),
        "cnpj_cnaes": {
            **_file_entry(cnpj_cnaes, parquet_url(month, "cnpj_cnaes")),
            "sort": ["cnae_codigo", "posicao", "cnpj_base"],
        },
        "raizes": _file_entry(raizes, parquet_url(month, "raizes")),
        "socios": _file_entry(socios, parquet_url(month, "socios")),
        "enderecos": {
            **_file_entry(enderecos, parquet_url(month, "enderecos")),
            "sort": ["uf", "municipio_codigo", "logradouro_normalizado", "numero"],
        },
        "pessoas": {
            **_file_entry(pessoas, parquet_url(month, "pessoas")),
            "sort": ["cpf_mascarado", "nome_normalizado"],
        },
        "lookups": _file_entry(lookups, lookups_url(month)),
    }
    lookup_files = {
        kind: _file_entry(
            output_dir / "lookups" / f"{kind}.parquet",
            lookup_parquet_url(month, kind),
        )
        for kind in _LOOKUP_KINDS
    }

    return {
        "date": month,
        "schema_version": SCHEMA_VERSION,
        "rfb_layout_date": None,
        "generated_at": datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "generator": GENERATOR,
        "row_counts": row_counts,
        "files": files,
        "lookups": lookup_files,
    }


def finalize_sharded_snapshot_entry(
    production_descriptor: dict,
    company_shards: Iterable[CompanyShardIdentity],
    *,
    namespace: str = "",
) -> dict:
    """Acrescenta shards ao descriptor sem recalcular identidade já produzida."""
    entry = copy.deepcopy(production_descriptor)
    month = entry.get("date")
    if not isinstance(month, str):
        raise ValueError("production descriptor missing date")
    files = entry.get("files")
    if not isinstance(files, dict):
        raise ValueError("production descriptor missing files")
    if "companies" in files or "companies_zip" in files:
        raise ValueError("production descriptor already contains companies artifact")
    files["companies"] = _companies_sharded_entry(month, company_shards, namespace=namespace)
    return entry


def write_production_descriptor(path: Path, descriptor: dict) -> None:
    """Persiste o recibo de produção em JSON canônico legível."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(descriptor, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def build_snapshot_entry(
    month: str,
    output_dir: Path,
    *,
    company_shards: Iterable[CompanyShardIdentity] | None = None,
) -> dict:
    """Constrói um SnapshotEntry conforme ManifestSchema.

    Mantém o caminho monolítico apenas para compatibilidade. Publicações novas
    devem usar ``build_production_descriptor`` durante a produção e
    ``finalize_sharded_snapshot_entry`` depois da verificação dos shards.
    """
    descriptor = build_production_descriptor(month, output_dir)
    if company_shards is not None:
        return finalize_sharded_snapshot_entry(descriptor, company_shards)

    companies_zip = output_dir / "companies.zip"
    if not companies_zip.exists():
        raise FileNotFoundError(f"arquivo ausente para manifest: {companies_zip}")
    descriptor["files"]["companies_zip"] = _file_entry(
        companies_zip, raw_file_url(month, "companies.zip")
    )
    return descriptor


def verify_snapshot_files(snapshot_entry: dict) -> list[str]:
    """HEAD em toda URL declarada no snapshot, incluindo shards de companies."""
    checks: list[tuple[str, int | None]] = []
    for name, entry in snapshot_entry["files"].items():
        if name == "companies":
            shards = entry.get("shards") if isinstance(entry, dict) else None
            if not isinstance(shards, list):
                log.warning("verify_snapshot_files: companies sem lista shards")
                return ["<manifest:companies>"]
            checks.extend((shard["url"], shard.get("size")) for shard in shards)
            continue
        checks.append((entry["url"], entry.get("size")))

    checks += [
        (entry["url"], entry.get("size")) for entry in snapshot_entry.get("lookups", {}).values()
    ]

    broken: list[str] = []
    with httpx.Client(timeout=_HTTP_TIMEOUT, follow_redirects=True) as client:
        for url, expected_size in checks:
            try:
                r = client.head(url)
            except httpx.HTTPError as exc:
                log.warning("verify_snapshot_files: %s -> %s", url, exc)
                broken.append(url)
                continue
            if r.status_code != 200:
                log.warning("verify_snapshot_files: %s -> HTTP %d", url, r.status_code)
                broken.append(url)
                continue
            if expected_size is not None:
                remote_len = r.headers.get("content-length")
                if remote_len is None:
                    log.warning(
                        "verify_snapshot_files: %s -> sem Content-Length; size não verificado", url
                    )
                elif int(remote_len) != expected_size:
                    log.warning(
                        "verify_snapshot_files: %s -> size remoto %s != manifest %d",
                        url,
                        remote_len,
                        expected_size,
                    )
                    broken.append(url)
    return broken


def _require_v11_reader_shape(snapshot: dict) -> None:
    """Match the opt-in catalogue's local structural and lookup contract."""
    if not isinstance(snapshot, dict):
        raise ValueError("invalid opt-in 1.1 snapshot")
    date = snapshot.get("date")
    if not isinstance(date, str) or re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", date) is None:
        raise ValueError("invalid opt-in 1.1 month")
    counts = snapshot.get("row_counts")
    if counts is not None and not isinstance(counts, dict):
        raise ValueError("invalid opt-in 1.1 row_counts")
    files = snapshot.get("files")
    if not isinstance(files, dict):
        raise ValueError("invalid opt-in 1.1 files")
    seen: set[str] = set()
    for name, entry in files.items():
        if not isinstance(entry, dict):
            raise ValueError("invalid opt-in 1.1 file entry")
        if "shards" not in entry:
            keys = [name]
        else:
            shards = entry["shards"]
            if not isinstance(shards, list):
                raise ValueError("invalid opt-in 1.1 shard list")
            keys = []
            pattern = r"[0-9]{2}" if name == "companies" else r"[a-zA-Z0-9_-]{1,16}"
            for shard in shards:
                if (
                    not isinstance(shard, dict)
                    or not isinstance(shard.get("shard"), str)
                    or re.fullmatch(pattern, shard["shard"]) is None
                ):
                    raise ValueError("invalid opt-in 1.1 shard identity")
                keys.append(name + "/" + shard["shard"])
        for key in keys:
            if key in seen:
                raise ValueError("duplicate opt-in 1.1 file identity")
            seen.add(key)
    pin = files.get("lookups")
    if (
        not isinstance(pin, dict)
        or "shards" in pin
        or pin.get("url") != lookups_url(date)
        or type(pin.get("size")) is not int
        or not 1 <= pin["size"] <= 1024 * 1024
        or not isinstance(pin.get("sha256"), str)
        or not _is_lower_hex(pin["sha256"], 64)
    ):
        raise ValueError("invalid opt-in 1.1 lookup pin")


def _require_opt_in_v11_entry(snapshot_entry: dict) -> None:
    """Validate a complete, disjoint v1.1 index before any local mutation.

    This helper only prepares an opt-in LOCAL discovery file. It does not
    enable publication, upload, or remote verification of the 1.1 artifacts.
    """
    _require_v11_reader_shape(snapshot_entry)
    files = snapshot_entry.get("files")
    if not isinstance(files, dict) or "companies_zip" in files:
        raise ValueError("opt-in 1.1 requires a sharded-only companies layer")
    companies = files.get("companies")
    if not isinstance(companies, dict) or (
        companies.get("shard_by") != "cnpj_base_prefix_or_base36_mod_100_v1"
        or companies.get("schema_version") != "1.1.0"
    ):
        raise ValueError("opt-in 1.1 requires explicit wire and bucket versions")

    shards = companies.get("shards")
    if not isinstance(shards, list) or len(shards) != 100:
        raise ValueError("opt-in 1.1 requires exactly 100 shards")
    seen: set[str] = set()
    for shard in shards:
        if not isinstance(shard, dict):
            raise ValueError("opt-in 1.1 shard must be an object")
        prefix = PUBLIC_COMPANIES_GEOMETRY.validate_prefix(shard.get("shard"))
        expected_url = companies_shard_url(
            snapshot_entry["date"], f"wire-1.1/companies-{prefix}.zip"
        )
        if prefix in seen or shard.get("url") != expected_url:
            raise ValueError(f"opt-in 1.1 shard {prefix}: duplicate or unversioned URL")
        if (
            not isinstance(shard.get("size"), int)
            or isinstance(shard["size"], bool)
            or not 1 <= shard["size"] <= 2**53 - 1
            or "schema_version" in shard
            or not isinstance(shard.get("sha1"), str)
            or not _is_lower_hex(shard["sha1"], 40)
        ):
            raise ValueError(f"opt-in 1.1 shard {prefix}: invalid byte identity")
        seen.add(prefix)


def update_manifest(manifest_path: Path, snapshot_entry: dict, *, opt_in_v11: bool = False) -> None:
    """Upsert a LOCAL index; default discovery stays strictly Protobuf v1."""
    if not opt_in_v11 and manifest_path.name == "manifest-atomic-v1.1.json":
        raise ValueError("reserved opt-in 1.1 manifest path")
    if opt_in_v11:
        if manifest_path.name != "manifest-atomic-v1.1.json" or manifest_path.is_symlink():
            raise ValueError("opt-in 1.1 must use a separate manifest-atomic-v1.1.json")
        _require_opt_in_v11_entry(snapshot_entry)
    # The historical manifest.json is the discovery contract of the deployed
    # Protobuf v1 client. Placing an alphanumeric 1.1 layer in this shared
    # index makes that client reject *all* snapshots (even its old current).
    # The alternate opt-in index/URLs are a separate publication contract.
    companies = snapshot_entry.get("files", {}).get("companies")
    if (
        not opt_in_v11
        and isinstance(companies, dict)
        and (
            companies.get("shard_by") != "cnpj_base_prefix_2"
            or companies.get("schema_version") not in (None, "1.0.0")
        )
    ):
        raise ValueError(
            "legacy manifest.json cannot discover Protobuf 1.1 company shards; "
            "use a separate opt-in index and versioned artifact URLs"
        )

    month = snapshot_entry["date"]

    if manifest_path.exists():
        raw = manifest_path.read_text(encoding="utf-8")
        manifest: dict = loads_strict_manifest(raw) if opt_in_v11 else json.loads(raw)
        if opt_in_v11:
            if not isinstance(manifest, dict) or not isinstance(manifest.get("snapshots"), list):
                raise ValueError("invalid opt-in 1.1 manifest")
            seen_dates: set[str] = set()
            for existing in manifest["snapshots"]:
                _require_opt_in_v11_entry(existing)
                if existing["date"] in seen_dates:
                    raise ValueError("duplicate opt-in 1.1 competence")
                seen_dates.add(existing["date"])
            if not seen_dates or manifest.get("current") != max(seen_dates):
                raise ValueError("invalid opt-in 1.1 current watermark")
    else:
        log.info("manifest.json não existe — criando do zero")
        manifest = {"current": month, "snapshots": []}

    manifest["snapshots"] = [s for s in manifest["snapshots"] if s["date"] != month]
    manifest["snapshots"].append(snapshot_entry)
    manifest["snapshots"].sort(key=lambda s: s["date"], reverse=True)
    manifest["current"] = manifest["snapshots"][0]["date"]

    # Stage complete bytes in the same directory, then replace the discovery
    # index atomically. A partial write, flush or rename failure must leave
    # the old manifest byte-for-byte intact (or absent on first creation).
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(manifest, ensure_ascii=False, indent=2, allow_nan=not opt_in_v11) + "\n"
    staged_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=manifest_path.parent,
            prefix=f".{manifest_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as staged:
            staged_path = Path(staged.name)
            staged.write(payload)
            staged.flush()
            os.fsync(staged.fileno())
        os.replace(staged_path, manifest_path)
    finally:
        if staged_path is not None:
            staged_path.unlink(missing_ok=True)
    log.info(
        "manifest atualizado: current=%s, %d snapshot(s)",
        manifest["current"],
        len(manifest["snapshots"]),
    )
