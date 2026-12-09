"""Orquestração permanente do snapshot mensal shardado.

Princípio central: identidade é produzida, não descoberta depois do upload.

1. ``produce`` transforma os dados e persiste o descriptor com hashes duplos;
2. ``prepare-shard`` materializa um ZIP e grava seu recibo antes de qualquer PUT;
3. ``submit-shard`` só pode enviar exatamente os bytes daquele recibo;
4. ``finalize`` compara IA ``size + sha1`` com descriptor/recibos e só então
   promove o snapshot no manifest público.

O módulo é intencionalmente invocável por ``python -m ficha_etl.monthly_sharded``
para que GitHub Actions consiga colocar ``actions/upload-artifact`` entre
produção e submissão, tornando o recibo durável antes da escrita remota.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import BinaryIO

import internetarchive as ia

from . import raw_preflight, transform, upload, upstream
from .monthly_custody_artifact import require_transported_binding
from .monthly_observed_binding import ObservedCustodyAuthority
from .monthly_raw_custody_authorization import _require_raw_custody_authorization
from .monthly_source_bag_gate import _write_receipt
from .monthly_source_authorization import (
    _SOURCE_SCHEMA,
    _bind_source_receipt,
    _expected_source_run_id,
    _require_completed_source_binding,
    _require_source_attestation,
    _source_receipt_path,
    require_custody_run_id,
)
from .cnpj import SHARD_BY as COMPANIES_SHARD_BY
from .pack import SCHEMA_VERSION as COMPANIES_WIRE_VERSION
from .manifest import (
    CompanyShardIdentity,
    _require_v11_reader_shape,
    build_production_descriptor,
    finalize_sharded_snapshot_entry,
    update_manifest,
    write_production_descriptor,
)
from .monthly_estabelecimento_gate import run_monthly_gate
from .publication_upload import submit_outputs_fail_closed
from .raw_cohort import RawCohort
from .remote_reuse import fetch_item_metadata
from .shard_publish import ShardPublishError
from .shard_remote import (
    PUBLIC_COMPANIES_GEOMETRY,
    SHARD_INPUT_NAMES,
    fetch_remote_shard_meta,
)
from .shard_transfer import (
    PreparedShard,
    ShardTransferAction,
    plan_opt_in_v11_shard,
    prepare_one_shard,
    submit_prepared_shard,
    verify_all_shards,
)
from .sharded_pack import ShardPackSession
from .sources import canonical_inventory, is_valid_month
from .transform import _LOOKUP_KINDS

_STANDARD_FILE_NAMES = {
    "cnpjs": "cnpjs.parquet",
    "cnpj_contatos": "cnpj_contatos.parquet",
    "cnpj_cnaes": "cnpj_cnaes.parquet",
    "raizes": "raizes.parquet",
    "socios": "socios.parquet",
    "enderecos": "enderecos.parquet",
    "pessoas": "pessoas.parquet",
    "lookups": "lookups.json",
}


def _require_month(month: str) -> str:
    if not is_valid_month(month):
        raise ValueError(f"month must be YYYY-MM, got {month!r}")
    return month


def _require_secret(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise RuntimeError(f"{name} is required")
    return value


def _valid_hex(value: object, length: int) -> bool:
    return (
        isinstance(value, str)
        and len(value) == length
        and value == value.lower()
        and all(char in "0123456789abcdef" for char in value)
    )


def _unique_descriptor_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate descriptor key")
        result[key] = value
    return result


def _load_descriptor(path: Path, month: str) -> dict:
    payload = json.loads(
        path.read_text(encoding="utf-8"), object_pairs_hook=_unique_descriptor_object
    )
    # Match the observed pending/envelope contract before passing the parsed
    # object to an independent authority. This also catches float overflow.
    json.dumps(payload, allow_nan=False)
    if not isinstance(payload, dict) or payload.get("date") != month:
        raise ValueError(f"descriptor {path} does not describe {month}")
    files = payload.get("files")
    lookups = payload.get("lookups")
    if not isinstance(files, dict) or not isinstance(lookups, dict):
        raise ValueError("descriptor missing files/lookups")

    for key in _STANDARD_FILE_NAMES:
        entry = files.get(key)
        _validate_identity(f"files.{key}", entry)
    for kind in _LOOKUP_KINDS:
        _validate_identity(f"lookups.{kind}", lookups.get(kind))
    if set(lookups) != set(_LOOKUP_KINDS):
        raise ValueError("descriptor lookup kinds differ from canonical inventory")
    return payload


def _validate_identity(label: str, entry: object) -> None:
    if not isinstance(entry, dict):
        raise ValueError(f"{label}: identity entry missing")
    # A local production descriptor must obey the same strict byte-size
    # contract as the remote IA catalog; int(11.9) and int(True) are unsafe.
    size = _remote_positive_size(entry.get("size"))
    if size is None:
        raise ValueError(f"{label}: invalid size")
    if not _valid_hex(entry.get("sha1"), 40):
        raise ValueError(f"{label}: invalid sha1")
    if not _valid_hex(entry.get("sha256"), 64):
        raise ValueError(f"{label}: invalid sha256")


def _expected_remote_files(descriptor: dict) -> dict[str, tuple[int, str]]:
    expected: dict[str, tuple[int, str]] = {}
    files = descriptor["files"]
    for key, name in _STANDARD_FILE_NAMES.items():
        entry = files[key]
        expected[name] = (int(entry["size"]), entry["sha1"])
    for kind, entry in descriptor["lookups"].items():
        expected[f"lookups/{kind}.parquet"] = (int(entry["size"]), entry["sha1"])
    return expected


def materialization_inputs_from_descriptor(descriptor: dict) -> dict[str, str]:
    """Extrai os nove SHA-1 semânticos do recibo local, nunca do remoto."""
    files = descriptor["files"]
    lookups = descriptor["lookups"]
    result = {
        "cnpjs.parquet": files["cnpjs"]["sha1"],
        "raizes.parquet": files["raizes"]["sha1"],
        "socios.parquet": files["socios"]["sha1"],
    }
    for name in SHARD_INPUT_NAMES:
        if name.startswith("lookups/"):
            kind = name.removeprefix("lookups/").removesuffix(".parquet")
            result[name] = lookups[kind]["sha1"]
    if tuple(result) != SHARD_INPUT_NAMES:
        raise ValueError(
            f"descriptor materialization inputs differ from canonical order: {tuple(result)!r}"
        )
    return result


def _remote_positive_size(value: object) -> int | None:
    """Parse IA byte sizes without accepting fractional or boolean coercion."""
    if type(value) is int:
        return value if value > 0 else None
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        try:
            parsed = int(value)
        except ValueError:  # Python's integer-string digit limit
            return None
        return parsed if parsed > 0 else None
    return None


def _remote_descriptor_state(
    descriptor: dict,
    metadata: dict | None,
) -> tuple[list[str], list[str]]:
    """Retorna (pending, mismatches) para os outputs-base no catálogo IA."""
    if metadata is None or not isinstance(metadata.get("files"), list):
        return ["<metadata>"], []
    expected = _expected_remote_files(descriptor)
    by_name: dict[str, dict] = {}
    duplicates: set[str] = set()
    for entry in metadata["files"]:
        if not isinstance(entry, dict):
            continue
        name = entry.get("name")
        if not isinstance(name, str) or name not in expected:
            continue
        if name in by_name:
            duplicates.add(name)
        else:
            by_name[name] = entry

    pending: list[str] = []
    mismatches: list[str] = []
    for name, (expected_size, expected_sha1) in expected.items():
        if name in duplicates:
            pending.append(f"{name} (duplicado)")
            continue
        entry = by_name.get(name)
        if entry is None:
            pending.append(name)
            continue
        actual_size = _remote_positive_size(entry.get("size"))
        actual_sha1 = entry.get("sha1")
        if actual_size is None or not _valid_hex(actual_sha1, 40):
            pending.append(name)
            continue
        if actual_size != expected_size or actual_sha1 != expected_sha1:
            mismatches.append(
                f"{name}: size={actual_size}/{expected_size} sha1={actual_sha1}/{expected_sha1}"
            )
    return pending, mismatches


def wait_for_descriptor_remote(
    month: str,
    descriptor: dict,
    *,
    attempts: int,
    interval_s: float,
) -> dict:
    if attempts < 1:
        raise ValueError("attempts must be >= 1")
    for attempt in range(1, attempts + 1):
        metadata = fetch_item_metadata(month)
        pending, mismatches = _remote_descriptor_state(descriptor, metadata)
        if mismatches:
            raise RuntimeError(
                "remote bytes diverge from production descriptor:\n" + "\n".join(mismatches)
            )
        if not pending:
            assert metadata is not None
            print(
                f"base descriptor verified in IA: {len(_expected_remote_files(descriptor))} files"
            )
            return metadata
        if attempt == attempts:
            raise RuntimeError(
                f"base descriptor still not observable after {attempts} attempts: {pending}"
            )
        print(
            f"base descriptor attempt {attempt}/{attempts}: pending={pending}; "
            f"retrying in {interval_s:.0f}s",
            flush=True,
        )
        time.sleep(interval_s)
    raise AssertionError("unreachable")


def _shard_uploader(month: str):
    access_key = _require_secret("IA_ACCESS_KEY")
    secret_key = _require_secret("IA_SECRET_KEY")
    identifier = f"ficha-{month}"

    def upload_one(name: str, source: Path | BinaryIO) -> None:
        # Prepared shards supply an already verified, anonymous open handle.
        # The legacy one-step publisher still passes a pathname.
        file_source = str(source) if isinstance(source, Path) else source
        responses = ia.upload(
            identifier,
            files={name: file_source},
            access_key=access_key,
            secret_key=secret_key,
            retries=5,
            retries_sleep=30,
            verbose=True,
        )
        bad: list[tuple[int | None, str]] = []
        for response in responses:
            if response is None:
                continue
            status = getattr(response, "status_code", None)
            if status not in (200, 201):
                bad.append((status, getattr(response, "text", "")[:200]))
        if bad:
            raise RuntimeError(f"IA rejected {name}: {bad}")

    return upload_one


def _receipt_payload(month: str, prepared: PreparedShard) -> dict:
    return {
        "month": month,
        "prefix": prepared.prefix,
        "name": prepared.name,
        "materialization_id": prepared.materialization_id,
        "size": prepared.size,
        "sha1": prepared.sha1,
    }


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _require_prepare_receipt_path(output_dir: Path, receipt: Path) -> None:
    """Keep prepare receipts outside the canonical shared shard namespace."""
    reserved = {
        name
        for prefix in PUBLIC_COMPANIES_GEOMETRY.prefixes()
        for name in (
            PUBLIC_COMPANIES_GEOMETRY.shard_name(prefix),
            PUBLIC_COMPANIES_GEOMETRY.shard_name(prefix) + ".part",
        )
    }
    # Check lexical and resolved paths: the former reserves even a staging
    # path with a symlink pointing out, the latter catches aliases pointing in.
    for root, candidate in (
        (Path(os.path.abspath(output_dir)), Path(os.path.abspath(receipt))),
        (output_dir.resolve(), receipt.resolve()),
    ):
        if candidate == root or candidate in root.parents:
            raise ValueError(f"receipt aliases shard output directory: {receipt}")
        if candidate.is_relative_to(root):
            name = candidate.relative_to(root).parts[0]
            if os.name == "nt":
                # Win32 case, trailing-dot/space and stream aliases.
                name = name.split(":", 1)[0].rstrip(" .").casefold()
            if name in reserved:
                raise ValueError(f"receipt uses reserved shard namespace: {receipt}")
    try:
        receipt.lstat()
    except FileNotFoundError:
        pass
    else:
        raise FileExistsError(f"receipt already exists: {receipt}")


def _write_prepare_receipt(path: Path, payload: object) -> None:
    """Exclusive creation; a late write error may leave partial or full JSON."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as stream:
        stream.write(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n")


def _load_receipt(path: Path, month: str, prefix: str, *, opt_in_v11: bool = False) -> dict:
    payload = json.loads(path.read_text(encoding="utf-8"))
    expected_name = PUBLIC_COMPANIES_GEOMETRY.shard_name(prefix)
    if opt_in_v11:
        expected_name = f"wire-1.1/{expected_name}"
    if (
        not isinstance(payload, dict)
        or payload.get("month") != month
        or payload.get("prefix") != prefix
        or payload.get("name") != expected_name
    ):
        raise ValueError(f"invalid receipt for {month}/{prefix}: {path}")
    size = _remote_positive_size(payload.get("size"))
    if size is None or not _valid_hex(payload.get("sha1"), 40):
        raise ValueError(f"invalid byte identity in receipt: {path}")
    if not _valid_hex(payload.get("materialization_id"), 64):
        raise ValueError(f"invalid materialization_id in receipt: {path}")
    return payload


def command_produce(
    args: argparse.Namespace, *, cohort: RawCohort | None = None
) -> RawCohort | None:
    """Produce locally and return the same pins for a subsequent in-process consumer."""
    month = _require_month(args.month)
    admission_mode = getattr(args, "admission_mode", "a")
    if admission_mode not in ("a", "b"):
        raise ValueError(f"unknown ZIP admission mode: {admission_mode!r}")
    # Reject an incompatible wire contract before the first remote write.
    # The strict local transform must also finish before any raw ZIP PUT.
    if getattr(args, "opt_in_v11", False):
        _require_opt_in_v11_profile()
        if not args.skip_raw_upload:
            raise ShardPublishError("opt-in produce requires --skip-raw-upload")
    elif not args.skip_raw_upload:
        _require_safe_legacy_shard_upload()
    output_dir = Path(args.output_dir)
    cache_dir = Path(args.cache_dir)
    descriptor_path = Path(args.descriptor)
    cohort_dir = getattr(args, "raw_cohort_dir", None)
    root = Path(cohort_dir).resolve() if cohort_dir is not None else None
    if root is not None:
        out = output_dir.resolve()
        if (
            out.is_relative_to(root)
            or root.is_relative_to(out)
            or descriptor_path.resolve().is_relative_to(root)
            or _source_receipt_path(output_dir).resolve().is_relative_to(root)
        ):
            raise ValueError("raw cohort directory must be separate from outputs and evidence")

    # Even fetch/extract errors must invalidate a previous successful receipt.
    _write_receipt(
        _source_receipt_path(output_dir),
        {
            "schema": _SOURCE_SCHEMA,
            "month": month,
            "status": "failed",
            "identity_level": "parsed-duckdb-source-not-zip-custody",
            "reason": "produce has not completed source validation",
            "parts": [],
        },
    )

    if root is not None:
        if cohort is not None or not args.skip_raw_upload:
            raise ValueError("raw cohort directory requires skip_raw_upload and no prepared cohort")
        run_id = _expected_source_run_id()
        if run_id is None or not run_id.strip():
            raise ValueError("raw cohort directory requires explicit execution identity")
        # The failed receipt above must precede token discovery and all staging.
        # A new directory isolates both the ZIPs and the transform scratch.
        root.mkdir(mode=0o700)
        cache_dir = root / "scratch"
        cache_dir.mkdir()
        token = upstream.discover_token()
        staged = raw_preflight.stage_all(list(canonical_inventory()), month, token, root)
        cohort = RawCohort.from_staged(month, run_id, root, staged)

    if cohort is not None:
        if not args.skip_raw_upload:
            raise ValueError("prepared cohort requires skip_raw_upload until transport is wired")
        if cohort.month != month or cohort.run_id != _expected_source_run_id():
            raise ValueError("prepared cohort requires matching month and execution attempt")

    transform.transform_snapshot(
        month,
        cache_dir=cache_dir,
        output_dir=output_dir,
        skip_unimplemented=False,
        verify=not args.no_verify,
        verify_sample_size=args.verify_sample_size,
        reject_empty_estabelecimentos=True,
        **({"admission_mode": admission_mode} if admission_mode != "a" else {}),
        **({"cohort": cohort} if cohort is not None else {}),
    )

    # Fail closed on duplicate keys and invalid CNPJ check digits before
    # *any* raw ZIP PUT. Evidence survives gate failures as a job artifact.
    run_monthly_gate(
        month,
        output_dir / "cnpjs.parquet",
        output_dir.parent / "evidence" / "monthly-estabelecimento-key-gate.json",
        output_dir.parent / "monthly-estabelecimento-key-gate",
    )

    # Bind the parsed-source witness to the descriptor before ANY first PUT.
    # ZIP custody and retry pinning remain separate requirements under #281.
    descriptor = build_production_descriptor(month, output_dir)
    if getattr(args, "opt_in_v11", False):
        _require_v11_reader_shape(descriptor)
    _bind_source_receipt(month, output_dir, descriptor)
    if cohort is not None:
        # A local observation only; raw upload stays pending.
        descriptor["source_attestation"]["local_cohort_sha256"] = cohort.identity
        # Keep the preimage in the same local artifact, not a custody claim.
        descriptor["source_attestation"]["local_cohort"] = cohort.identity_payload()
    write_production_descriptor(descriptor_path, descriptor)

    if not args.skip_raw_upload:
        try:
            raw_outcome = upload.stream_raw_zips_to_ia(
                month,
                access_key=_require_secret("IA_ACCESS_KEY"),
                secret_key=_require_secret("IA_SECRET_KEY"),
            )
        except Exception:
            # The descriptor may survive a partial remote raw upload, but may
            # never authorize independent derived uploads after that failure.
            descriptor["source_attestation"]["raw_upload_status"] = "unknown"
            write_production_descriptor(descriptor_path, descriptor)
            raise
        # No current transport outcome certifies remote bytes, S coorte or F fence.
        # A legacy mock returning None is also not evidence of success.
        descriptor["source_attestation"]["raw_upload_status"] = {
            upload.RawStreamOutcome.ALL_NAMES_PRESENT_UNPROVEN: "skipped_existing",
            upload.RawStreamOutcome.SENT_UNVERIFIED: "sent_unverified",
        }.get(raw_outcome, "unknown")
        write_production_descriptor(descriptor_path, descriptor)
    # --skip-raw-upload deliberately leaves the descriptor pending. A future
    # publication requires a separately verified raw completion contract.
    print(f"production descriptor written before output upload: {descriptor_path}")
    return cohort


def _require_publication_custody(args: argparse.Namespace, month: str, descriptor: dict) -> None:
    directory = getattr(args, "custody_dir", None)
    if directory is None:
        _require_raw_custody_authorization(month, descriptor)
        return
    # The execution identity comes from the caller, never the artifact.
    run_id = require_custody_run_id()
    require_transported_binding(
        Path(directory),
        descriptor,
        month=month,
        run_id=run_id,
        authority=getattr(args, "custody_authority", None),
    )


def command_upload_outputs(args: argparse.Namespace) -> None:
    month = _require_month(args.month)
    # Base Parquets/lookups are shared by the two wire profiles, but
    # selecting 1.1 never grants authority to publish those bytes.
    if getattr(args, "opt_in_v11", False):
        _require_opt_in_v11_profile()
    else:
        _require_safe_legacy_shard_upload()
    descriptor = _load_descriptor(Path(args.descriptor), month)
    if getattr(args, "opt_in_v11", False):
        _require_v11_reader_shape(descriptor)
    _require_source_attestation(month, Path(args.output_dir), descriptor)
    _require_publication_custody(args, month, descriptor)
    plan = submit_outputs_fail_closed(
        month,
        Path(args.output_dir),
        descriptor,
        access_key=_require_secret("IA_ACCESS_KEY"),
        secret_key=_require_secret("IA_SECRET_KEY"),
    )
    print(f"base outputs: upload={len(plan.upload)} reuse={len(plan.reuse)}")


def command_wait_inputs(args: argparse.Namespace) -> None:
    month = _require_month(args.month)
    descriptor = _load_descriptor(Path(args.descriptor), month)
    wait_for_descriptor_remote(
        month,
        descriptor,
        attempts=args.attempts,
        interval_s=args.interval_seconds,
    )


def _require_opt_in_v11_profile() -> None:
    if (
        COMPANIES_WIRE_VERSION != "1.1.0"
        or COMPANIES_SHARD_BY != "cnpj_base_prefix_or_base36_mod_100_v1"
    ):
        raise ShardPublishError("opt-in monthly profile requires Protobuf 1.1")


def command_prepare_shard(args: argparse.Namespace) -> None:
    month = _require_month(args.month)
    opt_in_v11 = getattr(args, "opt_in_v11", False)
    if opt_in_v11:
        _require_opt_in_v11_profile()
    prefix = PUBLIC_COMPANIES_GEOMETRY.validate_prefix(args.prefix)
    descriptor = _load_descriptor(Path(args.descriptor), month)
    if opt_in_v11:
        _require_v11_reader_shape(descriptor)
    pinned = materialization_inputs_from_descriptor(descriptor)
    output_dir = Path(args.output_dir)
    receipt = Path(args.receipt)
    if ".." in output_dir.parts or ".." in receipt.parts:
        raise ValueError("parent traversal is not allowed in prepare paths")
    _require_prepare_receipt_path(output_dir, receipt)
    with ShardPackSession(
        month,
        PUBLIC_COMPANIES_GEOMETRY,
        batch_size=10_000,
        memory_limit_gb=12.0,
    ) as session:
        prepared = prepare_one_shard(
            session,
            prefix,
            output_dir,
            pinned_inputs=pinned,
        )
        if opt_in_v11:
            prepared = plan_opt_in_v11_shard(session, prepared, pinned_inputs=pinned)
    _write_prepare_receipt(receipt, _receipt_payload(month, prepared))
    print(
        f"prepared {prepared.name}: size={prepared.size} sha1={prepared.sha1} "
        f"materialization_id={prepared.materialization_id}"
    )


def _require_safe_legacy_shard_upload() -> None:
    """Do not publish 1.1 wire under ZIP names discoverable by v1 decoders.

    The legacy submit path targets unversioned companies-NN.zip. An updated
    manifest gate runs only *after* submit, too late to protect v1 consumers.
    The versioned profile must be selected explicitly.
    """
    if COMPANIES_WIRE_VERSION != "1.0.0" or COMPANIES_SHARD_BY != "cnpj_base_prefix_2":
        raise ShardPublishError(
            "refusing unversioned companies-NN.zip upload of Protobuf "
            f"{COMPANIES_WIRE_VERSION} with shard mapping {COMPANIES_SHARD_BY}; "
            "separate versioned artifact URLs and opt-in discovery are required"
        )


def command_submit_shard(args: argparse.Namespace) -> None:
    month = _require_month(args.month)
    prefix = PUBLIC_COMPANIES_GEOMETRY.validate_prefix(args.prefix)
    opt_in_v11 = getattr(args, "opt_in_v11", False)
    if opt_in_v11:
        _require_opt_in_v11_profile()
    else:
        _require_safe_legacy_shard_upload()
    descriptor = _load_descriptor(Path(args.descriptor), month)
    if opt_in_v11:
        _require_v11_reader_shape(descriptor)
    pinned = materialization_inputs_from_descriptor(descriptor)
    receipt = _load_receipt(Path(args.receipt), month, prefix, opt_in_v11=opt_in_v11)
    if opt_in_v11:
        # A pending parsed-source binding must not reach even the custody adapter.
        _require_completed_source_binding(month, descriptor)
        # Selecting the versioned namespace is not custody authorization.
        _require_publication_custody(args, month, descriptor)
    elif getattr(args, "custody_dir", None) is not None:
        _require_publication_custody(args, month, descriptor)
    shard_path = Path(args.shard_path)
    prepared = PreparedShard(
        prefix=prefix,
        name=receipt["name"],
        path=shard_path,
        materialization_id=receipt["materialization_id"],
        size=int(receipt["size"]),
        sha1=receipt["sha1"],
    )
    session = ShardPackSession(month, PUBLIC_COMPANIES_GEOMETRY)
    result = submit_prepared_shard(
        session,
        prepared,
        pinned_inputs=pinned,
        fetch_metadata=lambda: fetch_item_metadata(month),
        fetch_meta=lambda name: fetch_remote_shard_meta(month, name),
        upload=_shard_uploader(month),
        **({"opt_in_v11": True} if opt_in_v11 else {}),
    )
    _write_json(
        Path(args.summary),
        {
            "month": month,
            "prefix": prefix,
            "action": str(result.action),
            "name": result.name,
            "materialization_id": result.materialization_id,
            "size": result.size,
            "sha1": result.sha1,
        },
    )
    print(f"{prefix}: {result.action} size={result.size} sha1={result.sha1}")


def _load_all_receipts(
    receipts_dir: Path, month: str, *, opt_in_v11: bool = False
) -> dict[str, dict]:
    receipts: dict[str, dict] = {}
    for prefix in PUBLIC_COMPANIES_GEOMETRY.prefixes():
        path = receipts_dir / f"receipt-{prefix}.json"
        receipts[prefix] = _load_receipt(path, month, prefix, opt_in_v11=opt_in_v11)
    extras = [p.name for p in receipts_dir.glob("receipt-*.json") if p.stem[8:] not in receipts]
    if extras:
        raise ValueError(f"unexpected shard receipts: {extras}")
    return receipts


def _retryable_shard_error(exc: ShardPublishError) -> bool:
    text = str(exc).lower()
    return "mismatch" not in text and "diverge" not in text


def _require_distinct_finalize_outputs(
    snapshot_entry_path: Path,
    verification_path: Path,
    manifest_path: Path,
    descriptor_path: Path,
    receipts_dir: Path,
    source_receipt: Path | None = None,
) -> None:
    """Reject aliasing of outputs with each other or immutable inputs.

    The descriptor and all 100 input shard receipts are protected before any
    descriptor read, receipt load, or remote verification starts.
    """
    paths = (
        ("descriptor", descriptor_path),
        ("snapshot-entry", snapshot_entry_path),
        ("verification", verification_path),
        ("manifest", manifest_path),
    )
    for index, (name, path) in enumerate(paths):
        for other_name, other in paths[index + 1 :]:
            same_path = path.resolve() == other.resolve()
            same_inode = path.exists() and other.exists() and path.samefile(other)
            if same_path or same_inode:
                raise ValueError(f"finalize output paths must be distinct: {name} and {other_name}")

    if source_receipt is not None:
        # Separate immutable input artifact. Do not let a symlink or hardlink
        # turn any output or the descriptor into this authority.
        for name, path in paths:
            if path.resolve() == source_receipt.resolve() or (
                path.exists() and source_receipt.exists() and path.samefile(source_receipt)
            ):
                raise ValueError(f"source receipt aliases finalize {name}")
        for prefix in PUBLIC_COMPANIES_GEOMETRY.prefixes():
            shard_receipt = receipts_dir / f"receipt-{prefix}.json"
            if shard_receipt.resolve() == source_receipt.resolve() or (
                shard_receipt.exists()
                and source_receipt.exists()
                and shard_receipt.samefile(source_receipt)
            ):
                raise ValueError(f"source receipt aliases shard receipt-{prefix}")

    # A receipt is read-only input. Guard it before _load_all_receipts so that
    # a successful finalize cannot overwrite its own production checkpoint.
    for prefix in PUBLIC_COMPANIES_GEOMETRY.prefixes():
        receipt = receipts_dir / f"receipt-{prefix}.json"
        for name, output in paths[1:]:
            same_path = output.resolve() == receipt.resolve()
            same_inode = output.exists() and receipt.exists() and output.samefile(receipt)
            if same_path or same_inode:
                raise ValueError(
                    f"finalize output paths must be distinct: {name} and receipt-{prefix}"
                )


def command_finalize(args: argparse.Namespace) -> None:
    month = _require_month(args.month)
    opt_in_v11 = getattr(args, "opt_in_v11", False)
    manifest_path = Path(args.manifest)
    if opt_in_v11 != (manifest_path.name == "manifest-atomic-v1.1.json"):
        raise ValueError("finalize profile and manifest path disagree")
    if opt_in_v11:
        _require_opt_in_v11_profile()
        if manifest_path.is_symlink():
            raise ValueError("opt-in manifest cannot be a symlink")
    source_receipt = getattr(args, "source_receipt", None)
    if not source_receipt:
        raise ValueError("finalize requires --source-receipt from the producer artifact")
    source_receipt_path = Path(source_receipt)
    _require_distinct_finalize_outputs(
        Path(args.snapshot_entry),
        Path(args.verification),
        Path(args.manifest),
        Path(args.descriptor),
        Path(args.receipts_dir),
        source_receipt_path,
    )
    descriptor = _load_descriptor(Path(args.descriptor), month)
    if opt_in_v11:
        _require_v11_reader_shape(descriptor)
    # Must be a separately transported producer receipt, validated before GET/HEAD
    # and before building a candidate. The 100-shard gate still follows.
    _require_source_attestation(
        month,
        Path(args.descriptor).parent / "output",
        descriptor,
        receipt_path=source_receipt_path,
        require_run_id=True,
    )
    _require_publication_custody(args, month, descriptor)
    pinned = materialization_inputs_from_descriptor(descriptor)
    receipts = _load_all_receipts(Path(args.receipts_dir), month, opt_in_v11=opt_in_v11)

    # Primeiro fixa que os outputs-base servidos pelo IA são exatamente os
    # bytes do descriptor produzido localmente.
    wait_for_descriptor_remote(
        month,
        descriptor,
        attempts=args.attempts,
        interval_s=args.interval_seconds,
    )

    session = ShardPackSession(month, PUBLIC_COMPANIES_GEOMETRY)
    verified = None
    for attempt in range(1, args.attempts + 1):
        try:
            verified = verify_all_shards(
                session,
                pinned_inputs=pinned,
                fetch_metadata=lambda: fetch_item_metadata(month),
                fetch_meta=lambda name: fetch_remote_shard_meta(month, name),
                **({"opt_in_v11": True} if opt_in_v11 else {}),
            )
        except ShardPublishError as exc:
            if not _retryable_shard_error(exc) or attempt == args.attempts:
                raise
            print(
                f"shard verification attempt {attempt}/{args.attempts}: {exc}; "
                f"retrying in {args.interval_seconds:.0f}s",
                flush=True,
            )
            time.sleep(args.interval_seconds)
            continue
        break
    assert verified is not None

    by_prefix = {result.prefix: result for result in verified}
    identities: list[CompanyShardIdentity] = []
    for prefix in PUBLIC_COMPANIES_GEOMETRY.prefixes():
        receipt = receipts[prefix]
        result = by_prefix[prefix]
        if result.action is not ShardTransferAction.VERIFIED:
            raise RuntimeError(f"{prefix}: verify returned {result.action}")
        if (
            result.name != receipt["name"]
            or result.materialization_id != receipt["materialization_id"]
            or result.size != int(receipt["size"])
            or result.sha1 != receipt["sha1"]
        ):
            raise RuntimeError(
                f"{prefix}: remote verified identity diverges from production receipt"
            )
        identities.append(
            CompanyShardIdentity(
                shard=prefix,
                name=result.name,
                size=result.size,
                sha1=result.sha1,
            )
        )

    # Detect changes to the external artifact while 100 remote shards were
    # being verified. This narrows, but does not eliminate, TOCTOU if a local
    # adversary can replace evidence immediately after the second read.
    _require_source_attestation(
        month,
        Path(args.descriptor).parent / "output",
        descriptor,
        receipt_path=source_receipt_path,
        require_run_id=True,
    )
    _require_publication_custody(args, month, descriptor)
    entry = finalize_sharded_snapshot_entry(
        descriptor, identities, **({"namespace": "wire-1.1/"} if opt_in_v11 else {})
    )
    snapshot_entry_path = Path(args.snapshot_entry)
    verification_path = Path(args.verification)
    # The manifest is the discovery commit point. Both local receipts must
    # exist before it changes; a failed receipt/manifest write rolls back
    # previous bytes instead of exposing an apparently finalized snapshot.
    previous_documents = {
        path: path.read_bytes() if path.exists() else None
        for path in (snapshot_entry_path, verification_path)
    }
    try:
        _write_json(snapshot_entry_path, entry)
        _write_json(
            verification_path,
            {
                "month": month,
                "base_files_verified": len(_expected_remote_files(descriptor)),
                "company_shards_verified": len(identities),
                "identity_source": "production-descriptor-and-pre-upload-shard-receipts",
            },
        )
        if opt_in_v11:
            update_manifest(manifest_path, entry, opt_in_v11=True)
        else:
            update_manifest(manifest_path, entry)
    except Exception:
        # Local compensation only. This is not a crash-safe transaction across
        # three files or a remote IA promotion.
        for path, previous in previous_documents.items():
            if previous is None:
                path.unlink(missing_ok=True)
            else:
                path.write_bytes(previous)
        raise
    print(f"snapshot {month} finalized from production identities: 100/100 shards")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("produce")
    p.add_argument("--opt-in-v11", action="store_true")
    p.add_argument("--month", required=True)
    p.add_argument("--cache-dir", default=".cache")
    p.add_argument("--output-dir", required=True)
    p.add_argument("--descriptor", required=True)
    p.add_argument("--no-verify", action="store_true")
    p.add_argument("--verify-sample-size", type=int, default=1000)
    p.add_argument(
        "--admission-mode",
        choices=("a", "b"),
        default="a",
        help="ZIP admission: a (default) or b (experimental pilot)",
    )
    p.add_argument("--skip-raw-upload", action="store_true")
    p.add_argument(
        "--raw-cohort-dir",
        help="new attempt directory, separate from outputs and evidence (local only)",
    )
    p.set_defaults(func=command_produce)

    p = sub.add_parser("upload-outputs")
    p.add_argument("--custody-dir", help="directory of transported pending and observation")
    p.add_argument("--opt-in-v11", action="store_true")
    p.add_argument("--month", required=True)
    p.add_argument("--output-dir", required=True)
    p.add_argument("--descriptor", required=True)
    p.set_defaults(func=command_upload_outputs)

    p = sub.add_parser("wait-inputs")
    p.add_argument("--month", required=True)
    p.add_argument("--descriptor", required=True)
    p.add_argument("--attempts", type=int, default=30)
    p.add_argument("--interval-seconds", type=float, default=20.0)
    p.set_defaults(func=command_wait_inputs)

    p = sub.add_parser("prepare-shard")
    p.add_argument("--opt-in-v11", action="store_true")
    p.add_argument("--month", required=True)
    p.add_argument("--prefix", required=True)
    p.add_argument("--descriptor", required=True)
    p.add_argument("--output-dir", required=True)
    p.add_argument("--receipt", required=True)
    p.set_defaults(func=command_prepare_shard)

    p = sub.add_parser("submit-shard")
    p.add_argument("--custody-dir", help="directory of transported pending and observation")
    p.add_argument("--opt-in-v11", action="store_true")
    p.add_argument("--month", required=True)
    p.add_argument("--prefix", required=True)
    p.add_argument("--descriptor", required=True)
    p.add_argument("--shard-path", required=True)
    p.add_argument("--receipt", required=True)
    p.add_argument("--summary", required=True)
    p.set_defaults(func=command_submit_shard)

    p = sub.add_parser("finalize")
    p.add_argument("--custody-dir", help="directory of transported pending and observation")
    p.add_argument("--opt-in-v11", action="store_true")
    p.add_argument("--month", required=True)
    p.add_argument("--source-receipt", required=True)
    p.add_argument("--descriptor", required=True)
    p.add_argument("--receipts-dir", required=True)
    p.add_argument("--manifest", required=True)
    p.add_argument("--snapshot-entry", required=True)
    p.add_argument("--verification", required=True)
    p.add_argument("--attempts", type=int, default=30)
    p.add_argument("--interval-seconds", type=float, default=30.0)
    p.set_defaults(func=command_finalize)
    return parser


def main(
    argv: list[str] | None = None, *, custody_authority: ObservedCustodyAuthority | None = None
) -> int:
    args = build_parser().parse_args(argv)
    args.custody_authority = custody_authority
    args.func(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
