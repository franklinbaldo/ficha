"""Upload fail-closed dos outputs-base de um snapshot.

O production descriptor é a autoridade sobre a identidade esperada. O remoto
nunca define o hash correto e um nome existente nunca é sobrescrito às cegas:

- catálogo ``size + sha1`` idêntico -> reuse;
- catálogo ``size + sha1`` divergente -> erro duro;
- nome ausente no catálogo + HEAD 404 -> PUT permitido;
- nome servido mas ainda ausente/incompleto no catálogo -> aguarda metadata;
- estado ambíguo -> não escreve.

Isso é o equivalente para Parquets/lookups do preflight já usado nos shards.
"""

from __future__ import annotations

import hashlib
import tempfile
import time
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path

import httpx
import internetarchive as ia

from .mirror import item_id, item_root
from .remote_reuse import fetch_item_metadata
from .sources import is_valid_month
from .transform import _LOOKUP_KINDS

_TRANSIENT_HEAD = frozenset({429, 500, 502, 503, 504})
_HTTP_TIMEOUT = httpx.Timeout(connect=15.0, read=30.0, write=15.0, pool=15.0)

_STANDARD_FILES = {
    "cnpjs": "cnpjs.parquet",
    "cnpj_contatos": "cnpj_contatos.parquet",
    "cnpj_cnaes": "cnpj_cnaes.parquet",
    "raizes": "raizes.parquet",
    "socios": "socios.parquet",
    "enderecos": "enderecos.parquet",
    "pessoas": "pessoas.parquet",
    "lookups": "lookups.json",
}


class OutputPublishError(RuntimeError):
    """O remoto não permite uma escrita fail-closed segura."""


@dataclass(frozen=True)
class OutputUploadPlan:
    upload: tuple[str, ...]
    reuse: tuple[str, ...]
    pending: tuple[str, ...]
    mismatches: tuple[str, ...]

    @property
    def ready(self) -> bool:
        return not self.pending and not self.mismatches


MetadataFetch = Callable[[], dict | None]
HeadStatus = Callable[[str], int]
Sleep = Callable[[float], None]


def descriptor_file_entries(descriptor: dict) -> dict[str, dict]:
    """Achata os outputs-base do descriptor por nome remoto."""
    files = descriptor.get("files")
    lookups = descriptor.get("lookups")
    if not isinstance(files, dict) or not isinstance(lookups, dict):
        raise ValueError("production descriptor missing files/lookups")

    entries: dict[str, dict] = {}
    for key, name in _STANDARD_FILES.items():
        entry = files.get(key)
        if not isinstance(entry, dict):
            raise ValueError(f"production descriptor missing files.{key}")
        entries[name] = entry
    for kind, entry in lookups.items():
        if kind not in _LOOKUP_KINDS or not isinstance(entry, dict):
            raise ValueError("invalid lookup entry in production descriptor")
        entries[f"lookups/{kind}.parquet"] = entry
    return entries


def _file_digests(path: Path) -> tuple[str, str]:
    sha1 = hashlib.sha1(usedforsecurity=False)
    sha256 = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            sha1.update(chunk)
            sha256.update(chunk)
    return sha1.hexdigest(), sha256.hexdigest()


def _valid_sha256(value: object) -> str | None:
    if (
        isinstance(value, str)
        and len(value) == 64
        and all(char in "0123456789abcdef" for char in value)
    ):
        return value
    return None


def local_output_paths(output_dir: Path, descriptor: dict) -> dict[str, Path]:
    entries = descriptor_file_entries(descriptor)
    paths: dict[str, Path] = {}
    for name in entries:
        path = output_dir / name
        if not path.exists():
            raise FileNotFoundError(f"output missing before publication: {path}")
        expected_size = _positive_size(entries[name].get("size"))
        expected_sha1 = _valid_sha1(entries[name].get("sha1"))
        expected_sha256 = _valid_sha256(entries[name].get("sha256"))
        actual_size = path.stat().st_size
        actual_sha1, actual_sha256 = (
            _file_digests(path) if actual_size == expected_size else (None, None)
        )
        if (
            expected_size is None
            or expected_sha1 is None
            or expected_sha256 is None
            or actual_size != expected_size
            or actual_sha1 != expected_sha1
            or actual_sha256 != expected_sha256
        ):
            raise OutputPublishError(
                f"{name}: local bytes changed after production descriptor: "
                f"size={actual_size}/{expected_size} sha1={actual_sha1}/{expected_sha1} "
                f"sha256={actual_sha256}/{expected_sha256}"
            )
        paths[name] = path
    return paths


def _positive_size(value: object) -> int | None:
    """Bytes inteiros positivos, sem coerção de bool/float ou dígitos Unicode."""
    if type(value) is int:
        return value if value > 0 else None
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        try:
            parsed = int(value)
        except ValueError:  # limite de dígitos do interpretador
            return None
        return parsed if parsed > 0 else None
    return None


def _valid_sha1(value: object) -> str | None:
    if not isinstance(value, str) or len(value) != 40:
        return None
    lowered = value.lower()
    if any(char not in "0123456789abcdef" for char in lowered):
        return None
    return lowered


def http_head_status(url: str) -> int:
    with httpx.Client(timeout=_HTTP_TIMEOUT, follow_redirects=True) as client:
        try:
            return client.head(url).status_code
        except httpx.HTTPError:
            return 503


def classify_output_upload(
    descriptor: dict,
    metadata: dict | None,
    *,
    head_status: HeadStatus,
    month: str | None = None,
) -> OutputUploadPlan:
    """Classifica uma fotografia remota sem fazer escrita."""
    entries = descriptor_file_entries(descriptor)
    if not isinstance(metadata, dict) or not isinstance(metadata.get("files"), list):
        return OutputUploadPlan((), (), tuple(entries), ())

    by_name: dict[str, list[dict]] = {}
    for entry in metadata["files"]:
        if not isinstance(entry, dict):
            return OutputUploadPlan((), (), tuple(entries), ())
        name = entry.get("name")
        if not isinstance(name, str) or not name:
            # Uma linha sem identidade não é um catálogo confiável.
            return OutputUploadPlan((), (), tuple(entries), ())
        if name in entries:
            by_name.setdefault(name, []).append(entry)

    upload: list[str] = []
    reuse: list[str] = []
    pending: list[str] = []
    mismatches: list[str] = []

    for name, expected in entries.items():
        expected_size = _positive_size(expected.get("size"))
        expected_sha1 = _valid_sha1(expected.get("sha1"))
        if expected_size is None or expected_sha1 is None:
            raise ValueError(f"{name}: invalid identity in production descriptor")

        matches = by_name.get(name, [])
        if len(matches) > 1:
            pending.append(f"{name} (duplicate catalog entries: {len(matches)})")
            continue

        if matches:
            remote = matches[0]
            remote_size = _positive_size(remote.get("size"))
            remote_sha1 = _valid_sha1(remote.get("sha1"))
            if remote_size is None or remote_sha1 is None:
                pending.append(name)
                continue
            if remote_size == expected_size and remote_sha1 == expected_sha1:
                reuse.append(name)
            else:
                mismatches.append(
                    f"{name}: remote size={remote_size}/{expected_size} "
                    f"sha1={remote_sha1}/{expected_sha1}"
                )
            continue

        # Probe the same month/name targeted by ia.upload, not a URL supplied
        # by the descriptor (which may name a different remote object).
        target_month = month if month is not None else descriptor.get("date")
        status = head_status(f"{item_root(target_month)}/{name}")
        if status == 404:
            upload.append(name)
        elif status == 200 or status in _TRANSIENT_HEAD:
            # 200 sem entrada no metadata é exatamente a janela de consistência
            # eventual vista no backfill de 2026-05. Não autoriza overwrite.
            pending.append(name)
        else:
            pending.append(f"{name} (HEAD {status})")

    return OutputUploadPlan(
        tuple(sorted(upload)),
        tuple(sorted(reuse)),
        tuple(sorted(pending)),
        tuple(sorted(mismatches)),
    )


def wait_for_safe_output_plan(
    descriptor: dict,
    *,
    fetch_metadata: MetadataFetch,
    head_status: HeadStatus = http_head_status,
    attempts: int = 30,
    interval_s: float = 10.0,
    sleep: Sleep = time.sleep,
    month: str | None = None,
) -> OutputUploadPlan:
    if attempts < 1:
        raise ValueError("attempts must be >= 1")

    for attempt in range(1, attempts + 1):
        plan = classify_output_upload(
            descriptor,
            fetch_metadata(),
            head_status=head_status,
            month=month,
        )
        if plan.mismatches:
            raise OutputPublishError(
                "remote output identity diverges from production descriptor:\n"
                + "\n".join(plan.mismatches)
            )
        if not plan.pending:
            return plan
        if attempt == attempts:
            raise OutputPublishError(
                f"remote output state still ambiguous after {attempts} attempts: {plan.pending}"
            )
        sleep(interval_s)
    raise AssertionError("unreachable")


def submit_outputs_fail_closed(
    month: str,
    output_dir: Path,
    descriptor: dict,
    *,
    access_key: str,
    secret_key: str,
    fetch_metadata: MetadataFetch | None = None,
    head_status: HeadStatus = http_head_status,
    attempts: int = 30,
    interval_s: float = 10.0,
) -> OutputUploadPlan:
    """Submete somente nomes comprovadamente ausentes.

    A função valida que os arquivos locais ainda têm o tamanho fechado no
    descriptor. Após o PUT, o job seguinte confirma ``size + sha1`` pelo
    catálogo antes de qualquer pack/promoção.
    """
    if not is_valid_month(month):
        raise ValueError(f"month must be YYYY-MM, got {month!r}")

    paths = local_output_paths(output_dir, descriptor)
    fetch_metadata = fetch_metadata or (lambda: fetch_item_metadata(month))
    plan = wait_for_safe_output_plan(
        descriptor,
        fetch_metadata=fetch_metadata,
        head_status=head_status,
        attempts=attempts,
        interval_s=interval_s,
        month=month,
    )
    if not plan.upload:
        return plan

    # O preflight inicial reduz cópias aos arquivos realmente ausentes.
    # O segundo preflight, APÓS congelar bytes, fecha a janela de cópia
    # frente a outro escritor remoto. Não é operação atômica no IA.
    entries = descriptor_file_entries(descriptor)
    with ExitStack() as stack:
        frozen = {}
        for name in plan.upload:
            expected = entries[name]
            expected_size = _positive_size(expected.get("size"))
            expected_sha1 = _valid_sha1(expected.get("sha1"))
            expected_sha256 = _valid_sha256(expected.get("sha256"))
            snapshot = stack.enter_context(tempfile.TemporaryFile(mode="w+b"))
            with paths[name].open("rb") as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    snapshot.write(chunk)

            # Hash the staged bytes, not the source read buffers: the uploader
            # consumes the TemporaryFile, so that is the payload to attest.
            snapshot.flush()
            snapshot.seek(0)
            digest = hashlib.sha1(usedforsecurity=False)
            digest256 = hashlib.sha256()
            copied = 0
            for chunk in iter(lambda: snapshot.read(1024 * 1024), b""):
                digest.update(chunk)
                digest256.update(chunk)
                copied += len(chunk)
            if (
                copied != expected_size
                or digest.hexdigest() != expected_sha1
                or digest256.hexdigest() != expected_sha256
            ):
                raise OutputPublishError(
                    f"{name}: local bytes changed during upload snapshot: "
                    f"size={copied}/{expected_size} sha1={digest.hexdigest()}/{expected_sha1} "
                    f"sha256={digest256.hexdigest()}/{expected_sha256}"
                )
            snapshot.seek(0)
            frozen[name] = snapshot

        plan = wait_for_safe_output_plan(
            descriptor,
            fetch_metadata=fetch_metadata,
            head_status=head_status,
            attempts=attempts,
            interval_s=interval_s,
            month=month,
        )
        extra = set(plan.upload) - set(frozen)
        if extra:
            raise OutputPublishError(
                f"remote plan changed after snapshot; retry required: {sorted(extra)}"
            )
        if not plan.upload:
            return plan

        # O uploader lê os handles congelados, não os caminhos mutáveis.
        responses = ia.upload(
            item_id(month),
            files={name: frozen[name] for name in plan.upload},
            access_key=access_key,
            secret_key=secret_key,
            retries=5,
            retries_sleep=30,
            verbose=True,
        )
        bad: list[str] = []
        # O cliente IA retorna uma resposta por nome enviado. Um retorno
        # vazio/parcial nao pode ser tratado como comprovacao de todos os PUTs.
        if len(responses) != len(plan.upload):
            bad.append(f"response count {len(responses)}/{len(plan.upload)}")
        for response in responses:
            status = getattr(response, "status_code", None)
            if status not in (200, 201):
                bad.append(f"HTTP {status}: {getattr(response, 'url', '<unknown>')}")
        if bad:
            raise OutputPublishError("IA rejected derived outputs: " + "; ".join(bad))
        return plan
