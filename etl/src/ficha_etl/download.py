"""Download de ZIPs do dump RFB.

Estratégia:
- HTTP streaming pra evitar ler tudo em memória (ZIPs vão de 100MB a 1GB+).
- Resume via Range requests quando arquivo parcial existir.
- Retry com backoff exponencial em erros de rede.
- Verifica tamanho final via Content-Length quando disponível.

Não extrai os ZIPs — extração é responsabilidade do `transform.py`.
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
import zipfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import httpx

from .sources import RemoteFile

log = logging.getLogger(__name__)

# Conservador pra não estressar o RFB. Eles podem rate-limitar.
_HTTP_TIMEOUT = httpx.Timeout(connect=30.0, read=300.0, write=60.0, pool=30.0)
_CHUNK_BYTES = 1024 * 1024  # 1 MiB
_PROGRESS_EVERY_BYTES = 100 * 1024 * 1024  # loga progresso a cada 100 MB


@dataclass
class DownloadResult:
    file: RemoteFile
    path: Path
    size_bytes: int
    resumed: bool


def _partial_path(file: RemoteFile, target: Path) -> Path:
    """Keep incomplete transfers out of the cache and separate source URLs."""
    origin = hashlib.sha256(file.url.encode("utf-8")).hexdigest()
    return target.parent / ".partial" / origin / target.name


def download_one(
    file: RemoteFile,
    target_dir: Path,
    *,
    client: httpx.Client | None = None,
    max_attempts: int = 4,
    require_zip: bool = False,
) -> DownloadResult:
    """Baixa um RemoteFile pra `target_dir`. Resume parciais. Retry exponencial."""
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / file.name
    partial = _partial_path(file, target)
    partial.parent.mkdir(parents=True, exist_ok=True)

    own_client = client is None
    client = client or httpx.Client(timeout=_HTTP_TIMEOUT, follow_redirects=True)
    try:
        result = _download_with_retry(file, partial, client, max_attempts)
        if require_zip and not zipfile.is_zipfile(partial):
            partial.unlink()
            raise RuntimeError(f"{file.name}: downloaded body is not a ZIP")
        # Publish only after the transfer's status/range/size checks passed.
        # A previously published file survives a failed refresh.
        partial.replace(target)
        return DownloadResult(file, target, result.size_bytes, result.resumed)
    finally:
        if own_client:
            client.close()


def download_all(
    files: Iterable[RemoteFile],
    target_dir: Path,
    *,
    max_attempts: int = 4,
    extra_headers: dict[str, str] | None = None,
    require_zip: bool = False,
) -> list[DownloadResult]:
    """Baixa todos os arquivos sequencialmente, reusando o cliente HTTP.

    `extra_headers` é aplicado a todas as requests do cliente (ex.: Basic auth).
    """
    file_list = list(files)
    total = len(file_list)
    results: list[DownloadResult] = []
    with httpx.Client(
        timeout=_HTTP_TIMEOUT,
        follow_redirects=True,
        headers=extra_headers or {},
    ) as client:
        for i, f in enumerate(file_list, 1):
            log.info("[%d/%d] downloading %s", i, total, f.name)
            result = download_one(
                f, target_dir, client=client, max_attempts=max_attempts, require_zip=require_zip
            )
            results.append(result)
            total_mb = sum(r.size_bytes for r in results) / 1024 / 1024
            log.info(
                "[%d/%d] done — %s (%.1f MB). Accumulated: %.0f MB",
                i,
                total,
                f.name,
                result.size_bytes / 1024 / 1024,
                total_mb,
            )
    return results


def _download_with_retry(
    file: RemoteFile,
    target: Path,
    client: httpx.Client,
    max_attempts: int,
) -> DownloadResult:
    last_exc: Exception | None = None
    restarted = False
    for attempt in range(1, max_attempts + 1):
        try:
            try:
                return _download_streaming(file, target, client)
            except httpx.HTTPStatusError as exc:
                if (
                    restarted
                    or exc.response.status_code != 416
                    or not target.exists()
                    or target.stat().st_size == 0
                    or "range" not in exc.request.headers
                ):
                    raise
                # The prefix may be complete or stale. Never promote it on 416.
                # Retry once from scratch, within this attempt.
                restarted = True
                target.unlink()
                return _download_streaming(file, target, client)
        except (httpx.HTTPError, OSError) as exc:
            last_exc = exc
            if attempt == max_attempts:
                break
            backoff = min(60.0, 2.0**attempt)
            log.warning(
                "download failed (attempt %d/%d) for %s: %s — retry in %.1fs",
                attempt,
                max_attempts,
                file.name,
                exc,
                backoff,
            )
            time.sleep(backoff)
    raise RuntimeError(
        f"download of {file.name} failed after {max_attempts} attempts"
    ) from last_exc


def _download_streaming(
    file: RemoteFile,
    target: Path,
    client: httpx.Client,
) -> DownloadResult:
    existing = target.stat().st_size if target.exists() else 0
    headers: dict[str, str] = {}
    resumed = False
    if existing > 0:
        headers["Range"] = f"bytes={existing}-"
        resumed = True
        log.info("resuming %s from byte %d", file.name, existing)

    mode = "ab" if resumed else "wb"
    with client.stream("GET", file.url, headers=headers) as response:
        if response.status_code == 200 and "content-range" in response.headers:
            raise RuntimeError(f"{file.name}: unexpected Content-Range for HTTP 200")
        if resumed and response.status_code == 200:
            # Server ignored Range — start over.
            log.info("server ignored Range for %s; starting from scratch", file.name)
            existing = 0
            resumed = False
            mode = "wb"
        elif resumed and response.status_code != 206:
            response.raise_for_status()
            raise RuntimeError(
                f"{file.name}: unexpected HTTP {response.status_code} for Range resume"
            )
        else:
            response.raise_for_status()

        # HTTP 206 alone is not evidence that a resumed body starts at our
        # cached offset. Validate the exact open-ended range *before* append.
        if response.status_code == 206:
            _require_matching_content_range(response, existing)
        elif response.status_code != 200:
            raise RuntimeError(f"{file.name}: unexpected HTTP {response.status_code} for full GET")

        with target.open(mode) as fh:
            downloaded = existing
            last_report = downloaded
            t0 = time.monotonic()
            for chunk in response.iter_bytes(_CHUNK_BYTES):
                fh.write(chunk)
                downloaded += len(chunk)
                if downloaded - last_report >= _PROGRESS_EVERY_BYTES:
                    elapsed = time.monotonic() - t0 or 0.001
                    speed = (downloaded - existing) / elapsed / 1024 / 1024
                    log.info(
                        "  %s — %.0f MB downloaded (%.1f MB/s)",
                        file.name,
                        downloaded / 1024 / 1024,
                        speed,
                    )
                    last_report = downloaded

    size = target.stat().st_size
    expected = _expected_size(response, existing)
    if expected is not None and size != expected:
        raise RuntimeError(f"{file.name}: downloaded {size} bytes, expected {expected}")

    elapsed = time.monotonic() - t0 or 0.001
    speed = (size - existing) / elapsed / 1024 / 1024
    log.info(
        "downloaded %s — %.1f MB in %.0fs (%.1f MB/s)",
        file.name,
        size / 1024 / 1024,
        elapsed,
        speed,
    )
    return DownloadResult(file=file, path=target, size_bytes=size, resumed=resumed)


def _require_matching_content_range(response: httpx.Response, existing: int) -> None:
    """Reject a 206 whose advertised slice cannot complete our cached prefix.

    This guards splice offsets; it is not a digest or an authenticity check
    for the cached prefix or the upstream RFB/IA object.
    """
    value = response.headers.get("content-range", "")
    match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", value)
    if match is None:
        raise RuntimeError(f"invalid Content-Range for resumed download: {value!r}")
    start, end, total = (int(part) for part in match.groups())
    ordered = 0 <= start <= end < total
    aligned = existing > 0 and start == existing and end == total - 1
    if not (ordered and aligned):
        raise RuntimeError(f"Content-Range does not match resume offset {existing}: {value!r}")


def _expected_size(response: httpx.Response, prior_bytes: int) -> int | None:
    """Best-effort total size. Returns None when the server didn't advertise it."""
    if response.status_code == 206:
        # Content-Range: bytes start-end/total
        cr = response.headers.get("content-range", "")
        if "/" in cr:
            tail = cr.rsplit("/", 1)[1]
            if tail.isdigit():
                return int(tail)
        return None
    cl = response.headers.get("content-length")
    if cl and cl.isdigit():
        return prior_bytes + int(cl)
    return None
