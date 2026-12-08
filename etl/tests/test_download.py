"""Tests for the download module.

We mock the HTTP layer with httpx.MockTransport so tests never touch the network.
"""

from __future__ import annotations

import httpx
import pytest

from ficha_etl import download
from ficha_etl.sources import RemoteFile

PAYLOAD = b"x" * 5000  # 5kB fixture payload


def _file() -> RemoteFile:
    return RemoteFile(
        name="Empresas0.zip",
        url="https://rfb.example.test/2026-01/Empresas0.zip",
        kind="empresas",
    )


def _serve_full(_request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        200,
        content=PAYLOAD,
        headers={"content-length": str(len(PAYLOAD))},
    )


def test_downloads_full_file(tmp_path):
    client = httpx.Client(transport=httpx.MockTransport(_serve_full))
    result = download.download_one(_file(), tmp_path, client=client)
    assert result.size_bytes == len(PAYLOAD)
    assert result.resumed is False
    assert result.path.read_bytes() == PAYLOAD


def test_resumes_partial_download(tmp_path):
    """When a partial file exists locally, we send Range and the server
    returns 206 with the missing tail."""
    file = _file()
    target = tmp_path / file.name
    partial = download._partial_path(file, target)
    partial.parent.mkdir(parents=True)
    prefix = PAYLOAD[:2000]
    partial.write_bytes(prefix)

    captured: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["range"] = request.headers.get("range", "")
        tail = PAYLOAD[2000:]
        return httpx.Response(
            206,
            content=tail,
            headers={
                "content-range": f"bytes 2000-{len(PAYLOAD) - 1}/{len(PAYLOAD)}",
                "content-length": str(len(tail)),
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    result = download.download_one(file, tmp_path, client=client)

    assert captured["range"] == "bytes=2000-"
    assert result.resumed is True
    assert not partial.exists()
    assert result.size_bytes == len(PAYLOAD)
    assert target.read_bytes() == PAYLOAD


@pytest.mark.parametrize(
    ("bad_range", "suffix"),
    [
        ("bytes 0-2999/5000", PAYLOAD[:3000]),  # different start, same final size
        ("bytes 2000-4998/5000", PAYLOAD[2000:]),  # truncated advertised end
        ("bytes 2000-4999/*", PAYLOAD[2000:]),  # unknown total
        ("bytes 2000-1999/2000", b""),  # mathematically impossible interval
        ("", PAYLOAD[2000:]),  # omitted range evidence
    ],
)
def test_resume_rejects_incompatible_content_range(tmp_path, bad_range, suffix):
    file = _file()
    target = tmp_path / file.name
    partial = download._partial_path(file, target)
    partial.parent.mkdir(parents=True)
    original_prefix = PAYLOAD[:2000]
    partial.write_bytes(original_prefix)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["range"] == "bytes=2000-"
        return httpx.Response(206, content=suffix, headers={"content-range": bad_range})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(RuntimeError, match="Content-Range"):
        download.download_one(file, tmp_path, client=client, max_attempts=1)
    # A misleading 206 must not append a single byte to the prior file.
    assert partial.read_bytes() == original_prefix
    assert not target.exists()


@pytest.mark.parametrize("status", [201, 204])
def test_resume_rejects_other_success_status_codes(tmp_path, status):
    file = _file()
    target = tmp_path / file.name
    partial = download._partial_path(file, target)
    partial.parent.mkdir(parents=True)
    prefix = PAYLOAD[:2000]
    partial.write_bytes(prefix)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["range"] == "bytes=2000-"
        return httpx.Response(status, content=b"" if status == 204 else PAYLOAD[2000:])

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(RuntimeError, match="unexpected HTTP"):
        download.download_one(file, tmp_path, client=client, max_attempts=1)
    assert partial.read_bytes() == prefix
    assert not target.exists()


@pytest.mark.parametrize("status", [201, 204])
def test_new_download_rejects_other_success_status_codes(tmp_path, status):
    file = _file()

    def handler(request: httpx.Request) -> httpx.Response:
        assert "range" not in request.headers
        return httpx.Response(status, content=b"" if status == 204 else PAYLOAD)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(RuntimeError, match="unexpected HTTP"):
        download.download_one(file, tmp_path, client=client, max_attempts=1)
    assert not (tmp_path / file.name).exists()


def test_unrequested_partial_response_is_rejected(tmp_path):
    def handler(request: httpx.Request) -> httpx.Response:
        assert "range" not in request.headers
        return httpx.Response(
            206,
            content=PAYLOAD,
            headers={"content-range": "bytes 0-4999/5000"},
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    with pytest.raises(RuntimeError, match="Content-Range"):
        download.download_one(_file(), tmp_path, client=client, max_attempts=1)
    assert not (tmp_path / _file().name).exists()


def test_restarts_when_server_ignores_range(tmp_path):
    """Some servers reply 200 to a Range request — we must overwrite, not append."""
    file = _file()
    target = tmp_path / file.name
    partial = download._partial_path(file, target)
    partial.parent.mkdir(parents=True)
    partial.write_bytes(b"garbage" * 100)

    client = httpx.Client(transport=httpx.MockTransport(_serve_full))
    result = download.download_one(file, tmp_path, client=client)
    assert result.size_bytes == len(PAYLOAD)
    assert target.read_bytes() == PAYLOAD


def test_retries_then_succeeds(tmp_path):
    attempts: list[int] = []

    def flaky(request: httpx.Request) -> httpx.Response:
        attempts.append(1)
        if len(attempts) < 3:
            raise httpx.ConnectError("simulated network blip")
        return _serve_full(request)

    client = httpx.Client(transport=httpx.MockTransport(flaky))
    result = download.download_one(_file(), tmp_path, client=client, max_attempts=4)
    assert result.size_bytes == len(PAYLOAD)
    assert len(attempts) == 3


def test_raises_after_max_attempts(tmp_path):
    def always_fails(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("nope")

    client = httpx.Client(transport=httpx.MockTransport(always_fails))
    with pytest.raises(RuntimeError, match="failed after 2 attempts"):
        download.download_one(_file(), tmp_path, client=client, max_attempts=2)


def test_size_mismatch_is_an_error(tmp_path):
    def short(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=PAYLOAD[:100],
            headers={"content-length": str(len(PAYLOAD))},  # lies
        )

    client = httpx.Client(transport=httpx.MockTransport(short))
    with pytest.raises(RuntimeError, match="downloaded"):
        download.download_one(_file(), tmp_path, client=client, max_attempts=1)


def test_incomplete_transfer_does_not_publish_or_replace(tmp_path):
    file = _file()
    target = tmp_path / file.name
    target.write_bytes(b"previous")

    def short(_request):
        return httpx.Response(200, content=PAYLOAD[:100], headers={"content-length": "5000"})

    with httpx.Client(transport=httpx.MockTransport(short)) as client:
        with pytest.raises(RuntimeError, match="downloaded"):
            download.download_one(file, tmp_path, client=client, max_attempts=1)
    assert target.read_bytes() == b"previous"
    assert download._partial_path(file, target).read_bytes() == PAYLOAD[:100]


def test_fallback_url_never_resumes_another_sources_prefix(tmp_path):
    first = _file()
    second = RemoteFile(name=first.name, url="https://mirror.example.test/a", kind=first.kind)
    target = tmp_path / first.name
    partial = download._partial_path(first, target)
    partial.parent.mkdir(parents=True)
    partial.write_bytes(b"old-prefix")

    def handler(request):
        assert "range" not in request.headers
        return _serve_full(request)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = download.download_one(second, tmp_path, client=client)
    assert not result.resumed
    assert target.read_bytes() == PAYLOAD
    assert partial.read_bytes() == b"old-prefix"


def test_download_all_runs_sequentially(tmp_path):
    files = [RemoteFile(name=f"f{i}.zip", url=f"https://x/{i}", kind="cnaes") for i in range(3)]
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return _serve_full(request)

    # download_all opens its own client; bypass by patching httpx.Client briefly.
    transport = httpx.MockTransport(handler)
    original_client = httpx.Client

    def patched(*args, **kwargs):
        kwargs.setdefault("transport", transport)
        return original_client(*args, **kwargs)

    import httpx as _httpx

    _httpx.Client = patched  # type: ignore[assignment]
    try:
        results = download.download_all(files, tmp_path)
    finally:
        _httpx.Client = original_client  # type: ignore[assignment]

    assert len(results) == 3
    assert len(seen) == 3
    assert all(r.size_bytes == len(PAYLOAD) for r in results)
