"""Exercise the real stage_all and offline QRF uploader together."""

from __future__ import annotations

import hashlib
import io
import os
import sys
import sqlite3
import zipfile
from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from ficha_etl import raw_preflight, upstream
from ficha_etl.raw_authority import AuthorityRefused, Pin
from ficha_etl.raw_offline_upload import run_offline_raw_upload
from ficha_etl.raw_qrf import OfflineReconciler, SyntheticSink, historical_receipts
from ficha_etl.raw_readback import RawReadbackError
from ficha_etl.sources import canonical_inventory

MONTH = "2026-07"


def require(condition):
    if not condition:
        raise AssertionError("offline uploader control failed")


@pytest.fixture
def setup(tmp_path, monkeypatch):
    def no_network(*args, **kwargs):
        raise AssertionError("real network forbidden")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", no_network)
    monkeypatch.setattr(upstream, "discover_token", no_network)
    path = tmp_path / "qrf.sqlite"
    sink = SyntheticSink()
    authority = OfflineReconciler(path, sink, create=True)
    bodies = {}
    for i, spec in enumerate(canonical_inventory()):
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as archive:
            archive.writestr(zipfile.ZipInfo("fixture.txt"), bytes([i]))
        bodies[spec.name] = output.getvalue()
    return path, sink, authority, bodies


def transport_for(bodies, *, redirect=None, requests=None):
    def handler(request):
        if requests is not None:
            requests.append(str(request.url))
        require(request.method == "GET")
        name = request.url.path.rsplit("/", 1)[-1]
        if name == redirect:
            return httpx.Response(302, headers={"Location": "https://example.invalid/target"})
        body = bodies[name]
        return httpx.Response(
            200, headers={"Content-Length": str(len(body))}, stream=httpx.ByteStream(body)
        )

    return httpx.MockTransport(handler)


def run(setup, *, transport=None, max_bytes=65536):
    _, sink, authority, bodies = setup
    return run_offline_raw_upload(
        authority,
        sink,
        MONTH,
        "a" * 32,
        "b" * 32,
        transport if transport is not None else transport_for(bodies),
        max_bytes=max_bytes,
    )


def counts(path, month=None):
    with sqlite3.connect(path) as db:
        if month is None:
            return tuple(
                db.execute(f"SELECT count(*) FROM qrf_{table}").fetchone()[0]
                for table in ("intent", "pin", "claim", "receipt")
            )
        return db.execute(
            """SELECT count(*) FROM qrf_receipt r JOIN qrf_claim c ON c.token=r.token
               WHERE c.month=? AND c.state='TEST_MATCHED'""",
            (month,),
        ).fetchone()[0]


def test_exact_aggregate_cap_and_preexisting_match(setup, monkeypatch):
    path, sink, _, bodies = setup
    first = next(iter(bodies))
    sink._objects[MONTH, first] = bodies[first]
    apply = sink.apply_if_absent
    effects = []

    def tracked(grant, body):
        result = apply(grant, body)
        effects.append(result)
        return result

    monkeypatch.setattr(sink, "apply_if_absent", tracked)
    receipts = run(setup, max_bytes=sum(map(len, bodies.values())))
    require(len(receipts) == 37)
    require(effects == [False] + [True] * 36)
    require(counts(path) == (1, 37, 37, 37))
    require(all(not receipt.publication_authorized for receipt in receipts))
    require(sink._objects == {(MONTH, name): body for name, body in bodies.items()})


def test_cap_minus_one_before_reserve(setup):
    path, sink, _, bodies = setup
    with pytest.raises(AuthorityRefused, match="aggregate byte cap"):
        run(setup, max_bytes=sum(map(len, bodies.values())) - 1)
    require(counts(path) == (0, 0, 0, 0))
    require(sink._sequence == 0 and not sink._objects and not sink._grants)


def test_last_redirect_before_reserve(setup):
    path, sink, _, bodies = setup
    requests = []
    with pytest.raises(RuntimeError, match="redirected RFB source"):
        run(
            setup,
            transport=transport_for(bodies, redirect=list(bodies)[-1], requests=requests),
        )
    require(len(requests) == 37 and not any("example.invalid" in url for url in requests))
    require(counts(path) == (0, 0, 0, 0))
    require(not sink._grants and not sink._objects)


def test_last_two_valid_zip_paths_swapped_before_reserve(setup, monkeypatch):
    path, sink, _, bodies = setup
    stage = raw_preflight.stage_all

    def swapped(*args, **kwargs):
        staged = stage(*args, **kwargs)
        a, b = list(bodies)[-2:]
        pa, sa, ha = staged[a]
        pb, sb, hb = staged[b]
        require(sa == sb and ha != hb)
        staged[a] = (pb, sa, ha)
        staged[b] = (pa, sb, hb)
        return staged

    monkeypatch.setattr(raw_preflight, "stage_all", swapped)
    with pytest.raises(AuthorityRefused, match="staged identity changed"):
        run(setup)
    require(counts(path) == (0, 0, 0, 0))
    require(not sink._grants and not sink._objects)


def test_ack_lost_after_apply_and_return_lost_after_commit(setup, monkeypatch):
    path, sink, authority, bodies = setup
    apply = sink.apply_if_absent
    reconcile = authority.reconcile
    calls = []
    claims = []

    def lose_ack(grant, body):
        calls.append(grant.claim.token)
        result = apply(grant, body)
        if len(calls) == 1:
            raise httpx.ReadError("synthetic response lost")
        return result

    def lose_return(claim):
        claims.append(claim)
        result = reconcile(claim)
        if len(claims) == 1:
            raise OSError("synthetic return lost after commit")
        return result

    monkeypatch.setattr(sink, "apply_if_absent", lose_ack)
    monkeypatch.setattr(authority, "reconcile", lose_return)
    receipts = run(setup)
    require(len(calls) == len(set(calls)) == len(claims) == 37)
    require(authority.receipt_for_claim(claims[0]) == receipts[0])
    require(authority.receipt_for_claim(replace(claims[0], generation="c" * 32)) is None)
    require(counts(path) == (1, 37, 37, 37))
    require(sink._objects == {(MONTH, name): body for name, body in bodies.items()})


def test_terminal_busy_after_readback_stops_with_unknown(setup, monkeypatch):
    path, sink, authority, bodies = setup
    connect = sqlite3.connect
    reader = connect(path, isolation_level=None, timeout=0)
    read = sink._read
    trace = []

    def traced(*args, **kwargs):
        kwargs["timeout"] = 0
        db = connect(*args, **kwargs)
        db.set_trace_callback(trace.append)
        return db

    def read_then_lock(claim):
        observation = read(claim)
        reader.execute("BEGIN")
        require(reader.execute("SELECT state FROM qrf_claim").fetchall() == [("UNKNOWN",)])
        return observation

    try:
        with monkeypatch.context() as patch:
            patch.setattr(sqlite3, "connect", traced)
            patch.setattr(sink, "_read", read_then_lock)
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                run(setup)
        require(any("INSERT INTO qrf_receipt" in sql for sql in trace))
        require(trace[-2:] == ["COMMIT", "ROLLBACK"])
    finally:
        reader.close()
    claim = authority.lookup_unknown(MONTH)
    require(claim is not None and authority.receipt_for_claim(claim) is None)
    require(counts(path) == (1, 37, 1, 0))
    require(len(sink._objects) == 1)


def test_36_current_plus_one_other_month_not_success(setup):
    path, sink, authority, bodies = setup
    other = "2026-06"
    pins = [Pin(n, hashlib.sha256(b).hexdigest(), len(b)) for n, b in bodies.items()]
    authority.reserve(other, f"ficha-{other}", "c" * 32, "d" * 32, pins)
    last = list(bodies)[-1]
    old = authority.admit(other, last)
    sink.apply_if_absent(old, bodies[last])
    historical = authority.reconcile(old.claim)

    # Incomplete catalog is irrelevant. The live sink has divergent bytes.
    divergent = b"x" * len(bodies[last])
    sink._objects[MONTH, last] = divergent
    with pytest.raises(RawReadbackError, match="differs"):
        run(setup)
    require(sink._objects[MONTH, last] == divergent)
    require(counts(path, MONTH) == 36 and counts(path, other) == 1)
    require(len(historical_receipts(path)) == 37)
    claim = authority.lookup_unknown(MONTH)
    require(claim.pin.name == last and authority.receipt_for_claim(claim) is None)
    require(authority.receipt_for_claim(old.claim) == historical)
    require(authority.receipt_for_claim(replace(old.claim, month=MONTH)) is None)


@pytest.mark.parametrize("aba", [False, True])
def test_immutable_parser_and_cumulative_budget(setup, monkeypatch, aba):
    path, sink, _, bodies = setup

    def compressed(data):
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as archive:
            archive.writestr(
                zipfile.ZipInfo("fixture.txt"),
                data,
                compress_type=zipfile.ZIP_DEFLATED,
                compresslevel=9,
            )
        return output.getvalue()

    last = list(bodies)[-1]
    for i, name in enumerate(bodies):
        bodies[name] = compressed(bytes([i]) * 100)
    small = compressed(b"A" * 100)
    large = compressed(b"A" * 200)
    require(len(small) == len(large) and small != large)
    bodies[last] = large if aba else small
    monkeypatch.setattr(raw_preflight, "_MAX_RAW_UNCOMPRESSED_BYTES", 3700)
    parser = raw_preflight._raw_zip_crc_and_budget
    swaps = []

    def observe_small(source, *, expanded, members):
        if aba and isinstance(source, Path) and source.name == last:
            require(source.read_bytes() == large)
            source.write_bytes(small)
            try:
                result = parser(source, expanded=expanded, members=members)
                swaps.append(result)
                return result
            finally:
                source.write_bytes(large)
        return parser(source, expanded=expanded, members=members)

    monkeypatch.setattr(raw_preflight, "_raw_zip_crc_and_budget", observe_small)
    if aba:
        with pytest.raises(RuntimeError, match="global uncompressed limit"):
            run(setup)
        require(swaps == [(3700, 37)])
        require(counts(path) == (0, 0, 0, 0))
        require(sink._sequence == 0 and not sink._grants and not sink._objects)
    else:
        require(len(run(setup)) == 37)
        require(counts(path) == (1, 37, 37, 37))
        require(sink._objects == {(MONTH, name): body for name, body in bodies.items()})


def test_penultimate_cookie_refused_before_last_get(setup):
    path, sink, _, bodies = setup
    requests = []
    penultimate = list(bodies)[-2]

    def handler(request):
        require("cookie" not in request.headers)
        name = request.url.path.rsplit("/", 1)[-1]
        requests.append(name)
        body = bodies[name]
        headers = {"Content-Length": str(len(body))}
        if name == penultimate:
            headers["Set-Cookie"] = "synthetic=1; Path=/"
        return httpx.Response(200, headers=headers, stream=httpx.ByteStream(body))

    with pytest.raises(RuntimeError, match="synthetic session cookies forbidden"):
        run(setup, transport=httpx.MockTransport(handler))
    require(requests == list(bodies)[:-1])
    require(counts(path) == (0, 0, 0, 0))
    require(sink._sequence == 0 and not sink._grants and not sink._objects)


def test_error_before_second_apply_preserves_prefix(setup, monkeypatch):
    path, sink, authority, bodies = setup
    apply = sink.apply_if_absent
    grants = []
    first, second = list(bodies)[:2]

    def fail_before_apply(grant, body):
        grants.append(grant)
        if len(grants) == 2:
            raise httpx.ReadError("synthetic response lost before apply")
        return apply(grant, body)

    monkeypatch.setattr(sink, "apply_if_absent", fail_before_apply)
    with pytest.raises(RawReadbackError):
        run(setup)
    require([grant.claim.pin.name for grant in grants] == [first, second])
    require(counts(path) == (1, 37, 2, 1))
    with sqlite3.connect(path) as db:
        require(
            dict(db.execute("SELECT name,state FROM qrf_claim"))
            == {first: "TEST_MATCHED", second: "UNKNOWN"}
        )
    require(authority.receipt_for_claim(grants[0].claim) is not None)
    require(authority.lookup_unknown(MONTH) == grants[1].claim)
    require(authority.receipt_for_claim(grants[1].claim) is None)
    require(sink._objects == {(MONTH, first): bodies[first]})
    require(len(sink._grants) == 2)
    with pytest.raises(AuthorityRefused, match="grant not active"):
        apply(grants[1], bodies[second])
    with pytest.raises(sqlite3.IntegrityError):
        run(setup)
    require(counts(path) == (1, 37, 2, 1))
    require(len(grants) == len(sink._grants) == 2)
    require(sink._objects == {(MONTH, first): bodies[first]})


@pytest.mark.parametrize("stale_count", [1, 18], ids=["one-stale", "eighteen-stale"])
def test_stale_generation_refused_without_overwrite(setup, monkeypatch, stale_count):
    """Synthetic counterpart, not proof of a real remote catalog or atomic creation."""
    path, sink, authority, bodies = setup
    stale = {}
    for i, name in enumerate(list(bodies)[:stale_count]):
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as archive:
            archive.writestr(zipfile.ZipInfo("fixture.txt"), bytes([255 - i]))
        old = output.getvalue()
        require(len(old) == len(bodies[name]) and old != bodies[name])
        stale[MONTH, name] = old
    sink._objects.update(stale)
    apply = sink.apply_if_absent
    effects = []

    def tracked(grant, body):
        result = apply(grant, body)
        effects.append((grant.claim.pin.name, result))
        return result

    monkeypatch.setattr(sink, "apply_if_absent", tracked)
    with pytest.raises(RawReadbackError, match="differs"):
        run(setup)
    first = next(iter(bodies))
    require(effects == [(first, False)])
    require(sink._objects == stale)
    require(counts(path) == (1, 37, 1, 0))
    claim = authority.lookup_unknown(MONTH)
    require(claim is not None and claim.pin.name == first)
    require(authority.receipt_for_claim(claim) is None)


@pytest.mark.parametrize("failure", ["open", "same-inode", "fifo", "kernel-emfile"])
def test_last_staged_source_failure_precedes_reserve(setup, monkeypatch, failure):
    """Retire the old late-egress witness without bypassing real admission."""
    import errno

    if failure == "fifo" and (os.name != "posix" or not hasattr(os, "mkfifo")):
        pytest.skip("requires POSIX FIFO")
    if failure == "kernel-emfile" and sys.platform != "linux":
        pytest.skip("requires Linux RLIMIT_NOFILE")

    path, sink, authority, bodies = setup
    last = list(bodies)[-1]
    stage = raw_preflight.stage_all
    original_open = Path.open
    native_open = os.open
    opened = []
    reservations = []

    def forbid_reserve(*args, **kwargs):
        reservations.append(True)
        pytest.fail("reservation before all immutable bodies were admitted")

    def staged_then_fault(*args, **kwargs):
        staged = stage(*args, **kwargs)
        target, size, digest = staged[last]
        staged_paths = {entry[0] for entry in staged.values()}
        if failure == "same-inode":
            replacement = bodies[list(bodies)[-2]]
            require(len(replacement) == size)
            require(hashlib.sha256(replacement).hexdigest() != digest)
            before = target.stat()
            with original_open(target, "r+b") as writer:
                writer.write(replacement)
                writer.flush()
            after = target.stat()
            require((before.st_dev, before.st_ino) == (after.st_dev, after.st_ino))
            require(target.read_bytes() == replacement)

        if failure == "fifo":
            target.unlink()
            os.mkfifo(target)

        def tracked_open(candidate, flags, *args, **kwargs):
            if candidate in staged_paths:
                opened.append(candidate.name)
                if candidate == target:
                    if failure == "open":
                        raise OSError(errno.EMFILE, "injected late open failure")
                    if failure == "fifo":
                        import signal

                        def deadline(*_):
                            pytest.fail("FIFO open blocked")

                        previous = signal.signal(signal.SIGALRM, deadline)
                        try:
                            signal.setitimer(signal.ITIMER_REAL, 5)
                            return native_open(candidate, flags, *args, **kwargs)
                        finally:
                            signal.setitimer(signal.ITIMER_REAL, 0)
                            signal.signal(signal.SIGALRM, previous)
                    if failure == "kernel-emfile":
                        import resource

                        limit = resource.getrlimit(resource.RLIMIT_NOFILE)
                        held = []
                        try:
                            cap = 128 if limit[0] == resource.RLIM_INFINITY else min(128, limit[0])
                            resource.setrlimit(resource.RLIMIT_NOFILE, (cap, limit[1]))
                            while True:
                                try:
                                    held.append(native_open(os.devnull, os.O_RDONLY))
                                except OSError as exc:
                                    require(exc.errno == errno.EMFILE)
                                    break
                            # Do not synthesize the target error; the kernel must refuse it.
                            fd = native_open(candidate, flags, *args, **kwargs)
                            os.close(fd)
                            pytest.fail("target open succeeded despite FD exhaustion")
                        finally:
                            for fd in held:
                                os.close(fd)
                            resource.setrlimit(resource.RLIMIT_NOFILE, limit)
            return native_open(candidate, flags, *args, **kwargs)

        monkeypatch.setattr(os, "open", tracked_open)
        return staged

    monkeypatch.setattr(authority, "reserve", forbid_reserve)
    monkeypatch.setattr(raw_preflight, "stage_all", staged_then_fault)
    if failure in ("open", "kernel-emfile"):
        with pytest.raises(OSError) as caught:
            run(setup)
        require(caught.value.errno == errno.EMFILE)
    elif failure == "fifo":
        with pytest.raises(AuthorityRefused, match="not a regular file"):
            run(setup)
    else:
        with pytest.raises(AuthorityRefused, match="staged identity changed"):
            run(setup)
    require(opened == list(bodies))
    require(not reservations and counts(path) == (0, 0, 0, 0))
    require(sink._sequence == 0 and not sink._grants and not sink._objects)
