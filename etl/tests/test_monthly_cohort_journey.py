"""Offline composition of the producer, pinned transport and independent readback."""

import hashlib
import json
import zipfile
from types import SimpleNamespace

import duckdb
import httpx
import pytest

from ficha_etl import monthly_cohort_job
from ficha_etl import monthly_sharded as cli
from ficha_etl.monthly_cohort_job import produce_and_authorize, produce_and_observe
from ficha_etl.monthly_custody_artifact import require_transported_binding
from ficha_etl.monthly_source_bag_gate import EXPECTED_PARTS, _write_receipt
from ficha_etl.raw_cohort_readback import consume_and_observe_descriptor
from ficha_etl.raw_readback import RawReadbackError
from .monthly_dry_run_shard import assert_dry_run_shard
from .test_transform import ESTABELECIMENTO_ROWS, _build_full_fixture_zips, _zip_with_csv


# Fixed independent oracle from G630: the DVs are not computed by production code.
_DRY_ROOTS = ("70123456", "AA123456")
_DRY_ORDERS = ("0001", "0002", "0003", "00A4", "E08G")
_DRY_DVS = (("24", "05", "96", "08", "55"), ("57", "38", "19", "30", "88"))


def _dry_run_fixture(target):
    _build_full_fixture_zips(target)
    companies = []
    partners = []
    simples = []
    for index, (root, dvs) in enumerate(zip(_DRY_ROOTS, _DRY_DVS, strict=True)):
        other = _DRY_ROOTS[1 - index]
        companies.append((root, f"EMPRESA {root}", "2062", "49", "10000,00", "03", ""))
        partners.append(
            (
                root,
                "1",
                f"EMPRESA {other}",
                other + "0001" + _DRY_DVS[1 - index][0],
                "49",
                "20200101",
                "105",
                "",
                "",
                "",
                "0",
            )
        )
        simples.append((root, "S" if index == 0 else "N", "20200101", "", "N", "", ""))
        for order_index, (order, dv) in enumerate(zip(_DRY_ORDERS, dvs, strict=True)):
            row = list(ESTABELECIMENTO_ROWS[0])
            row[:6] = [
                root,
                order,
                dv,
                "1" if order_index == 0 else "2",
                f"FANTASIA {root}-{order}",
                "08" if order_index == 4 else "02",
            ]
            name = f"Estabelecimentos{index * 5 + order_index}"
            _zip_with_csv(target / f"{name}.zip", f"{name}.CSV", [tuple(row)])
    for name, rows in (
        ("Empresas0", companies),
        ("Socios0", partners),
        ("Simples", simples),
    ):
        _zip_with_csv(target / f"{name}.zip", f"{name}.CSV", rows)


def _assert_dry_run_relations(out, payload):
    with duckdb.connect() as con:
        expected = []
        for index, (root, dvs) in enumerate(zip(_DRY_ROOTS, _DRY_DVS, strict=True)):
            other = _DRY_ROOTS[1 - index]
            for j, (order, dv) in enumerate(zip(_DRY_ORDERS, dvs, strict=True)):
                expected.append(
                    (
                        root,
                        root + order + dv,
                        f"EMPRESA {root}",
                        f"FANTASIA {root}-{order}",
                        "1" if j == 0 else "2",
                        "08" if j == 4 else "02",
                        index == 0,
                        other + "0001" + _DRY_DVS[1 - index][0],
                    )
                )
        actual = con.execute(
            """
            SELECT c.cnpj_base, c.cnpj, c.razao_social, c.nome_fantasia,
                   c.identificador_matriz_filial, c.situacao_cadastral,
                   c.opcao_simples, s.cnpj_socio
            FROM read_parquet(?) c
            JOIN read_parquet(?) s USING (cnpj_base)
            """,
            [str(out / "cnpjs.parquet"), str(out / "socios.parquet")],
        ).fetchall()
        assert sorted(actual) == sorted(expected)
        roots = con.execute(
            """
            SELECT cnpj_base, qtd_estabelecimentos, qtd_estabelecimentos_ativos
            FROM read_parquet(?) ORDER BY cnpj_base
            """,
            [str(out / "raizes.parquet")],
        ).fetchall()
        assert roots == [(root, 5, 4) for root in _DRY_ROOTS]
        expected_counts = {}
        for key, name in cli._STANDARD_FILE_NAMES.items():
            if name.endswith(".parquet"):
                result = con.execute("SELECT count(*) FROM read_parquet(?)", [str(out / name)])
                expected_counts[key] = result.fetchone()[0]
    assert payload["row_counts"] == expected_counts
    assert expected_counts["cnpjs"] == 10
    assert expected_counts["raizes"] == expected_counts["socios"] == 2


@pytest.mark.parametrize("admission_mode", ["a", "b"])
@pytest.mark.parametrize(
    "mode",
    [
        "success",
        "corrupt",
        "wrong-binding",
        "changed-descriptor",
        "partial",
        "job",
        "job-readback-change",
        "authorize",
        "authorize-v11",
        "dry-run-v11",
        "authorize-refused",
        "authorize-output-swap",
        "authorize-run-swap",
        "authorize-pending-swap",
    ],
)
def test_produce_returns_same_pins_for_transport_and_readback(
    tmp_path, monkeypatch, mode, admission_mode
):
    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)
    monkeypatch.delenv("GITHUB_RUN_ATTEMPT", raising=False)
    monkeypatch.setenv("FICHA_SOURCE_RUN_ID", "test:run:7")
    opt_in = mode in {"authorize-v11", "dry-run-v11"}
    if opt_in:
        monkeypatch.setattr(cli, "COMPANIES_WIRE_VERSION", "1.1.0")
        monkeypatch.setattr(cli, "COMPANIES_SHARD_BY", "cnpj_base_prefix_or_base36_mod_100_v1")
    root = tmp_path / "raw"
    out = tmp_path / "out"
    descriptor = tmp_path / (
        "pending.json" if opt_in or mode.startswith("authorize") else "descriptor.json"
    )
    checkpoint = tmp_path / "checkpoint.sqlite"
    acquired = []
    transformed = []
    mirror = {}
    reads = []
    admitted = {}
    confirmations = []

    def forbid(*args, **kwargs):
        pytest.fail("no legacy upload, second acquisition or credentials")

    def stage(specs, month, token, target):
        acquired.append(month)
        assert target == root
        staged = {}
        if mode == "dry-run-v11":
            _dry_run_fixture(target)
        for spec in specs:
            path = target / spec.name
            if mode != "dry-run-v11":
                with zipfile.ZipFile(path, "w") as archive:
                    archive.writestr("data.csv", spec.name)
            body = path.read_bytes()
            staged[spec.name] = (path, len(body), hashlib.sha256(body).hexdigest())
        return staged

    real_transform = cli.transform.transform_snapshot

    def transform(month, **kwargs):
        cohort = kwargs["cohort"]
        transformed.append(cohort)
        assert kwargs.get("admission_mode", "a") == admission_mode
        if mode == "dry-run-v11":
            return real_transform(month, **kwargs)
        files = cli.transform.extract_all(
            month,
            None,
            kwargs["cache_dir"] / "extract",
            cohort=cohort,
            admission_mode=kwargs.get("admission_mode", "a"),
        )
        assert kwargs["cache_dir"] == root / "scratch"
        assert len(files) == 37
        for file in files:
            assert file.csv_path.read_text() == file.zip_name
        _write_receipt(
            cli._source_receipt_path(out),
            {
                "schema": "ficha-parsed-rfb-key-multiset-v1",
                "month": month,
                "identity_level": "parsed-duckdb-source-not-zip-custody",
                "status": "ok",
                "parts": [
                    {"zip_name": name, "parsed_csv_size": 100 + i, "parsed_csv_rows": 1}
                    for i, name in enumerate(EXPECTED_PARTS)
                ],
                "parsed_source_rows": 10,
                "produced_rows": 10,
                "source_only_key_exists": False,
                "output_only_key_exists": False,
            },
        )

    def handle(request):
        name = request.url.path.rsplit("/", 1)[-1]
        assert request.method == "GET"
        reads.append(name)
        body = mirror[name]
        if mode == "corrupt" and name == sorted(mirror)[-1]:
            body = bytes([body[0] ^ 1]) + body[1:]
        if mode == "job-readback-change" and name == sorted(mirror)[-1]:
            descriptor.write_bytes(descriptor.read_bytes() + b"\n")
        return httpx.Response(200, stream=httpx.ByteStream(body))

    def consume(pin, chunks):
        assert pin.name not in mirror
        if mode == "partial" and pin == transformed[0].pins[-1]:
            return
        mirror[pin.name] = b"".join(chunks)
        if mode.startswith("authorize") and len(mirror) == 1:
            # Synthetic authority record captured before the resolver runs.
            # This fixture is not a real custody/fence authority.
            pending = descriptor.read_bytes()
            original = json.loads(pending)
            assert original["files"]["cnpjs"]["sha256"] == "1" * 64
            assert original["source_attestation"]["run_id"] == "test:run:7"
            cohort_digest = transformed[0].identity
            pending_digest = hashlib.sha256(pending).hexdigest()
            admitted.update(
                month="2026-07",
                run_id="test:run:7",
                pending_sha256=pending_digest,
                cohort_sha256=cohort_digest,
                claims={
                    "schema": "ficha-raw-custody-receipt-v2",
                    "status": "REMOTE_VERSION_CONFIRMED",
                    "month": "2026-07",
                    "run_id": "test:run:7",
                    "inventory_count": 37,
                    "pin_set_sha256": "d" * 64,
                    "cohort_witness_ref": "synthetic-s",
                    "remote_bytes_witness_ref": "synthetic-r",
                    "fence_witness_ref": "synthetic-f",
                    "authority_claim_ref": "synthetic-auth",
                    "pending_descriptor_sha256": pending_digest,
                    "local_cohort_sha256": cohort_digest,
                },
            )
        if mode == "changed-descriptor" and len(mirror) == 37:
            descriptor.write_bytes(descriptor.read_bytes() + b"\n")

    monkeypatch.setattr(cli.upstream, "discover_token", lambda: "synthetic")
    monkeypatch.setattr(cli.raw_preflight, "stage_all", stage)
    monkeypatch.setattr(cli.transform, "transform_snapshot", transform)
    monkeypatch.setattr(cli.transform.fetcher_mod, "default_chain", forbid)
    monkeypatch.setattr(cli, "_require_secret", forbid)
    monkeypatch.setattr(cli.upload, "stream_raw_zips_to_ia", forbid)
    if mode != "dry-run-v11":
        monkeypatch.setattr(cli, "run_monthly_gate", lambda *args: None)

    def build_descriptor(*args):
        result = {
            "date": "2026-07",
            "row_counts": {"cnpjs": 10},
            "files": {
                name: {"sha256": "1" * 64, "sha1": "2" * 40, "size": 1}
                for name in cli._STANDARD_FILE_NAMES
            },
            "lookups": {
                name: {"sha256": "1" * 64, "sha1": "2" * 40, "size": 1}
                for name in (
                    "cnaes",
                    "motivos",
                    "municipios",
                    "naturezas",
                    "paises",
                    "qualificacoes",
                )
            },
        }
        if opt_in:
            lookup_url = "https://archive.org/download/ficha-2026-07/lookups.json"
            result["files"]["lookups"]["url"] = lookup_url
        return result

    if mode != "dry-run-v11":
        monkeypatch.setattr(cli, "build_production_descriptor", build_descriptor)
    produce_argv = [
        "produce",
        "--month",
        "2026-07",
        "--output-dir",
        str(out),
        "--descriptor",
        str(descriptor),
        "--raw-cohort-dir",
        str(root),
        "--skip-raw-upload",
    ]
    if mode != "dry-run-v11":
        produce_argv.append("--no-verify")
    if opt_in:
        produce_argv.append("--opt-in-v11")
    if admission_mode == "b":
        produce_argv.extend(["--admission-mode", "b"])
    args = cli.build_parser().parse_args(produce_argv)
    if mode == "dry-run-v11":
        # Observe the actual B extractor, not only the forwarded CLI argument.
        admission_b_calls = []
        real_admission_b = cli.transform.zip_admission.extract_admitted_zip

        def observe_admission_b(zip_path, dest_dir, *, budget):
            result = real_admission_b(zip_path, dest_dir, budget=budget)
            admission_b_calls.append((dest_dir.name, budget))
            return result

        monkeypatch.setattr(
            cli.transform.zip_admission, "extract_admitted_zip", observe_admission_b
        )
        # A dry-run must not enter the raw consumer, readback or authorization route.
        monkeypatch.setattr(monthly_cohort_job, "produce_and_observe", forbid)
        monkeypatch.setattr(monthly_cohort_job, "produce_and_authorize", forbid)
        monkeypatch.setattr(monthly_cohort_job, "consume_and_observe_descriptor_with_batch", forbid)
        monkeypatch.setattr(monthly_cohort_job, "persist_observed_binding", forbid)

        assert cli.main(produce_argv) == 0
        assert acquired == ["2026-07"]
        assert len(transformed) == 1
        assert len(transformed[0].pins) == 37
        if admission_mode == "a":
            assert not admission_b_calls
        else:
            assert sorted(name for name, _ in admission_b_calls) == sorted(
                pin.name for pin in transformed[0].pins
            )
            budget = admission_b_calls[0][1]
            assert all(seen is budget for _, seen in admission_b_calls)
            assert budget.members == len(transformed[0].pins)
        assert not mirror and not reads and not confirmations and not admitted
        assert not checkpoint.exists()
        assert not (tmp_path / "observation.json").exists()
        assert not (tmp_path / "authorized.json").exists()
        payload = json.loads(descriptor.read_bytes())
        assert payload["source_attestation"]["raw_upload_status"] == "pending"
        assert payload["source_attestation"]["local_cohort_sha256"] == transformed[0].identity
        inventory = payload["source_attestation"]["local_cohort"]
        assert inventory == {
            "month": "2026-07",
            "run_id": "test:run:7",
            "pins": [[p.name, p.size, p.sha256] for p in transformed[0].pins],
        }
        canonical = json.dumps(inventory, sort_keys=True, separators=(",", ":")).encode()
        assert hashlib.sha256(canonical).hexdigest() == transformed[0].identity
        _assert_dry_run_relations(out, payload)
        assert_dry_run_shard(
            out,
            payload,
            tmp_path / "shards",
            _DRY_ROOTS,
            _DRY_ORDERS,
            _DRY_DVS,
            admission_mode=admission_mode,
        )
        gate_path = out.parent / "evidence" / "monthly-estabelecimento-key-gate.json"
        gate = json.loads(gate_path.read_bytes())
        assert gate["status"] == "ok"
        assert gate["source_rows"] == 10
        assert gate["invalid_cnpj_rows"] == 0
        assert gate["violations"] == []
        entries = {}
        for key, entry in payload["files"].items():
            entries[cli._STANDARD_FILE_NAMES[key]] = entry
        for kind, entry in payload["lookups"].items():
            entries[f"lookups/{kind}.parquet"] = entry
        paths = {path.relative_to(out).as_posix() for path in out.rglob("*") if path.is_file()}
        assert len(entries) == 14
        assert set(entries) == paths
        for name, entry in entries.items():
            body = (out / name).read_bytes()
            assert entry["size"] == len(body)
            assert entry["sha1"] == hashlib.sha1(body, usedforsecurity=False).hexdigest()
            assert entry["sha256"] == hashlib.sha256(body).hexdigest()
        source = cli._source_receipt_path(out).read_bytes()
        source_receipt = json.loads(source)
        assert source_receipt["status"] == "ok"
        assert source_receipt["parsed_source_rows"] == source_receipt["produced_rows"] == 10
        part_rows = {}
        for part in source_receipt["parts"]:
            part_rows[part["zip_name"]] = part["parsed_csv_rows"]
        assert part_rows == {name: 1 for name in EXPECTED_PARTS}
        attestation = payload["source_attestation"]
        assert attestation["receipt_sha256"] == hashlib.sha256(source).hexdigest()
        assert attestation["cnpjs_sha256"] == payload["files"]["cnpjs"]["sha256"]

        # Attempt to consume the exact produced descriptor through the public
        # CLI. A dry-run receipt is useful evidence, not upload authority.
        before = descriptor.read_bytes()
        monkeypatch.setattr(cli, "submit_outputs_fail_closed", forbid)
        with pytest.raises(ValueError, match="raw source upload did not complete"):
            cli.main(
                [
                    "upload-outputs",
                    "--opt-in-v11",
                    "--month",
                    "2026-07",
                    "--output-dir",
                    str(out),
                    "--descriptor",
                    str(descriptor),
                    "--custody-dir",
                    str(tmp_path),
                ]
            )
        assert descriptor.read_bytes() == before
        assert cli._source_receipt_path(out).read_bytes() == source
        return
    if mode.startswith("authorize"):

        class Authority:
            def confirm_bound(self, **request):
                confirmations.append(request)
                return mode != "authorize-refused" and request == admitted

        def resolve(observed):
            assert observed.pending_descriptor == descriptor.read_bytes()
            assert observed.pins is transformed[0].pins
            assert len(observed.batch.objects) == 37
            assert not observed.batch.future_writes_fenced
            return dict(admitted["claims"])

        authority = Authority()
        with httpx.Client(transport=httpx.MockTransport(handle), trust_env=False) as client:

            def authorize():
                return produce_and_authorize(
                    args,
                    client=client,
                    checkpoint=checkpoint,
                    consume=consume,
                    resolve_claims=resolve,
                    authority=authority,
                )

            if mode == "authorize-refused":
                with pytest.raises(ValueError, match="did not confirm"):
                    authorize()
                assert not (tmp_path / "authorized.json").exists()
                assert not (tmp_path / "observation.json").exists()
            else:
                authorized = authorize()
                assert authorized == tmp_path / "authorized.json"
                envelope = json.loads(authorized.read_bytes())
                assert envelope["source_attestation"]["raw_upload_status"] == "complete"
                assert envelope["files"] == json.loads(descriptor.read_bytes())["files"]
                require_transported_binding(
                    tmp_path, envelope, month="2026-07", run_id="test:run:7", authority=authority
                )
                assert len(confirmations) == 2
                if mode == "authorize-output-swap":
                    envelope["files"]["cnpjs"]["sha256"] = "e" * 64
                elif mode == "authorize-pending-swap":
                    envelope = json.loads(descriptor.read_bytes())
                if mode not in {"authorize", "authorize-v11"}:
                    with pytest.raises(ValueError):
                        require_transported_binding(
                            tmp_path,
                            envelope,
                            month="2026-07",
                            run_id="other" if mode == "authorize-run-swap" else "test:run:7",
                            authority=authority,
                        )
                    assert len(confirmations) == 2
                else:
                    # Exercise the actual CLI entrypoint and source receipt.
                    # Only legacy transport admission and the final PUT are doubles.
                    submitted = []

                    def submit(month, output_dir, payload, **kwargs):
                        assert month == "2026-07" and output_dir == out
                        assert payload == envelope
                        submitted.append(payload)
                        return SimpleNamespace(upload=[], reuse=[])

                    argv = [
                        "upload-outputs",
                        "--month",
                        "2026-07",
                        "--output-dir",
                        str(out),
                        "--descriptor",
                        str(authorized),
                        "--custody-dir",
                        str(tmp_path),
                    ]
                    if opt_in:
                        argv.append("--opt-in-v11")
                    with monkeypatch.context() as m:
                        m.delenv("GITHUB_RUN_ID", raising=False)
                        m.delenv("GITHUB_RUN_ATTEMPT", raising=False)
                        m.setattr(cli, "_require_safe_legacy_shard_upload", lambda: None)
                        m.setattr(cli, "submit_outputs_fail_closed", submit)
                        with pytest.raises(ValueError, match="authority unavailable"):
                            cli.main(argv)
                        assert not submitted
                        m.setattr(cli, "_require_secret", lambda name: "synthetic")
                        assert cli.main(argv, custody_authority=authority) == 0
                        assert len(submitted) == 1
                        if opt_in:
                            receipt = tmp_path / "receipt-00.json"
                            receipt.write_text(
                                json.dumps(
                                    {
                                        "month": "2026-07",
                                        "prefix": "00",
                                        "name": "wire-1.1/companies-00.zip",
                                        "size": 1,
                                        "sha1": "2" * 40,
                                        "materialization_id": "a" * 64,
                                    }
                                )
                            )
                            shard_argv = [
                                "submit-shard",
                                "--opt-in-v11",
                                "--month",
                                "2026-07",
                                "--descriptor",
                                str(authorized),
                                "--custody-dir",
                                str(tmp_path),
                                "--prefix",
                                "00",
                                "--receipt",
                                str(receipt),
                                "--shard-path",
                                str(tmp_path / "companies-00.zip"),
                                "--summary",
                                str(tmp_path / "summary.json"),
                            ]
                            shards = []

                            def submit_shard(session, prepared, **kwargs):
                                assert kwargs["opt_in_v11"] is True
                                assert prepared.name == "wire-1.1/companies-00.zip"
                                shards.append(prepared)
                                return SimpleNamespace(action="mock", **vars(prepared))

                            m.setattr(cli, "_shard_uploader", lambda month: forbid)
                            m.setattr(cli, "submit_prepared_shard", submit_shard)
                            with pytest.raises(ValueError, match="authority unavailable"):
                                cli.main(shard_argv)
                            assert not shards
                            assert cli.main(shard_argv, custody_authority=authority) == 0
                            assert len(shards) == 1
                        m.setenv("GITHUB_RUN_ID", "100")
                        m.setenv("GITHUB_RUN_ATTEMPT", "1")
                        identity_error = "different execution attempt|override"
                        with pytest.raises(ValueError, match=identity_error):
                            cli.main(argv, custody_authority=authority)
                        assert len(submitted) == 1
        assert acquired == ["2026-07"]
        assert len(transformed) == 1
        assert len(mirror) == 37
        assert reads == sorted(mirror)
        assert checkpoint.exists()
        assert hashlib.sha256(descriptor.read_bytes()).hexdigest() == admitted["pending_sha256"]
        pending_attestation = json.loads(descriptor.read_bytes())["source_attestation"]
        assert pending_attestation["raw_upload_status"] == "pending"
        expected_confirmations = {"authorize-refused": 1, "authorize": 3, "authorize-v11": 4}
        assert len(confirmations) == expected_confirmations.get(mode, 2)
        return
    if mode in {"job", "job-readback-change"}:
        with httpx.Client(transport=httpx.MockTransport(handle), trust_env=False) as client:
            if mode == "job-readback-change":
                with pytest.raises(ValueError, match="pending descriptor changed"):
                    produce_and_observe(args, client=client, checkpoint=checkpoint, consume=consume)
            else:
                result = produce_and_observe(
                    args, client=client, checkpoint=checkpoint, consume=consume
                )
                assert result.pending_descriptor == descriptor.read_bytes()
                assert result.pins is transformed[0].pins
                assert sorted((p.name, p.size, p.sha256) for p in result.pins) == [
                    (p.name, p.size, p.sha256) for p in result.batch.objects
                ]
                assert result.batch.month == result.observation.month
                assert result.batch.total_size == sum(p.size for p in result.pins)
                assert not result.batch.publication_authorized
                assert not result.batch.future_writes_fenced
                assert result.observation.cohort_sha256 == transformed[0].identity
                pending_hash = hashlib.sha256(result.pending_descriptor).hexdigest()
                assert result.observation.descriptor_sha256 == pending_hash
        assert acquired == ["2026-07"]
        assert len(transformed) == 1
        assert len(mirror) == 37
        assert reads == sorted(mirror)
        assert checkpoint.exists()
        pending_attestation = json.loads(descriptor.read_bytes())["source_attestation"]
        assert pending_attestation["raw_upload_status"] == "pending"
        return
    cohort = cli.command_produce(args)
    assert cohort is not None and cohort is transformed[0]
    assert acquired == ["2026-07"]
    raw = descriptor.read_bytes()
    if mode == "wrong-binding":
        payload = json.loads(raw)
        payload["source_attestation"]["run_id"] = "wrong-run"
        descriptor.write_text(json.dumps(payload))
    with httpx.Client(transport=httpx.MockTransport(handle), trust_env=False) as client:

        def observe():
            return consume_and_observe_descriptor(client, cohort, descriptor, checkpoint, consume)

        if mode == "corrupt":
            with pytest.raises(RawReadbackError, match="body differs"):
                observe()
        elif mode == "wrong-binding":
            with pytest.raises(ValueError, match="matching pending"):
                observe()
        elif mode == "changed-descriptor":
            with pytest.raises(ValueError, match="changed during"):
                observe()
        elif mode == "partial":
            with pytest.raises(ValueError, match="did not receive pinned bytes"):
                observe()
        else:
            observed = observe()
            assert observed.cohort_sha256 == cohort.identity
            assert observed.descriptor_sha256 == hashlib.sha256(raw).hexdigest()
    assert checkpoint.exists() == (mode == "success")
    if mode == "wrong-binding":
        assert not mirror
    elif mode == "partial":
        assert len(mirror) == 36
    else:
        assert len(mirror) == 37
    assert reads == (sorted(mirror) if mode in {"success", "corrupt"} else [])
    if mode in {"success", "corrupt", "partial"}:
        assert descriptor.read_bytes() == raw
    elif mode == "changed-descriptor":
        assert descriptor.read_bytes() == raw + b"\n"
    payload = json.loads(raw)
    assert payload["source_attestation"]["raw_upload_status"] == "pending"
    with pytest.raises(ValueError, match="raw source upload did not complete"):
        cli._require_source_attestation("2026-07", out, payload)


@pytest.mark.parametrize("layout", ["nested", "alias", "descriptor", "inside_output"])
def test_invalid_cohort_layout_does_not_create_attempt(tmp_path, monkeypatch, layout):
    root = tmp_path / "raw"
    out = tmp_path / "out"
    descriptor = tmp_path / "descriptor.json"
    if layout == "nested":
        out = root / "out"
    elif layout == "alias":
        out = tmp_path / "other" / ".." / "raw" / "out"
    elif layout == "descriptor":
        descriptor = root / "descriptor.json"
    else:
        root = out / "raw"

    def forbid(*args, **kwargs):
        pytest.fail("invalid layout must stop before writing or acquisition")

    monkeypatch.setattr(cli, "_write_receipt", forbid)
    monkeypatch.setattr(cli.upstream, "discover_token", forbid)
    args = cli.build_parser().parse_args(
        [
            "produce",
            "--month",
            "2026-07",
            "--output-dir",
            str(out),
            "--descriptor",
            str(descriptor),
            "--raw-cohort-dir",
            str(root),
            "--skip-raw-upload",
        ]
    )
    with pytest.raises(ValueError, match="must be separate"):
        cli.command_produce(args)
    assert not root.exists()
