"""Connect the existing synthetic monthly ETL output to the real local shard pack."""

import hashlib
import json
import os
import shutil
import zipfile
from pathlib import Path

from ficha_etl import monthly_sharded as cli
from ficha_etl.proto.ficha.v1.company_pb2 import Company


def assert_dry_run_shard(out, payload, shard_dir, roots, orders, dvs, admission_mode="a"):
    pins = cli.materialization_inputs_from_descriptor(payload)
    assert len(pins) == 9
    for name, digest in pins.items():
        assert hashlib.sha1((out / name).read_bytes(), usedforsecurity=False).hexdigest() == digest

    with cli.ShardPackSession(
        "2026-07", cli.PUBLIC_COMPANIES_GEOMETRY, parquets_base=str(out)
    ) as session:
        prepared = cli.prepare_one_shard(session, "70", shard_dir, pinned_inputs=pins)
        planned = cli.plan_opt_in_v11_shard(session, prepared, pinned_inputs=pins)

    assert prepared.path == planned.path == shard_dir / "companies-70.zip"
    assert planned.name == "wire-1.1/companies-70.zip"
    assert planned.prefix == "70"
    body = planned.path.read_bytes()
    assert planned.size == prepared.size == len(body)
    assert planned.sha1 == prepared.sha1 == hashlib.sha1(body, usedforsecurity=False).hexdigest()
    assert planned.materialization_id == prepared.materialization_id
    assert not (shard_dir / "wire-1.1").exists()

    with zipfile.ZipFile(planned.path) as archive:
        assert archive.testzip() is None
        names = archive.namelist()
        assert len(names) == len(set(names))
        members = sorted(
            name for name in names if name.endswith(".pb") and not name.startswith("_")
        )
        assert members == ["70/123/456.pb", "AA/123/456.pb"]
        meta = json.loads(archive.read("_meta.json"))
        assert meta["schema_version"] == "1.1.0"
        assert meta["snapshot_month"] == "2026-07"
        assert meta["count"] == 2
        assert meta["materialization"]["id"] == planned.materialization_id
        for i, name in enumerate(members):
            root = roots[i]
            company = Company.FromString(archive.read(name))
            assert (company.cnpj_base_text or f"{company.cnpj_base:08d}") == root
            assert company.razao_social == f"EMPRESA {root}"
            assert company.snapshot_yyyymm == 202607
            assert company.qtd_estabelecimentos == 5
            assert company.qtd_estabelecimentos_ativos == 4
            actual = [
                (
                    est.cnpj_ordem_text or f"{est.cnpj_ordem:04d}",
                    f"{est.cnpj_dv:02d}",
                    est.nome_fantasia,
                    est.tipo,
                    est.situacao_cadastral,
                    est.opcao_simples,
                )
                for est in company.estabelecimentos
            ]
            expected = [
                (
                    order,
                    dv,
                    f"FANTASIA {root}-{order}",
                    1 if j == 0 else 2,
                    8 if j == 4 else 2,
                    i == 0,
                )
                for j, (order, dv) in enumerate(zip(orders, dvs[i], strict=True))
            ]
            assert sorted(actual) == sorted(expected)
            assert len(company.socios) == 1
            partner = company.socios[0]
            assert partner.tipo == 1
            assert partner.nome_socio_razao_social == f"EMPRESA {roots[1 - i]}"
            partner_id = partner.cnpj_socio_text or f"{partner.cnpj_socio:014d}"
            assert partner_id == roots[1 - i] + "0001" + dvs[1 - i][0]

    export_g634_wire(planned, out / "lookups.json", payload["files"]["lookups"], admission_mode)


MEMBERS = ("70/123/456.pb", "AA/123/456.pb")


def _pin(body, algorithm):
    return {
        "size": len(body),
        algorithm: hashlib.new(algorithm, body, usedforsecurity=False).hexdigest(),
    }


def export_g634_wire(planned, lookup_path, lookup_pin, admission_mode):
    root = os.environ.get("FICHA_G634_EXPORT")
    if not root:
        return
    if admission_mode not in ("a", "b"):
        raise ValueError("invalid G634 admission mode")
    dest = Path(root) / admission_mode
    dest.mkdir()  # exclusive; never overwrite another execution
    try:
        zip_pin = {"size": planned.size, "sha1": planned.sha1}
        lookup_pin = {"size": lookup_pin["size"], "sha256": lookup_pin["sha256"]}
        zip_path = dest / "companies-70.zip"
        shutil.copyfile(planned.path, zip_path)
        shutil.copyfile(lookup_path, dest / "lookups.json")
        if _pin(zip_path.read_bytes(), "sha1") != zip_pin:
            raise ValueError("G634 ZIP differs from producer pin")
        if _pin((dest / "lookups.json").read_bytes(), "sha256") != lookup_pin:
            raise ValueError("G634 lookup differs from producer pin")
        member_pins = {}
        with zipfile.ZipFile(zip_path) as archive:
            for name in MEMBERS:
                body = archive.read(name)
                if not body:
                    raise ValueError("empty G634 member")
                target = dest / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(body)
                member_pins[name] = _pin(body, "sha256")
        receipt = {"zip": zip_pin, "lookup": lookup_pin, "members": member_pins}
        (dest / "pins.json").write_text(json.dumps(receipt), encoding="utf-8")
    except BaseException:
        shutil.rmtree(dest)
        raise
