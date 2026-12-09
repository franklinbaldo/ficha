"""Connect the existing synthetic monthly ETL output to the real local shard pack."""

import hashlib
import json
import zipfile

from ficha_etl import monthly_sharded as cli
from ficha_etl.proto.ficha.v1.company_pb2 import Company


def assert_dry_run_shard(out, payload, shard_dir, roots, orders, dvs):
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
