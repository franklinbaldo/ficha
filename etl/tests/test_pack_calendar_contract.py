"""Calendário na fronteira RFB -> wire; não modifica os dados de origem."""

import pytest

from ficha_etl.pack import company_root, row_to_company
from ficha_etl.proto.ficha.v1.company_pb2 import Company

FIELDS = (
    "data_situacao_cadastral",
    "data_situacao_especial",
    "data_inicio_atividade",
    "data_opcao_simples",
    "data_exclusao_simples",
    "data_opcao_mei",
    "data_exclusao_mei",
    "data_entrada_sociedade",
)


@pytest.mark.parametrize("root", ["70123456", "AA123456"])
@pytest.mark.parametrize("idx", range(len(FIELDS)))
@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("20260230", 0),
        ("19000229", 0),
        ("20000229", 20000229),
        ("00010101", 0),
        ("2026022²", 0),
        ("20261301", 0),
        ("20260001", 0),
        ("20260100", 0),
        ("2026-02-28", 20260228),
        (None, 0),
        ("00000000", 0),
        ("２０２６０２２８", 0),
    ],
)
def test_date_calendar_after_wire(root, idx, value, expected):
    values = [
        "20200101",
        "20200202",
        "20000229",
        "20200404",
        "20200505",
        "20200606",
        "20200707",
        "20200808",
    ]
    want = list(map(int, values))
    values[idx], want[idx] = value, expected
    est = dict(zip(FIELDS[:7], values[:7], strict=True))
    dv = 24 if root.isdigit() else 57
    est.update(cnpj_ordem="0001", cnpj_dv=str(dv))
    row = {
        "cnpj_base": root,
        "razao_social": "FIXTURE " + root,
        "qtd_estabelecimentos": 1,
        "estabelecimentos": [est],
        "socios": [{FIELDS[7]: values[7]}],
    }
    company = Company.FromString(row_to_company(row).SerializeToString())
    establishment = company.estabelecimentos[0]
    got = [getattr(establishment, field) for field in FIELDS[:7]]
    got.append(getattr(company.socios[0], FIELDS[7]))
    if got != want:
        pytest.fail(f"{root}/{FIELDS[idx]}={value!r}: {got} != {want}")
    if (
        company_root(company) != root
        or company.razao_social != row["razao_social"]
        or establishment.cnpj_ordem != 1
        or establishment.cnpj_dv != dv
    ):
        pytest.fail("date conversion changed company identity")
