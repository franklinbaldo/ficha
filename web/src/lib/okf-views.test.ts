import { describe, expect, it, vi } from 'vitest';
import { Field, List, Utf8, vectorFromArray } from 'apache-arrow';
import { EstabelecimentoSchema as PublicV1CnpjSchema } from '../schemas/v1/estabelecimento';
import { RaizSchema as PublicV1RaizSchema } from '../schemas/v1/raiz';
import { benchmarkOkfConvenienceView } from './okf-benchmark';
import { okfParquetRowSchemas } from './okf-row-schemas';
import { SocioSchema as PublicV1SocioSchema } from '../schemas/v1/socio';
import {
  getOkfConvenienceView,
  materializeOkfPreviewRow,
  okfConvenienceViews,
  validateOkfConvenienceViewRows,
} from './okf-views';

const socioRow = {
  cnpj_base: '11111111',
  tipo: '1',
  tipo_descricao: 'PJ',
  nome_socio_razao_social: 'OUTRA EMPRESA SA',
  cpf_mascarado: null,
  cnpj_socio: '44444444000100',
  qualificacao_codigo: '49',
  qualificacao_descricao: 'Socio',
  data_entrada_sociedade: '2020-01-01',
  pais_codigo: '105',
  pais_nome: 'Brasil',
  representante_legal_cpf: null,
  representante_legal_nome: null,
  representante_legal_qualificacao_codigo: null,
  representante_legal_qualificacao_descricao: '',
  faixa_etaria: '0',
};


/**
 * Two complete, synthetic public-v1 rows. Keep the column sets explicit rather
 * than deriving them from the generated OKF shape under test.
 */
const cnpjWholeRow = {
  cnpj: '11111111000100',
  cnpj_base: '11111111',
  cnpj_ordem: '0001',
  cnpj_dv: '00',
  identificador_matriz_filial: '1',
  razao_social: 'EMPRESA EXEMPLO',
  razao_social_normalizada: 'EMPRESA EXEMPLO',
  natureza_juridica_codigo: '2062',
  natureza_juridica_descricao: 'Sociedade empresaria',
  qualificacao_responsavel_codigo: '49',
  qualificacao_responsavel_descricao: 'Socio',
  capital_social: 1000,
  porte_empresa: '01',
  ente_federativo_responsavel: '',
  nome_fantasia: 'EXEMPLO',
  situacao_cadastral: '02',
  situacao_cadastral_descricao: 'Ativa',
  data_situacao_cadastral: '2020-01-01',
  motivo_situacao_cadastral_codigo: '00',
  motivo_situacao_cadastral_descricao: '',
  data_inicio_atividade: '2020-01-01',
  cnae_principal_codigo: '6201501',
  cnae_principal_descricao: 'Exemplo',
  cnae_secundario_codigos: [],
  cnae_secundario_descricoes: [],
  tipo_logradouro: 'RUA',
  logradouro: 'EXEMPLO',
  numero: '1',
  complemento: '',
  bairro: 'CENTRO',
  cep: '00000000',
  uf: 'RO',
  municipio_codigo: '0000',
  municipio_nome: 'EXEMPLO',
  pais_codigo: '105',
  pais_nome: 'Brasil',
  nome_cidade_exterior: '',
  ddd_1: '',
  telefone_1: '',
  ddd_2: '',
  telefone_2: '',
  ddd_fax: '',
  fax: '',
  correio_eletronico: '',
  situacao_especial: '',
  data_situacao_especial: '',
  opcao_simples: false,
  data_opcao_simples: '',
  data_exclusao_simples: '',
  opcao_mei: false,
  data_opcao_mei: '',
  data_exclusao_mei: '',
};

const raizWholeRow = {
  cnpj_base: '11111111',
  razao_social: 'EMPRESA EXEMPLO',
  razao_social_normalizada: 'EMPRESA EXEMPLO',
  natureza_juridica_codigo: '2062',
  natureza_juridica_descricao: 'Sociedade empresaria',
  capital_social: 1000,
  porte_empresa: '01',
  ente_federativo_responsavel: '',
  qtd_estabelecimentos: 1,
  qtd_estabelecimentos_ativos: 1,
  ufs_atuacao: ['RO'],
  cnaes_principais_distintos: ['6201501'],
  data_inicio_atividade_matriz: '2020-01-01',
  uf_matriz: 'RO',
  municipio_matriz_codigo: '0000',
  municipio_matriz_nome: 'EXEMPLO',
  cnae_principal_matriz_codigo: '6201501',
  cnae_principal_matriz_descricao: 'Exemplo',
};

describe('OKF convenience views', () => {
  it('exposes generated views by name', () => {
    expect(okfConvenienceViews.map((view) => view.name)).toEqual([
      'empresas_ativas',
      'socios_de_raizes_ativas',
    ]);
    expect(getOkfConvenienceView('empresas_ativas').inputs).toEqual(['Cnpj']);
  });

  it('keeps the relational view explicit about both input types', () => {
    const view = getOkfConvenienceView('socios_de_raizes_ativas');
    expect(view.inputs).toEqual(['Socio', 'Raiz']);
    expect(view.output).toBe('Socio');
    expect(view.sql).toContain('JOIN raizes');
  });

  it('validates physical rows with the strict public-v1 output schema', () => {
    expect(validateOkfConvenienceViewRows('socios_de_raizes_ativas', [socioRow])).toEqual([
      socioRow,
    ]);
  });

  it('accepts a public-v1 PF row with no partner CNPJ', () => {
    // A PF row may legitimately have no CNPJ for the partner.
    // The generated OKF schema is deliberately not equivalent to public v1.
    const publicV1Row = {
      ...socioRow,
      tipo: '2',
      tipo_descricao: 'PF',
      cpf_mascarado: '***.123.***-**',
      cnpj_socio: null,
    };

    expect(PublicV1SocioSchema.safeParse(publicV1Row).success).toBe(true);
    expect(okfParquetRowSchemas.Socio.safeParse(publicV1Row).success).toBe(false);
    expect(validateOkfConvenienceViewRows('socios_de_raizes_ativas', [publicV1Row])).toEqual([
      publicV1Row,
    ]);
  });

  it('rejects three invalid Socio public-v1 enum values at the view boundary', () => {
    // The generated shape uses unrestricted z.string() for these public enums.
    // Keep this as evidence of incompatibility, not as an accepted wire contract.
    const invalidPublicCodes = [
      { tipo: '9' },
      { tipo_descricao: 'desconhecido' },
      { faixa_etaria: '10' },
    ];
    for (const changed of invalidPublicCodes) {
      const row = { ...socioRow, ...changed };
      expect(PublicV1SocioSchema.safeParse(row).success).toBe(false);
      expect(okfParquetRowSchemas.Socio.safeParse(row).success).toBe(true);
      expect(() => validateOkfConvenienceViewRows('socios_de_raizes_ativas', [row]))
        .toThrow(/invalid Socio row 0/);
    }
  });

  it('documents Cnpj and Raiz public-v1 nullable fields rejected by generated OKF rows', () => {
    // Check field validators, not complete Parquet rows or live snapshots.
    expect(PublicV1CnpjSchema.shape.nome_fantasia.safeParse(null).success).toBe(true);
    expect(okfParquetRowSchemas.Cnpj.shape.nome_fantasia.safeParse(null).success).toBe(false);
    expect(PublicV1RaizSchema.shape.ente_federativo_responsavel.safeParse(null).success).toBe(
      true
    );
    expect(
      okfParquetRowSchemas.Raiz.shape.ente_federativo_responsavel.safeParse(null).success
    ).toBe(false);
  });

  it('documents generated OKF enum widening in Cnpj and Raiz field validators', () => {
    // Together with the Socio row test above, these cover all seven known enums.
    const invalidValues = [
      [
        PublicV1CnpjSchema.shape.identificador_matriz_filial,
        okfParquetRowSchemas.Cnpj.shape.identificador_matriz_filial,
        '9',
      ],
      [
        PublicV1CnpjSchema.shape.porte_empresa,
        okfParquetRowSchemas.Cnpj.shape.porte_empresa,
        '99',
      ],
      [
        PublicV1CnpjSchema.shape.situacao_cadastral,
        okfParquetRowSchemas.Cnpj.shape.situacao_cadastral,
        '99',
      ],
      [
        PublicV1RaizSchema.shape.porte_empresa,
        okfParquetRowSchemas.Raiz.shape.porte_empresa,
        '99',
      ],
    ] as const;
    for (const [publicField, generatedField, value] of invalidValues) {
      expect(publicField.safeParse(value).success).toBe(false);
      expect(generatedField.safeParse(value).success).toBe(true);
    }
  });


  it('uses independently enumerated complete synthetic Cnpj/Raiz rows as controls', () => {
    expect(PublicV1CnpjSchema.safeParse(cnpjWholeRow).success).toBe(true);
    expect(okfParquetRowSchemas.Cnpj.safeParse(cnpjWholeRow).success).toBe(true);
    expect(PublicV1RaizSchema.safeParse(raizWholeRow).success).toBe(true);
    expect(okfParquetRowSchemas.Raiz.safeParse(raizWholeRow).success).toBe(true);
  });

  it('accepts public-v1 nullable Cnpj fields and rejects widened enums', () => {
    const nullName = { ...cnpjWholeRow, nome_fantasia: null };
    expect(PublicV1CnpjSchema.safeParse(nullName).success).toBe(true);
    expect(validateOkfConvenienceViewRows('empresas_ativas', [nullName])).toEqual([nullName]);

    const invalidPorte = { ...cnpjWholeRow, porte_empresa: '99' };
    expect(PublicV1CnpjSchema.safeParse(invalidPorte).success).toBe(false);
    expect(() => validateOkfConvenienceViewRows('empresas_ativas', [invalidPorte]))
      .toThrow(/invalid Cnpj row 0: porte_empresa/);
  });

  it('records mixed-row preview failures without claiming live Parquet evidence', () => {
    // Validate every returned row against public v1, not the source relations.
    const nullableSecondRow = { ...cnpjWholeRow, nome_fantasia: null };
    expect(PublicV1CnpjSchema.safeParse(nullableSecondRow).success).toBe(true);
    expect(validateOkfConvenienceViewRows('empresas_ativas', [cnpjWholeRow, nullableSecondRow]))
      .toEqual([cnpjWholeRow, nullableSecondRow]);

    const enumSecondRow = { ...cnpjWholeRow, porte_empresa: '99' };
    expect(PublicV1CnpjSchema.safeParse(enumSecondRow).success).toBe(false);
    expect(() =>
      validateOkfConvenienceViewRows('empresas_ativas', [cnpjWholeRow, enumSecondRow])
    ).toThrow(/invalid Cnpj row 1: porte_empresa/);

    const nullableSocio = { ...socioRow, cnpj_socio: null, tipo: '2', tipo_descricao: 'PF' };
    expect(PublicV1SocioSchema.safeParse(nullableSocio).success).toBe(true);
    expect(validateOkfConvenienceViewRows('socios_de_raizes_ativas', [socioRow, nullableSocio]))
      .toEqual([socioRow, nullableSocio]);
  });

  it('demonstrates the Cnpj/Raiz null mismatch on complete rows', () => {
    const cnpjWithNull = { ...cnpjWholeRow, nome_fantasia: null };
    expect(PublicV1CnpjSchema.safeParse(cnpjWithNull).success).toBe(true);
    expect(okfParquetRowSchemas.Cnpj.safeParse(cnpjWithNull).success).toBe(false);

    const raizWithNull = { ...raizWholeRow, ente_federativo_responsavel: null };
    expect(PublicV1RaizSchema.safeParse(raizWithNull).success).toBe(true);
    expect(okfParquetRowSchemas.Raiz.safeParse(raizWithNull).success).toBe(false);
  });

  it('witnesses all 28 public-v1 nullable gaps on complete synthetic rows', () => {
    // Intentionally independent, literal witnesses: do not derive this list
    // from either Zod shape or the generator that this test checks.
    const cnpjGaps = [
      'ente_federativo_responsavel', 'nome_fantasia', 'tipo_logradouro',
      'logradouro', 'numero', 'complemento', 'bairro', 'cep',
      'pais_codigo', 'pais_nome', 'nome_cidade_exterior', 'ddd_1',
      'telefone_1', 'ddd_2', 'telefone_2', 'ddd_fax', 'fax',
      'correio_eletronico', 'situacao_especial', 'opcao_simples',
      'data_opcao_simples', 'opcao_mei',
    ] as const;
    const raizGaps = ['ente_federativo_responsavel'] as const;
    const socioGaps = [
      'cnpj_socio', 'pais_codigo', 'pais_nome',
      'representante_legal_qualificacao_descricao', 'faixa_etaria',
    ] as const;

    expect([cnpjGaps.length, raizGaps.length, socioGaps.length]).toEqual([22, 1, 5]);
    for (const field of cnpjGaps) {
      const row = { ...cnpjWholeRow, [field]: null };
      expect(PublicV1CnpjSchema.safeParse(row).success, `public Cnpj.${field}`).toBe(true);
      expect(okfParquetRowSchemas.Cnpj.safeParse(row).success, `OKF Cnpj.${field}`).toBe(false);
      expect(validateOkfConvenienceViewRows('empresas_ativas', [row])).toEqual([row]);
    }
    for (const field of raizGaps) {
      const row = { ...raizWholeRow, [field]: null };
      expect(PublicV1RaizSchema.safeParse(row).success, `public Raiz.${field}`).toBe(true);
      expect(okfParquetRowSchemas.Raiz.safeParse(row).success, `OKF Raiz.${field}`).toBe(false);
    }
    for (const field of socioGaps) {
      const row = { ...socioRow, [field]: null };
      expect(PublicV1SocioSchema.safeParse(row).success, `public Socio.${field}`).toBe(true);
      expect(okfParquetRowSchemas.Socio.safeParse(row).success, `OKF Socio.${field}`).toBe(false);
      expect(validateOkfConvenienceViewRows('socios_de_raizes_ativas', [row])).toEqual([row]);
    }
  });

  it('demonstrates four widened Cnpj/Raiz enum domains on complete rows', () => {
    const cnpjInvalidEnums = [
      { identificador_matriz_filial: '9' },
      { porte_empresa: '99' },
      { situacao_cadastral: '99' },
    ];
    for (const changed of cnpjInvalidEnums) {
      const row = { ...cnpjWholeRow, ...changed };
      expect(PublicV1CnpjSchema.safeParse(row).success).toBe(false);
      expect(okfParquetRowSchemas.Cnpj.safeParse(row).success).toBe(true);
      expect(() => validateOkfConvenienceViewRows('empresas_ativas', [row]))
        .toThrow(/invalid Cnpj row 0/);
    }

    const raizWithInvalidPorte = { ...raizWholeRow, porte_empresa: '99' };
    expect(PublicV1RaizSchema.safeParse(raizWithInvalidPorte).success).toBe(false);
    expect(okfParquetRowSchemas.Raiz.safeParse(raizWithInvalidPorte).success).toBe(true);
  });

  it('distinguishes public-v1 unknown-field stripping from strict OKF view rows', () => {
    const rowWithExtra = { ...socioRow, future_column: 'new' };
    const parsed = PublicV1SocioSchema.safeParse(rowWithExtra);
    expect(parsed.success).toBe(true);
    if (parsed.success) expect(parsed.data).not.toHaveProperty('future_column');
    expect(() =>
      validateOkfConvenienceViewRows('socios_de_raizes_ativas', [rowWithExtra])
    ).toThrow(/returned invalid Socio row/);
  });

  it('separates absent required columns from unknown future columns for every v1 row type', () => {
    // A nullable field is still required in the wire shape: omitted != null.
    // Conversely, public v1 strips unknown keys, while generated OKF rejects them.
    const cases = [
      { name: 'Cnpj', row: cnpjWholeRow, required: 'nome_fantasia',
        publicSchema: PublicV1CnpjSchema, generatedSchema: okfParquetRowSchemas.Cnpj },
      { name: 'Raiz', row: raizWholeRow, required: 'ente_federativo_responsavel',
        publicSchema: PublicV1RaizSchema, generatedSchema: okfParquetRowSchemas.Raiz },
      { name: 'Socio', row: socioRow, required: 'cnpj_socio',
        publicSchema: PublicV1SocioSchema, generatedSchema: okfParquetRowSchemas.Socio },
    ] as const;

    for (const { name, row, required, publicSchema, generatedSchema } of cases) {
      expect(publicSchema.safeParse(row).success, `v1 ${name} baseline`).toBe(true);
      expect(generatedSchema.safeParse(row).success, `OKF ${name} baseline`).toBe(true);

      const omitted = { ...row } as Record<string, unknown>;
      delete omitted[required];
      expect(publicSchema.safeParse(omitted).success, `v1 ${name} missing ${required}`).toBe(false);
      expect(generatedSchema.safeParse(omitted).success, `OKF ${name} missing ${required}`).toBe(false);

      const future = { ...row, future_column: 'synthetic' };
      const parsed = publicSchema.safeParse(future);
      expect(parsed.success, `v1 ${name} extra column`).toBe(true);
      if (parsed.success) expect(parsed.data).not.toHaveProperty('future_column');
      expect(generatedSchema.safeParse(future).success, `OKF ${name} extra column`).toBe(false);
    }
  });

  it('fails closed when a view returns a row outside its declared output shape', () => {
    expect(() => validateOkfConvenienceViewRows('socios_de_raizes_ativas', [{}])).toThrow(
      /returned invalid Socio row/
    );
  });

  it('rejects omitted nullable columns at both actual view boundaries', () => {
    const { nome_fantasia: _name, ...missingName } = cnpjWholeRow;
    const { cnpj_socio: _partner, ...missingPartner } = socioRow;
    expect(() => validateOkfConvenienceViewRows('empresas_ativas', [missingName]))
      .toThrow(/nome_fantasia/);
    expect(() => validateOkfConvenienceViewRows('socios_de_raizes_ativas', [missingPartner]))
      .toThrow(/cnpj_socio/);
  });

  it('fails closed when a view adds an undeclared column', () => {
    expect(() =>
      validateOkfConvenienceViewRows('socios_de_raizes_ativas', [
        { ...socioRow, extra_column: 'unexpected' },
      ])
    ).toThrow(/returned invalid Socio row/);
  });

  it('does not mistake valid output shapes for proof of SQL selection or parent lineage', () => {
    // The real SELECT filters active establishments. A shape-only validator
    // cannot establish that its caller actually executed that SELECT.
    const inactiveCnpj = { ...cnpjWholeRow, situacao_cadastral: '08' };
    expect(PublicV1CnpjSchema.safeParse(inactiveCnpj).success).toBe(true);
    expect(getOkfConvenienceView('empresas_ativas').sql).toContain(
      "WHERE situacao_cadastral = '02'"
    );
    expect(validateOkfConvenienceViewRows('empresas_ativas', [inactiveCnpj])).toEqual([
      inactiveCnpj,
    ]);

    // The second view joins Socio against Raiz, but validation receives only
    // Socio output. No Raiz fixture or JOIN is executed in this test.
    const unattestedSocio = { ...socioRow, cnpj_base: '99999999' };
    const relationalView = getOkfConvenienceView('socios_de_raizes_ativas');
    expect(relationalView.inputs).toEqual(['Socio', 'Raiz']);
    expect(relationalView.sql).toContain('JOIN raizes AS r USING (cnpj_base)');
    expect(relationalView.sql).toContain('r.qtd_estabelecimentos_ativos > 0');
    expect(PublicV1SocioSchema.safeParse(unattestedSocio).success).toBe(true);
    expect(
      validateOkfConvenienceViewRows('socios_de_raizes_ativas', [unattestedSocio])
    ).toEqual([unattestedSocio]);
  });

  it('materializes Arrow LIST values before strict public-v1 preview validation', () => {
    const list = new List(new Field('item', new Utf8(), true));
    const codes = vectorFromArray([['6201501'], []], list);
    const descriptions = vectorFromArray([['Exemplo'], []], list);
    const fields = [
      new Field('cnae_secundario_codigos', list),
      new Field('cnae_secundario_descricoes', list),
    ];
    for (const index of [0, 1]) {
      const row = {
        ...cnpjWholeRow,
        cnae_secundario_codigos: codes.get(index),
        cnae_secundario_descricoes: descriptions.get(index),
      };
      expect(Array.isArray(row.cnae_secundario_codigos)).toBe(false);
      expect(() => validateOkfConvenienceViewRows('empresas_ativas', [row]))
        .toThrow(/cnae_secundario_codigos/);
      const materialized = materializeOkfPreviewRow(row, fields);
      expect(validateOkfConvenienceViewRows('empresas_ativas', [materialized])).toEqual([{
        ...cnpjWholeRow,
        cnae_secundario_codigos: index === 0 ? ['6201501'] : [],
        cnae_secundario_descricoes: index === 0 ? ['Exemplo'] : [],
      }]);
      expect(Array.isArray(row.cnae_secundario_codigos)).toBe(false);
    }
  });

  it('keeps invalid LIST elements, nulls, missing and extra columns invalid', () => {
    const list = new List(new Field('item', new Utf8(), true));
    const fields = [new Field('cnae_secundario_codigos', list)];
    const invalid = vectorFromArray([[null]], list).get(0);
    const { cnae_secundario_codigos: _codes, ...missing } = cnpjWholeRow;
    for (const row of [
      { ...cnpjWholeRow, cnae_secundario_codigos: invalid },
      { ...cnpjWholeRow, cnae_secundario_codigos: null },
      { ...cnpjWholeRow, cnae_secundario_codigos: '6201501' },
      missing,
      { ...cnpjWholeRow, unexpected_column: 'extra' },
    ]) {
      expect(() => validateOkfConvenienceViewRows('empresas_ativas', [
        materializeOkfPreviewRow(row, fields),
      ])).toThrow(/returned invalid Cnpj row/);
    }
    expect(materializeOkfPreviewRow(cnpjWholeRow, fields)).toEqual(cnpjWholeRow);
  });

  it('benchmarks all three samples with Arrow LIST values and preserves strict rejection', async () => {
    const list = new List(new Field('item', new Utf8(), true));
    const codes = vectorFromArray([['6201501'], [], [null]], list);
    const descriptions = vectorFromArray([['Exemplo'], [], ['Exemplo']], list);
    const fields = [
      new Field('cnae_secundario_codigos', list),
      new Field('cnae_secundario_descricoes', list),
    ];
    const table = (index: number) => ({
      schema: { fields },
      toArray: () => [{
        toJSON: () => ({
          ...cnpjWholeRow,
          cnae_secundario_codigos: codes.get(index),
          cnae_secundario_descricoes: descriptions.get(index),
        }),
      }],
    });
    const query = vi.fn()
      .mockResolvedValueOnce(table(0))
      .mockResolvedValueOnce(table(1))
      .mockResolvedValueOnce(table(0));
    const close = vi.fn().mockResolvedValue(undefined);
    const db = {
      connect: vi.fn().mockResolvedValue({ query, close }),
    } as unknown as Parameters<typeof benchmarkOkfConvenienceView>[0];
    const result = await benchmarkOkfConvenienceView(db, 'empresas_ativas', 3);
    expect(result.samplesMs).toHaveLength(3);
    expect(query).toHaveBeenCalledTimes(3);
    expect(close).toHaveBeenCalledTimes(3);

    query.mockResolvedValueOnce(table(2));
    await expect(benchmarkOkfConvenienceView(db, 'empresas_ativas', 3))
      .rejects.toThrow(/cnae_secundario_codigos/);
    expect(query).toHaveBeenCalledTimes(4);
    expect(close).toHaveBeenCalledTimes(4);
  });

  it('fails closed for unknown view names', () => {
    expect(() => getOkfConvenienceView('nao_existe')).toThrow(/Unknown OKF convenience view/);
  });
});
