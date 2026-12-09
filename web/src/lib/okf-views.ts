import type * as duckdb from '@duckdb/duckdb-wasm';
import { DataType } from 'apache-arrow';
import { okfConvenienceViews } from '../generated/ficha-okf.views';
import { EstabelecimentoSchema } from '../schemas/v1/estabelecimento';
import { RaizSchema } from '../schemas/v1/raiz';
import { SocioSchema } from '../schemas/v1/socio';

// The legacy preview consumes public v1 rows, not OKF document metadata.
// Keep the existing strict projection boundary (extra columns are an error).
const publicV1ViewRows = {
  Cnpj: EstabelecimentoSchema.strict(),
  Raiz: RaizSchema.strict(),
  Socio: SocioSchema.strict(),
} as const;

export function getOkfConvenienceView(name: string) {
  const view = okfConvenienceViews.find((item) => item.name === name);
  if (!view) throw new Error(`Unknown OKF convenience view: ${name}`);
  return view;
}

// Arrow StructRow.toJSON() is shallow: LIST values are still Vectors.
// Use the field's type tag rather than instanceof: DuckDB-WASM can bundle
// a different version of Arrow from the one imported by this module.
export function materializeOkfPreviewRow(
  row: Record<string, unknown>,
  fields: readonly { name: string; type: unknown }[]
): Record<string, unknown> {
  const materialized = { ...row };
  for (const field of fields) {
    const value = row[field.name];
    if (
      DataType.isList(field.type) &&
      value !== null &&
      typeof value === 'object' &&
      !Array.isArray(value) &&
      Symbol.iterator in value &&
      typeof value[Symbol.iterator] === 'function'
    ) {
      materialized[field.name] = Array.from(value as Iterable<unknown>);
    }
  }
  return materialized;
}

export function validateOkfConvenienceViewRows(name: string, rows: readonly unknown[]) {
  const view = getOkfConvenienceView(name);
  const schema = publicV1ViewRows[view.output];
  if (!schema) throw new Error(`Unknown public v1 view row type: ${view.output}`);
  return rows.map((row, index) => {
    const parsed = schema.safeParse(row);
    if (!parsed.success) {
      const detail = parsed.error.issues
        .slice(0, 3)
        .map((issue) => `${issue.path.join('.') || '<row>'}: ${issue.message}`)
        .join('; ');
      throw new Error(`OKF view ${name} returned invalid ${view.output} row ${index}: ${detail}`);
    }
    return parsed.data;
  });
}

export async function queryOkfConvenienceView(db: duckdb.AsyncDuckDB, name: string) {
  const view = getOkfConvenienceView(name);
  const conn = await db.connect();
  try {
    return await conn.query(view.sql);
  } finally {
    await conn.close();
  }
}

export async function previewOkfConvenienceView(
  db: duckdb.AsyncDuckDB,
  name: string,
  limit = 5
) {
  if (!Number.isInteger(limit) || limit < 1 || limit > 50) {
    throw new Error('OKF view preview limit must be an integer between 1 and 50');
  }
  const view = getOkfConvenienceView(name);
  const conn = await db.connect();
  try {
    // A view OKF representa a relação completa; a superfície pública só pede
    // uma amostra limitada para não materializar milhões de linhas no browser.
    return await conn.query(`SELECT * FROM (${view.sql}) AS okf_view_preview LIMIT ${limit}`);
  } finally {
    await conn.close();
  }
}

export { okfConvenienceViews };
