import { validNumericCnpj, planAtomicRecord } from './atomic-record.mjs';

// CEP exato, separado da rota CNPJ/nome; nenhuma leitura no import.
export function normalizeCep(input) {
  const value = input.trim();
  return /^\d{5}-?\d{3}$/.test(value) ? value.replace('-', '') : null;
}

export async function queryByCep(db, cep) {
  if (normalizeCep(cep) !== cep) throw new Error('CEP inválido');
  const conn = await db.connect();
  let stmt;
  try {
    stmt = await conn.prepare(
      "SELECT cnpj, uf, municipio_codigo, logradouro_normalizado, numero, bairro, cep " +
      "FROM enderecos WHERE cep = ? " +
      "ORDER BY uf, municipio_codigo, logradouro_normalizado, numero, cnpj LIMIT 51"
    );
    const result = await stmt.query(cep);
    return result.toArray().map(row => row.toJSON());
  } finally {
    try { if (stmt) await stmt.close(); } finally { await conn.close(); }
  }
}

export function addressFile(dataset) {
  const file = dataset.files.enderecos;
  if (!file) throw new Error('A competência não declara o arquivo de endereços');
  if (typeof file.url !== 'string' || !/^https?:$/.test(new URL(file.url).protocol) ||
      !/^[a-f0-9]{64}$/.test(file.sha256 ?? '') ||
      !Number.isSafeInteger(file.size) || file.size < 1) {
    throw new Error('Metadados do arquivo de endereços inválidos');
  }
  return file;
}

export async function attachAddresses(db, file, duckdb) {
  if (!duckdb?.DuckDBDataProtocol?.HTTP) throw new Error('DuckDB HTTP protocol required');
  await db.registerFileURL('enderecos.parquet', file.url, duckdb.DuckDBDataProtocol.HTTP, false);
  const conn = await db.connect();
  try {
    await conn.query("CREATE OR REPLACE VIEW enderecos AS SELECT * FROM 'enderecos.parquet'");
  } finally { await conn.close(); }
}

export function mountCepSearch({
  documentRef,
  fetchDataset = async () => (await import('./dataset.mjs')).fetchCurrentDataset(),
  probeRange = async args => (await import('./dataset.mjs')).probeParquetRange(args),
  createEngine = async () => (await import('./duckdb-runtime.mjs')).createDuckDBEngine(),
  attach = attachAddresses,
  query = queryByCep,
} = {}) {
  const get = id => documentRef.getElementById(id);
  const form = get('cep-form'), input = get('cep-termo'), submit = get('cep-enviar'),
    status = get('cep-estado'), list = get('cep-lista');
  if (![form,input,submit,status,list].every(Boolean)) throw new Error('Formulário CEP incompleto');
  let active = false, version = 0;
  const setStatus = (message, kind = 'info') => {
    status.textContent = message; status.dataset.kind = kind;
  };
  input.addEventListener('input', () => {
    version++;
    list.replaceChildren();
    setStatus('CEP alterado. Pesquise novamente.');
  });
  async function onSubmit(event) {
    event.preventDefault();
    if (active) return;
    list.replaceChildren();
    const cep = normalizeCep(input.value);
    if (!cep) { setStatus('Informe um CEP de oito dígitos.', 'error'); return; }
    const request = version;
    const current = () => request === version && normalizeCep(input.value) === cep;
    let engine;
    active = true;
    submit.setAttribute('aria-disabled', 'true');
    setStatus('Preparando consulta de endereços…');
    try {
      const dataset = await fetchDataset();
      if (!current()) return;
      if (!dataset) throw new Error('Manifesto ausente');
      const file = addressFile(dataset);
      await probeRange({url: file.url, size: file.size});
      if (!current()) return;
      engine = await createEngine();
      if (!current()) return;
      await attach(engine.db, file, engine.duckdb);
      if (!current()) return;
      setStatus('Consultando endereços por CEP…');
      const rows = await query(engine.db, cep);
      if (!current()) return;
      for (const row of rows.slice(0, 50)) {
        const item = documentRef.createElement('li');
        const heading = documentRef.createElement('h3');
        heading.textContent = String(row.cnpj ?? 'CNPJ não informado');
        const detail = documentRef.createElement('p');
        detail.textContent = [row.logradouro_normalizado, row.numero, row.bairro, row.uf,
          row.municipio_codigo == null ? null : 'Município RFB ' + row.municipio_codigo,
          row.cep].filter(v => v != null && v !== '').join(' · ');
        const canonical = String(row.cnpj ?? '');
        if (validNumericCnpj(canonical)) {
          let available = true;
          try { planAtomicRecord({snapshots: [dataset]}, dataset.date, canonical); }
          catch { available = false; }
          const link = documentRef.createElement('a');
          link.href = available
            ? '/ficha/empresa/?cnpj=' + encodeURIComponent(canonical) +
              '&competencia=' + encodeURIComponent(dataset.date)
            : '/ficha/acervo/?competencia=' + encodeURIComponent(dataset.date);
          link.textContent = available ? 'Abrir ficha' : 'Consultar acervo (ficha sem índice compatível)';
          link.setAttribute('aria-label', available ? 'Abrir ficha do CNPJ ' + canonical :
            'Consultar acervo da competência ' + dataset.date +
            ' (ficha sem índice compatível para o CNPJ ' + canonical + ')');
          detail.append(' · ', link);
        }
        item.append(heading, detail);
        list.append(item);
      }
      setStatus('Competência ' + dataset.date + ': ' +
        (rows.length === 0 ? 'nenhum resultado encontrado para este CEP.' :
          rows.length > 50 ? 'primeiros 50 resultados; há outros registros.' :
          rows.length + (rows.length === 1 ? ' resultado encontrado.' : ' resultados encontrados.')));
    } catch (error) {
      if (current()) setStatus('Consulta de CEP indisponível: ' +
        (error?.message || 'erro desconhecido') + '. Isso não comprova ausência cadastral.', 'error');
    } finally {
      try { await engine?.db.terminate?.(); } catch { /* cleanup must not overwrite query outcome */ }
      active = false;
      submit.removeAttribute('aria-disabled');
    }
  }
  form.addEventListener('submit', onSubmit);
  return {onSubmit};
}
