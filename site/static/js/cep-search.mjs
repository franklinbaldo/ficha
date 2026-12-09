import { validNumericCnpj, planAtomicRecord } from './atomic-record.mjs';
import { planStreet } from './street-plan.mjs';

// Um único motor de endereços por documento, inclusive durante cleanup.
const addressLocks = new WeakMap();

// CEP exato, separado da rota CNPJ/nome; nenhuma leitura no import.
export function normalizeCep(input) {
  const value = input.trim();
  return /^\d{5}-?\d{3}$/.test(value) ? value.replace('-', '') : null;
}

export async function queryByCep(db, cep, cleanupTimeoutMs = 1000) {
  if (normalizeCep(cep) !== cep) throw new Error('CEP inválido');
  return queryAddresses(db, {sql: "SELECT cnpj, uf, municipio_codigo, logradouro_normalizado, numero, bairro, cep FROM enderecos WHERE cep = ? ORDER BY uf, municipio_codigo, logradouro_normalizado, numero, cnpj LIMIT 51", params: [cep]}, cleanupTimeoutMs);
}
export async function queryAddresses(db, {sql, params}, cleanupTimeoutMs = 1000) {
  const conn = await db.connect();
  let stmt, failed = false;
  try {
    stmt = await conn.prepare(sql);
    const result = await stmt.query(...params);
    return result.toArray().map(row => row.toJSON());
  } catch (error) {
    failed = true;
    throw error;
  } finally {
    await closeAddressResources(failed, cleanupTimeoutMs, stmt, conn);
  }
}

// Only bound cleanup; the caller disposes the engine after each address search.
async function closeAddressResources(operationFailed, timeoutMs, ...resources) {
  let cleanupFailed = false, firstError;
  for (const resource of resources) {
    if (!resource) continue;
    let timer;
    try {
      await Promise.race([
        Promise.resolve().then(() => resource.close()),
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error('DuckDB: tempo limite ao fechar recurso de endereços')), timeoutMs);
        }),
      ]);
    } catch (error) {
      if (!cleanupFailed) { cleanupFailed = true; firstError = error; }
    } finally { clearTimeout(timer); }
  }
  if (!operationFailed && cleanupFailed) throw firstError;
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

export async function attachAddresses(db, file, duckdb, cleanupTimeoutMs = 1000) {
  if (!duckdb?.DuckDBDataProtocol?.HTTP) throw new Error('DuckDB HTTP protocol required');
  await db.registerFileURL('enderecos.parquet', file.url, duckdb.DuckDBDataProtocol.HTTP, false);
  const conn = await db.connect();
  let failed = false;
  try {
    await conn.query("CREATE OR REPLACE VIEW enderecos AS SELECT * FROM 'enderecos.parquet'");
  } catch (error) {
    failed = true;
    throw error;
  } finally { await closeAddressResources(failed, cleanupTimeoutMs, conn); }
}

export function mountCepSearch({
  documentRef,
  fetchDataset = async () => (await import('./dataset.mjs')).fetchCurrentDataset(),
  probeRange = async args => (await import('./dataset.mjs')).probeParquetRange(args),
  createEngine = async () => (await import('./duckdb-runtime.mjs')).createDuckDBEngine(),
  attach = attachAddresses,
  query = queryByCep,
  street = false,
} = {}) {
  const get = id => documentRef.getElementById(id);
  const prefix = street ? 'logradouro' : 'cep';
  const form = get(prefix+'-form'), input = get(prefix+'-termo'), submit = get(prefix+'-enviar'),
    status = get(prefix+'-estado'), list = get(prefix+'-lista');
  const filters = street ? ['uf','municipio','modo'].map(id => get(prefix+'-'+id)) : [];
  if (![form,input,submit,status,list,...filters].every(Boolean)) throw new Error('Formulário de endereço incompleto');
  const read = () => street ? planStreet({term:input.value,uf:filters[0].value,municipality:filters[1].value,mode:filters[2].value}) : normalizeCep(input.value);
  const signature = () => JSON.stringify([input.value,...filters.map(el=>el.value)]);
  const criterion = street ? 'logradouro' : 'CEP';
  let active = null, queued = null, version = 0;
  const setStatus = (message, kind = 'info') => {
    status.textContent = message; status.dataset.kind = kind;
  };
  let invalidField = null, previousDescription = null;
  const clearInvalid = () => {
    if (!invalidField) return;
    invalidField.removeAttribute('aria-invalid');
    if (previousDescription === null) invalidField.removeAttribute('aria-describedby');
    else invalidField.setAttribute('aria-describedby', previousDescription);
    invalidField = null;
    previousDescription = null;
  };
  const reportInvalid = (field, message) => {
    if (field) {
      invalidField = field;
      previousDescription = field.getAttribute?.('aria-describedby') ?? null;
      field.setAttribute('aria-invalid', 'true');
      field.setAttribute('aria-describedby', [previousDescription, prefix+'-estado'].filter(Boolean).join(' '));
    }
    setStatus(message, 'error');
  };
  const invalidate = () => {
    clearInvalid();
    version++;
    queued = null;
    if (active) submit.removeAttribute('aria-disabled');
    list.replaceChildren();
    setStatus(street ? 'Filtros alterados. Pesquise novamente.' : 'CEP alterado. Pesquise novamente.');
  };
  for (const el of [input,...filters]) {
    el.addEventListener('input', invalidate);
    if (el !== input) el.addEventListener('change', invalidate);
  }
  async function onSubmit(event) {
    event.preventDefault();
    const request = version, initial = signature();
    const same = job => job && job.request === request && job.initial === initial;
    if (same(active) || same(queued)) return;
    list.replaceChildren();
    clearInvalid();
    let plan;
    try { plan = read(); } catch (error) {
      queued = null;
      const fields = {termo:input, uf:filters[0], municipio:filters[1], modo:filters[2]};
      reportInvalid(Object.hasOwn(fields, error.field) ? fields[error.field] : null, error.message);
      return;
    }
    if (!plan) { queued = null; reportInvalid(input, 'Informe um CEP de oito dígitos.'); return; }
    const job = {request, initial, plan};
    if (active) {
      queued = job;
      submit.setAttribute('aria-disabled', 'true');
      setStatus('Nova consulta solicitada. Aguardando o encerramento da anterior…');
      return;
    }
    if (addressLocks.has(documentRef)) {
      setStatus('Outra consulta de endereços em andamento. Tente novamente após a conclusão.');
      return;
    }
    return run(job);
  }
  async function run(job) {
    const {request, initial, plan} = job;
    const current = () => request === version && signature() === initial;
    let engine;
    active = job;
    addressLocks.set(documentRef, true);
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
      setStatus('Consultando endereços por '+criterion+'…');
      const rows = await query(engine.db, plan);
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
        (rows.length === 0 ? 'nenhum resultado encontrado para este '+criterion+' no arquivo de endereços publicado. Isso não comprova ausência no cadastro integral.' :
          rows.length > 50 ? 'primeiros 50 resultados; há outros registros.' :
          rows.length + (rows.length === 1 ? ' resultado encontrado.' : ' resultados encontrados.')) + (street ? ' '+plan.warning : ''));
    } catch (error) {
      if (current()) setStatus('Consulta de '+criterion+' indisponível: ' +
        (error?.message || 'erro desconhecido') + '. Isso não comprova ausência cadastral.', 'error');
    } finally {
      try {
        if (engine?.dispose) await engine.dispose();
        else await engine?.db.terminate?.();
      } catch { /* cleanup must not overwrite query outcome */ }
      addressLocks.delete(documentRef);
      active = null;
      submit.removeAttribute('aria-disabled');
      const next = queued;
      queued = null;
      if (next && next.request === version) {
        if (next.initial === signature()) await run(next);
        else invalidate();
      }
    }
  }
  form.addEventListener('submit', onSubmit);
  return {onSubmit};
}

export function mountStreetSearch(options = {}) {
  return mountCepSearch({query:queryAddresses,...options,street:true});
}
