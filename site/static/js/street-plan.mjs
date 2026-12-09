// Candidate for Ficha #291 after #527; no network or side effects.
// Prefix vocabulary follows web/src/lib/enderecos-query.ts at 137d48b4.
const prefixes = Object.freeze({R:'RUA',AV:'AVENIDA',TV:'TRAVESSA',AL:'ALAMEDA',PCA:'PRACA',PC:'PRACA',EST:'ESTRADA',ROD:'RODOVIA',VL:'VILA',LG:'LARGO'});
const types = new Set(Object.values(prefixes));
const ufs = new Set('AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO'.split(' '));
export function normalizeStreet(input) {
  const base = input.trim().replace(/\s+/gu, ' ').normalize('NFD').replace(/\p{M}/gu, '').toUpperCase();
  const prefix = /^([A-Z]+)\.?\s+/.exec(base);
  const expanded = prefix && Object.hasOwn(prefixes, prefix[1]) ? prefixes[prefix[1]] : null;
  return expanded ? `${expanded} ${base.slice(prefix[0].length)}` : base;
}
export function planStreet({term, uf, municipality = '', mode = 'typed'}) {
  if (!['typed','name'].includes(mode)) throw Object.assign(new Error('Modo de consulta inválido'), {field:'modo'});
  const state = uf.trim().toUpperCase();
  if (!ufs.has(state)) throw Object.assign(new Error('Informe uma UF válida'), {field:'uf'});
  const city = municipality.trim();
  if (city && !/^\d{4}$/.test(city)) throw Object.assign(new Error('Município RFB: quatro dígitos, não código IBGE'), {field:'municipio'});
  let value = normalizeStreet(term);
  if (mode === 'name') {
    const prefix = /^([A-Z]+)\.?\s+/.exec(value);
    if (prefix && types.has(prefix[1])) value = value.slice(prefix[0].length);
  }
  if ((value.match(/[\p{L}\p{N}]/gu) ?? []).length < 3) throw Object.assign(new Error('Informe pelo menos três letras ou números do logradouro'), {field:'termo'});
  const conditions = ['uf = ?'];
  const params = [state];
  if (city) { conditions.push('municipio_codigo = ?'); params.push(city); }
  // Literal substring (no LIKE wildcards), no inferred historical type.
  conditions.push('contains(logradouro_normalizado, ?)');
  params.push(value);
  return {
    sql: 'SELECT cnpj, uf, municipio_codigo, logradouro_normalizado, numero, bairro, cep FROM enderecos WHERE ' + conditions.join(' AND ') + ' ORDER BY uf, municipio_codigo, logradouro_normalizado, numero, cnpj LIMIT 51',
    params,
    mode,
    warning: mode === 'name' ? 'Busca por nome: o tipo de via não é confirmado.' : 'Busca pelo texto publicado; em competências antigas, o tipo da via pode estar ausente.',
  };
}
