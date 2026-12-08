/** Offline contract: published bundle decodes the same bytes as the canonical
 * generated protobuf module. Does not contact Internet Archive.
 */
import assert from 'node:assert/strict';
import { ficha } from '../../web/src/generated/company.pb.js';
import { decodeCompany } from '../dist/ficha/js/company-decoder.mjs';

const original={
  cnpj_base:33000167,snapshot_yyyymm:202607,qtd_estabelecimentos:1,
  razao_social:'TESTE',estabelecimentos:[{cnpj_ordem:1,cnpj_dv:1,
    uf:'RJ',municipio_codigo:7107,cnae_principal_codigo:6201501}],
};
const bytes=ficha.v1.Company.encode(original).finish();
const decoded=decodeCompany(bytes);
assert.equal(decoded.cnpj_base,33000167);
assert.equal(decoded.snapshot_yyyymm,202607);
assert.equal(decoded.qtd_estabelecimentos,1);
assert.equal(decoded.estabelecimentos.length,1);
assert.equal(decoded.estabelecimentos[0].cnpj_ordem,1);
assert.equal(decoded.estabelecimentos[0].cnpj_dv,1);
assert.equal(decoded.estabelecimentos[0].municipio_codigo,7107);
// Wire Protobuf3 does not carry absent scalar uint32 with implicit zero.
// This is a common case for CNPJ check digits ending in 00/0.
const omittedDv=decodeCompany(ficha.v1.Company.encode({
  ...original,estabelecimentos:[{cnpj_ordem:2,uf:'RJ'}],
}).finish());
assert.equal(omittedDv.estabelecimentos[0].cnpj_dv,0,
  'DV ausente no wire proto3 é numericamente zero');
const omittedOrder=decodeCompany(ficha.v1.Company.encode({
  ...original,estabelecimentos:[{cnpj_dv:1,uf:'RJ'}],
}).finish());
assert.equal(omittedOrder.estabelecimentos[0].cnpj_ordem,0);
const missingCount={...original};
delete missingCount.qtd_estabelecimentos;
const uncounted=decodeCompany(ficha.v1.Company.encode(missingCount).finish());
assert.equal(Object.hasOwn(uncounted,'qtd_estabelecimentos'),false,
  'não fabricar completude do agregado ausente');
console.log('Bundle canônico PB: roundtrip sintético PASS');

/** G616: exercise the finalized modules with the actual bundled decoder,
 * canonical encoded bytes and synthetic HTTP. No remote data or decoder double. */
const {fetchCompanyV11ByCnpj,fetchCompanyByCnpj} =
  await import('../dist/ficha/js/atomic-browser.mjs');
const {createHash} = await import('node:crypto');
const date = '2026-08';
const lookupUrl = 'https://archive.org/download/ficha-2026-08/lookups.json';
const lookup = new TextEncoder().encode(JSON.stringify({
  schema_version:'1.0.0', snapshot_date:date,
  municipios:{'7107':'Município sintético agosto'},
  cnaes:{'6201501':'Atividade sintética agosto'},
}));
const manifest = {current:date,snapshots:[{date,files:{
  companies:{schema_version:'1.1.0',shard_by:'cnpj_base_prefix_or_base36_mod_100_v1',
    shards:Array.from({length:100},(_,i)=>{
      const shard=String(i).padStart(2,'0');
      return {shard,url:'https://archive.org/download/ficha-'+date+'/wire-1.1/companies-'+shard+'.zip',
        size:100,sha1:'a'.repeat(40)};
    })},
  lookups:{url:lookupUrl,size:lookup.length,sha256:createHash('sha256').update(lookup).digest('hex')},
}}]};
const alpha = {cnpj_base_text:'CA000001',snapshot_yyyymm:202608,
  qtd_estabelecimentos:2,razao_social:'ALFA SINTÉTICA',estabelecimentos:[
    {cnpj_ordem:1,cnpj_dv:51,uf:'RJ',municipio_codigo:7107,cnae_principal_codigo:6201501},
    {cnpj_ordem_text:'A001',cnpj_dv:83,uf:'RJ',municipio_codigo:7107,cnae_principal_codigo:6201501},
  ]};
const numeric = {...original,snapshot_yyyymm:202608};
const alphaUrl='https://archive.org/download/ficha-2026-08/wire-1.1/companies-42.zip/CA/000/001.pb';
const numericUrl='https://archive.org/download/ficha-2026-08/wire-1.1/companies-33.zip/33/000/167.pb';
function transport(company, expected, status=200) {
  const calls=[];
  return {calls,fetchImpl:async url=>{
    calls.push(url);
    if(url===expected) return new Response(status===404?null:ficha.v1.Company.encode(company).finish(),{status});
    if(url===lookupUrl) return new Response(lookup);
    throw Error('GET inesperado: '+url);
  }};
}
for (const [id,company,url] of [
  ['CA000001000151',alpha,alphaUrl],
  ['CA000001A00183',alpha,alphaUrl],
  ['33000167000101',numeric,numericUrl],
]) {
  const t=transport(company,url);
  const result=await fetchCompanyV11ByCnpj(manifest,date,id,{fetchImpl:t.fetchImpl,
    loadLookups:async (m,d,o)=>(await import('../dist/ficha/js/atomic-browser.mjs'))
      .fetchSnapshotLookups(m,d,{...o,cacheMap:new Map()})});
  assert.equal(result.state,'found');
  assert.equal(result.data.cnpj,id);
  assert.equal(result.date,date);
  assert.equal(result.wire,'1.1.0');
  assert.equal(result.data.municipio_nome,'Município sintético agosto');
  assert.deepEqual(t.calls,[url,lookupUrl]);
}
for (const [company,status,state] of [[alpha,200,'absent-in-snapshot'],[alpha,404,'artifact-unavailable']]) {
  const t=transport(company,alphaUrl,status);
  const result=await fetchCompanyV11ByCnpj(manifest,date,'CA000001000232',t);
  assert.equal(result.state,state);
  assert.equal(result.data,null);
  assert.deepEqual(t.calls,[alphaUrl]);
}
for (const [company,pattern] of [
  [{...alpha,snapshot_yyyymm:202607},/Competência divergente/],
  [{...alpha,qtd_estabelecimentos:3},/Quantidade/],
  [{...alpha,cnpj_base_text:'CB000001'},/Raiz Protobuf divergente/],
]) {
  const t=transport(company,alphaUrl);
  await assert.rejects(fetchCompanyV11ByCnpj(manifest,date,'CA000001A00183',t),pattern);
  assert.deepEqual(t.calls,[alphaUrl]);
}
const wrongProfile=transport(numeric,numericUrl);
await assert.rejects(fetchCompanyByCnpj(manifest,date,'33000167000101',wrongProfile),/Camada Protobuf numérica/);
assert.deepEqual(wrongProfile.calls,[]);
console.log('G616 PB 1.1 finalizado: 3 positivos, 2 estados distintos, 4 negativos PASS');
