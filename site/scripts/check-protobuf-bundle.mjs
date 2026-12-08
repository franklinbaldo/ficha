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

// Wire-to-record regression using the built decoder and the same atomic reader
// used by the site. A valid protobuf record is not proof that all fields render.
const {fetchAtomicRecord}=await import('../dist/ficha/js/atomic-record.mjs');
const {compareRecords}=await import('../dist/ficha/js/record.mjs');
const manifest={snapshots:[202606,202607].map(month=>{
  const date=String(month).replace(/^(....)(..)$/, '$1-$2');
  return {date,files:{companies:{shard_by:'cnpj_base_prefix_2',schema_version:'1.0.0',
    shards:[{shard:'33',url:'https://archive.org/download/ficha-'+date+'/companies-33.zip'}]}}};
})};
const wireRecord=async(month,fields)=>{
  const date=String(month).replace(/^(....)(..)$/, '$1-$2');
  const wire=ficha.v1.Company.encode({...original,snapshot_yyyymm:month,
    estabelecimentos:[{cnpj_ordem:1,cnpj_dv:1,...fields}]}).finish();
  const result=await fetchAtomicRecord(manifest,date,'33000167000101',{
    fetchImpl:async()=>new Response(wire),decodeCompany,
  });
  return result.data;
};
const cadastralBefore=await wireRecord(202606,{situacao_cadastral:2,data_inicio_atividade:20000229});
const cadastralAfter=await wireRecord(202607,{situacao_cadastral:8,
  data_situacao_cadastral:20260711,data_inicio_atividade:20000229});
const cadastralRows=compareRecords(cadastralBefore,cadastralAfter);
for(const [field,before,after,changed] of [
  ['situacao_cadastral_descricao','Ativa','Baixada',true],
  ['data_situacao_cadastral',null,'2026-07-11',true],
  ['data_inicio_atividade','2000-02-29','2000-02-29',false],
]){
  assert.equal(cadastralBefore[field],before);
  assert.equal(cadastralAfter[field],after);
  assert.equal(cadastralRows.find(row=>row.field===field)?.changed,changed);
}
const unknownCadastral=await wireRecord(202607,{situacao_cadastral:0,data_situacao_cadastral:0});
assert.equal(unknownCadastral.situacao_cadastral_descricao,null);
assert.equal(unknownCadastral.data_situacao_cadastral,null);
assert.equal(unknownCadastral.data_inicio_atividade,null);
await assert.rejects(wireRecord(202607,{data_situacao_cadastral:20260230}),/Data impossível/);
console.log('Bundle cadastral PB: wire → registro → História PASS');

console.log('Bundle canônico PB: roundtrip sintético PASS');
