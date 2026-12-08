import test from 'node:test';
import assert from 'node:assert/strict';
import {fetchAtomicRecord} from '../static/js/atomic-record.mjs';
import {compareRecords, RECORD_FIELDS} from '../static/js/record.mjs';
import {planCompanyQuery} from '../static/js/query-core.mjs';

const cnpj='33000167000101',date='2026-07';
const manifest={snapshots:[{date,files:{companies:{
  shard_by:'cnpj_base_prefix_2',schema_version:'1.0.0',
  shards:[{shard:'33',url:'https://archive.org/download/ficha-2026-07/companies-33.zip'}],
}}}]};

const lookup=fields=>fetchAtomicRecord(manifest,date,cnpj,{
  fetchImpl:async()=>new Response(Uint8Array.of(1)),
  decodeCompany:()=>({
    cnpj_base:33000167,snapshot_yyyymm:202607,qtd_estabelecimentos:1,
    estabelecimentos:[{cnpj_ordem:1,cnpj_dv:1,...fields}],
  }),
});

test('MEI: exclusão observada sem inferir opção negativa do wire legado',async()=>{
  const result=await lookup({data_exclusao_mei:20260711,opcao_mei:false});
  assert.equal(result.data.data_exclusao_mei,'2026-07-11');
  assert.equal(result.data.opcao_mei,null);
  for(const fields of [{},{data_exclusao_mei:0}]){
    assert.equal((await lookup(fields)).data.data_exclusao_mei,null);
  }
  await assert.rejects(lookup({data_exclusao_mei:20260230}),/Data impossível/);
});

test('MEI: ficha, História e ambas projeções SQL preservam a exclusão',async()=>{
  const result=await lookup({data_exclusao_mei:20260711});
  assert.ok(RECORD_FIELDS.some(([key,label])=>key==='data_exclusao_mei' &&
    label==='Data da exclusão do MEI'));
  const observed=compareRecords({data_exclusao_mei:null},result.data)
    .find(row=>row.field==='data_exclusao_mei');
  assert.deepEqual(observed,{field:'data_exclusao_mei',label:'Data da exclusão do MEI',
    before:'Não informado',after:'2026-07-11',changed:true});
  for(const input of [cnpj,'EMPRESA TESTE']){
    assert.match(planCompanyQuery(input).sql,/\bdata_exclusao_mei\b/);
  }
});
