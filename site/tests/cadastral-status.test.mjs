import test from 'node:test';
import assert from 'node:assert/strict';
import {fetchAtomicRecord} from '../static/js/atomic-record.mjs';
import {compareRecords} from '../static/js/record.mjs';
import {planCompanyQuery} from '../static/js/query-core.mjs';

const cnpj='33000167000101',date='2026-07';
const manifest={snapshots:[{date,files:{companies:{
  shard_by:'cnpj_base_prefix_2',schema_version:'1.0.0',
  shards:[{shard:'33',url:'https://archive.org/download/ficha-2026-07/companies-33.zip'}],
}}}]};
const lookup=async fields=>(await fetchAtomicRecord(manifest,date,cnpj,{
  fetchImpl:async()=>new Response(Uint8Array.of(1)),
  decodeCompany:()=>({
    cnpj_base:33000167,snapshot_yyyymm:202607,qtd_estabelecimentos:1,
    estabelecimentos:[{cnpj_ordem:1,cnpj_dv:1,...fields}],
  }),
})).data;

test('status cadastral do PB tem os cinco rótulos RFB do ETL e preserva desconhecido',async()=>{
  for(const [code,label] of [[1,'Nula'],[2,'Ativa'],[3,'Suspensa'],
    [4,'Inapta'],[8,'Baixada'],[0,null],[9,null],[undefined,null]]){
    assert.equal((await lookup({situacao_cadastral:code})).situacao_cadastral_descricao,label);
  }
});

test('datas cadastrais: dia bissexto, ausência, zero e data impossível',async()=>{
  const result=await lookup({data_situacao_cadastral:20260711,data_inicio_atividade:20000229});
  assert.equal(result.data_situacao_cadastral,'2026-07-11');
  assert.equal(result.data_inicio_atividade,'2000-02-29');
  const missing=await lookup({data_situacao_cadastral:0});
  assert.equal(missing.data_situacao_cadastral,null);
  assert.equal(missing.data_inicio_atividade,null);
  for(const field of ['data_situacao_cadastral','data_inicio_atividade']){
    await assert.rejects(lookup({[field]:20260230}),/Data impossível/);
  }
});

test('História e projeções SQL incluem a situação e as duas datas',async()=>{
  const before=await lookup({situacao_cadastral:2});
  const after=await lookup({situacao_cadastral:8,data_situacao_cadastral:20260711});
  const rows=compareRecords(before,after);
  assert.deepEqual(rows.find(row=>row.field==='situacao_cadastral_descricao'),{
    field:'situacao_cadastral_descricao',label:'Situação cadastral',
    before:'Ativa',after:'Baixada',changed:true,
  });
  assert.ok(rows.some(row=>row.field==='data_situacao_cadastral'&&row.changed));
  assert.ok(rows.some(row=>row.field==='data_inicio_atividade'&&!row.changed));
  for(const input of [cnpj,'EMPRESA TESTE']){
    for(const field of ['situacao_cadastral_descricao','data_situacao_cadastral','data_inicio_atividade']){
      assert.ok(planCompanyQuery(input).sql.includes(field));
    }
  }
});
