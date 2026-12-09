import test from 'node:test';
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {fetchCompanyV11ByCnpj,fetchCompanyByCnpj} from '../static/js/atomic-browser.mjs';
import {fetchAtomicV11Index,validateAtomicV11Index} from '../static/js/atomic-v11-index.mjs';
import {loadCompanySelection,requireCompanyIndexResult} from '../static/js/company-index-selection.mjs';
const date='2026-08',legacyDate='2026-07',cnpj='CA000001000151';
const lookupBytes=new TextEncoder().encode(JSON.stringify({schema_version:'1.0.0',snapshot_date:date,municipios:{'1':'Agosto'},cnaes:{'0000001':'Atividade'}}));
const manifest={current:date,snapshots:[{date,files:{companies:{schema_version:'1.1.0',shard_by:'cnpj_base_prefix_or_base36_mod_100_v1',shards:Array.from({length:100},(_,i)=>{const shard=String(i).padStart(2,'0');return {shard,url:'https://archive.org/download/ficha-'+date+'/wire-1.1/companies-'+shard+'.zip',size:100,sha1:'a'.repeat(40)};})},lookups:{url:'https://archive.org/download/ficha-'+date+'/lookups.json',size:lookupBytes.length,sha256:createHash('sha256').update(lookupBytes).digest('hex')}}}]};
const legacy={current:legacyDate,snapshots:[{date:legacyDate,files:{}}]};
test('seleção explícita nunca carrega o outro índice',async()=>{let old=0,next=0;const loaders={loadLegacy:async()=>{old++;return legacy},loadV11:async()=>{next++;return manifest}};const selected=await loadCompanySelection(new URLSearchParams('indice=1.1'),loaders);assert.equal(selected.manifest,manifest);assert.equal(selected.date,date);assert.deepEqual([old,next],[0,1]);await assert.rejects(loadCompanySelection(new URLSearchParams('indice=1.1&indice=1.0'),loaders),/ambíguo/);assert.deepEqual([old,next],[0,1]);assert.equal((await loadCompanySelection(new URLSearchParams('indice=1.1&competencia=2026-07'),loaders)).valid,false);});
test('v11 member and lookup are scoped to selected month, SHA-256 real, codec synthetic',async()=>{const calls=[];const decoded={cnpj_base_text:'CA000001',snapshot_yyyymm:202608,qtd_estabelecimentos:1,estabelecimentos:[{cnpj_ordem_text:'0001',cnpj_dv:51,municipio_codigo:1,cnae_principal_codigo:1}]};const result=await fetchCompanyV11ByCnpj(manifest,date,cnpj,{fetchImpl:async url=>{calls.push(url);return new Response(url.endsWith('.pb')?Uint8Array.of(1):lookupBytes)},loadDecoder:async()=>({decodeCompany:()=>decoded})});assert.deepEqual(calls,['https://archive.org/download/ficha-2026-08/wire-1.1/companies-42.zip/CA/000/001.pb','https://archive.org/download/ficha-2026-08/lookups.json']);assert.equal(result.data.municipio_nome,'Agosto');assert.equal(result.data.cnpj,cnpj);assert.equal(requireCompanyIndexResult('1.1',result),result);assert.throws(()=>requireCompanyIndexResult('1.0',result),/divergente/);});
test('incompatible selections fail before loading decoder; 404 does not fetch lookup',async()=>{let decoder=0,gets=0;const options={loadDecoder:async()=>{decoder++;return {decodeCompany:()=>{throw Error('unexpected')}}},fetchImpl:async()=>{gets++;return new Response(null,{status:404})}};await assert.rejects(fetchCompanyV11ByCnpj(manifest,legacyDate,cnpj,options));await assert.rejects(fetchCompanyByCnpj(manifest,date,cnpj,options));assert.deepEqual([decoder,gets],[0,0]);const res=await fetchCompanyV11ByCnpj(manifest,date,cnpj,options);assert.equal(res.state,'artifact-unavailable');assert.deepEqual([decoder,gets],[1,1]);});
test('index absence is distinct and never falls back',async()=>{const urls=[];const m=await fetchAtomicV11Index({fetchImpl:async url=>{urls.push(url);return new Response(null,{status:404})}});assert.equal(m,null);assert.deepEqual(urls,['/ficha/manifest-atomic-v1.1.json']);assert.equal(validateAtomicV11Index(manifest),manifest);});

test('índice 1.1 recusa lookup sem identidade antes de consultar empresa', async () => {
  const mutations = [
    f => delete f.lookups,
    f => f.lookups.url = 'https://archive.org/download/ficha-2026-07/lookups.json',
    f => f.lookups.size = 0,
    f => f.lookups.size = 1024*1024+1,
    f => f.lookups.size = '100',
    f => delete f.lookups.sha256,
    f => f.lookups.sha256 = 'A'.repeat(64),
    f => f.lookups.sha256 = ['a'.repeat(64)],
    f => f.lookups.shards = [],
  ];
  for (const mutate of mutations) {
    const bad = structuredClone(manifest);
    mutate(bad.snapshots[0].files);
    assert.throws(() => validateAtomicV11Index(bad), /lookup/i);
    let calls = 0;
    await assert.rejects(fetchCompanyV11ByCnpj(bad,date,cnpj,{
      loadDecoder:async()=>{calls++;throw Error('unexpected decoder')},
      fetchImpl:async()=>{calls++;throw Error('unexpected GET')}
    }), /lookup/i);
    assert.equal(calls,0);
  }
});

const snapshot = date => ({
  date, files: {
    companies: {
      schema_version: '1.1.0',
      shard_by: 'cnpj_base_prefix_or_base36_mod_100_v1',
      shards: Array.from({length:100}, (_, i) => {
        const shard = String(i).padStart(2,'0');
        return {shard, url: 'https://archive.org/download/ficha-' + date +
          '/wire-1.1/companies-' + shard + '.zip', size:1, sha1:'a'.repeat(40)};
      }),
    },
    lookups:{url:'https://archive.org/download/ficha-' + date + '/lookups.json',
      size:1, sha256:'a'.repeat(64)},
  },
});
const aug = snapshot('2026-08'), sep = snapshot('2026-09');
const good = {current:sep.date, snapshots:[aug,sep]};
const stale = {...good, current:aug.date};
for (const [name, manifest, valid] of [
  ['single', {current:aug.date, snapshots:[aug]}, true],
  ['ascending', good, true],
  ['descending', {...good, snapshots:[sep,aug]}, true],
  ['stale ascending', stale, false],
  ['stale descending', {...stale, snapshots:[sep,aug]}, false],
  ['unknown', {...good,current:'2026-10'}, false],
  ['empty', {...good,snapshots:[]}, false],
]) {
  test('opt-in watermark: ' + name, () => {
    if (valid) assert.equal(validateAtomicV11Index(manifest),manifest);
    else assert.throws(() => validateAtomicV11Index(manifest), /current/i);
  });
}
for (const [name, manifest, month, expected] of [
  ['default',good,null,sep.date],
  ['explicit historical',good,aug.date,aug.date],
  ['stale default',stale,null,null],
  ['stale explicit',stale,sep.date,null],
]) {
  test('company selection: ' + name, async () => {
    const calls = [];
    const params = new URLSearchParams({indice:'1.1'});
    if (month) params.set('competencia',month);
    const pending = loadCompanySelection(params,{
      loadLegacy: async () => {calls.push('legacy'); throw Error('unexpected legacy');},
      loadV11: () => fetchAtomicV11Index({fetchImpl: async url => {
        calls.push(url);
        return new Response(JSON.stringify(manifest),{status:200});
      }}),
    });
    if (expected === null) await assert.rejects(pending,/current/i);
    else assert.equal((await pending).date,expected);
    assert.deepEqual(calls,['/ficha/manifest-atomic-v1.1.json']);
  });
}
