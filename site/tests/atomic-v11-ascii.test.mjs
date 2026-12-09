import test from 'node:test';
import assert from 'node:assert/strict';
import {canonicalCnpj} from '../static/js/record.mjs';
import {planCompanyQuery} from '../static/js/query-core.mjs';
import {planAtomicV11Record, CnpjInputError} from '../static/js/atomic-record.mjs';

const date = '2026-08';
const manifest = {current:date,snapshots:[{date,files:{
  lookups:{url:`https://archive.org/download/ficha-${date}/lookups.json`,size:10,sha256:'a'.repeat(64)},
  companies:{schema_version:'1.1.0',shard_by:'cnpj_base_prefix_or_base36_mod_100_v1',
    shards:Array.from({length:100},(_,i)=>{
      const shard=String(i).padStart(2,'0');
      return {shard,size:100,sha1:'a'.repeat(40),
        url:`https://archive.org/download/ficha-${date}/wire-1.1/companies-${shard}.zip`};
    })}
}}]};

for (const [input,expected] of [
  ['\u0131A000001000183',null],
  ['\u017fA000001000120',null],
  ['\u00dfA00001000100',null],
  ['ca000001000151','CA000001000151'],
  ['IA000001000183','IA000001000183'],
  ['CA.000.001/0001-51','CA000001000151'],
  ['00.000.000/0001-91','00000000000191'],
  ['CA000001000150','CA000001000150'],
]) {
  test('CNPJ ASCII: '+input,()=>{
    assert.equal(canonicalCnpj(input),expected);
    assert.equal(planCompanyQuery(input).mode,expected?'cnpj':'name');
    if (expected===null || input==='CA000001000150') {
      assert.throws(()=>planAtomicV11Record(manifest,date,input),CnpjInputError);
    } else {
      assert.equal(planAtomicV11Record(manifest,date,input).cnpj,expected);
    }
  });
}
