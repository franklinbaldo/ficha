import test from 'node:test';
import assert from 'node:assert/strict';
import {attachAnalyticalFiles,queryCompanies} from '../static/js/query-core.mjs';
const never=()=>new Promise(()=>{});
const dataset={files:{cnpjs:{url:'fixture'}}};
const duckdb={DuckDBDataProtocol:{HTTP:1}};
const guard=Symbol('test watchdog');
async function outcome(p){let timer;try{return await Promise.race([p.then(value=>({value}),error=>({error})),new Promise(resolve=>{timer=setTimeout(()=>resolve({error:guard}),1500)})]);}finally{clearTimeout(timer)}}
for(const phase of ['attach','prepare','query','decode','healthy']){
 for(const mode of ['conn','stmt','both']){
  if(['attach','prepare'].includes(phase)&&mode!=='conn')continue;
  test(`${phase}: ${mode} close pending`,async()=>{
   const primary=new Error(phase),calls=[];
   const close=(name)=>{calls.push(name);return mode===name||mode==='both'?never():Promise.resolve()};
   const stmt={query:async()=>{if(phase==='query')throw primary;return {toArray(){if(phase==='decode')throw primary;return [{toJSON:()=>({cnpj:'fixture'})}]}}},close:()=>close('stmt')};
   const conn={query:async()=>{if(phase==='attach')throw primary},prepare:async()=>{if(phase==='prepare')throw primary;return stmt},close:()=>close('conn')};
   const db={connect:async()=>conn,registerFileURL:async()=>{}};
   const actual=await outcome(phase==='attach'?attachAnalyticalFiles(db,dataset,duckdb,5):queryCompanies(db,'Empresa',5));
   assert.notEqual(actual.error,guard,'operation failed to settle');
   if(phase==='healthy')assert.match(actual.error?.message,/tempo limite ao fechar/);else assert.equal(actual.error,primary);
   assert.deepEqual(calls,['attach','prepare'].includes(phase)?['conn']:['stmt','conn']);
  });
 }
}
test('successful attach with pending close rejects',async()=>{const db={registerFileURL:async()=>{},connect:async()=>({query:async()=>{},close:never})};const r=await outcome(attachAnalyticalFiles(db,dataset,duckdb,5));assert.notEqual(r.error,guard);assert.match(r.error?.message,/conexão/)});
test('healthy operation returns rows and both resources close',async()=>{const calls=[];const db={connect:async()=>({prepare:async()=>({query:async()=>({toArray:()=>[{toJSON:()=>({cnpj:'fixture'})}]}),close:async()=>calls.push('stmt')}),close:async()=>calls.push('conn')})};assert.deepEqual(await queryCompanies(db,'Empresa',5),[{cnpj:'fixture'}]);assert.deepEqual(calls,['stmt','conn'])});
test('late rejection after timeout is handled',async()=>{let reject;const late=new Promise((_,r)=>{reject=r});const db={registerFileURL:async()=>{},connect:async()=>({query:async()=>{},close:()=>late})};const r=await outcome(attachAnalyticalFiles(db,dataset,duckdb,5));reject(Error('late'));await new Promise(resolve=>setTimeout(resolve,10));assert.match(r.error?.message,/tempo limite/)});
test('slow healthy query is not timed out',async()=>{const db={connect:async()=>({prepare:async()=>({query:async()=>{await new Promise(r=>setTimeout(r,25));return {toArray:()=>[]}},close:async()=>{}}),close:async()=>{}})};assert.deepEqual(await queryCompanies(db,'Empresa',5),[])});
