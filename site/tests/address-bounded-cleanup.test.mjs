import test from 'node:test';
import assert from 'node:assert/strict';
import {queryAddresses,queryByCep,attachAddresses,mountCepSearch,mountStreetSearch} from '../static/js/cep-search.mjs';
import {createDuckDBEngine} from '../static/js/duckdb-runtime.mjs';
import {Worker} from 'node:worker_threads';
const never=()=>new Promise(()=>{}), delay=ms=>new Promise(r=>setTimeout(r,ms));
async function bounded(p){let t;try{return await Promise.race([p,new Promise((_,reject)=>{t=setTimeout(()=>reject(Error('watchdog')),1500)})])}finally{clearTimeout(t)}}
const opError=Error('primary'), closeError=Error('secondary');
for(const [phase,stmtMode,connMode,expected] of [
 ['query','pending','reject',opError],['prepare','ok','pending',opError],['decode','pending','pending',opError],
 ['healthy','pending','ok','timeout'],['healthy','reject','pending',closeError],['healthy','ok','pending','timeout'],
 ['healthy','late','ok','timeout'],['healthy','ok','ok',null],['slow','ok','ok',null],
 ['falsy','reject','pending',undefined]
])test([phase,stmtMode,connMode].join('/'),async()=>{
 const calls=[];function close(mode,name){calls.push(name);if(mode==='pending')return never();if(mode==='reject')throw closeError;if(mode==='late')return delay(30).then(()=>{throw closeError})}
 const stmt={close:()=>close(stmtMode,'stmt'),query:async()=>{if(phase==='query')throw opError;if(phase==='falsy')throw undefined;if(phase==='slow')await delay(25);return {toArray(){if(phase==='decode')throw opError;return [{toJSON:()=>({cnpj:'row'})}]}}}};
 const conn={close:()=>close(connMode,'conn'),prepare:async()=>{if(phase==='prepare')throw opError;return stmt}};
 let failed=false,err,rows;try{rows=await bounded(queryByCep({connect:async()=>conn},'01234567',5))}catch(e){failed=true;err=e}
 assert.deepEqual(calls,phase==='prepare'?['conn']:['stmt','conn']);assert.equal(failed,expected!==null);
 if(expected==='timeout')assert.match(err.message,/tempo limite/);else if(failed)assert.equal(err,expected);else assert.equal(rows[0].cnpj,'row');
 if(stmtMode==='late')await delay(40);
});
for(const fail of [false,true])test('attach pending close '+fail,async()=>{
 const db={registerFileURL:async()=>{},connect:async()=>({query:async()=>{if(fail)throw opError},close:never})};
 await assert.rejects(bounded(attachAddresses(db,{url:'https://example.invalid/test'},{DuckDBDataProtocol:{HTTP:4}},5)),fail?e=>e===opError:/tempo limite/);
});
class El{constructor(){this.value='';this.children=[];this.dataset={};this.events={}}append(...xs){this.children.push(...xs)}replaceChildren(){this.children=[]}addEventListener(n,f){this.events[n]=f}setAttribute(){}removeAttribute(){}}
for(const street of [false,true])test((street?'street':'CEP')+' real worker exit before replay after pending statement close',async t=>{
 let live=0,peak=0,engines=0,queries=0;const workers=[],events=[];let started;const begun=new Promise(r=>{started=r});
 class W{constructor(){this.worker=new Worker('setInterval(()=>{},1000)',{eval:true});workers.push(this.worker);live++;peak=Math.max(live,peak);events.push('start');this.worker.once('exit',()=>{live--;events.push('exit')})}terminate(){return this.worker.terminate()}}
 t.after(async()=>{await Promise.all(workers.map(w=>w.terminate()))});
 class DB{constructor(){this.id=++engines}async instantiate(){}terminate(){return never()}async connect(){return {prepare:async()=>({query:async()=>{queries++;return {toArray:()=>[{toJSON:()=>({cnpj:'record'+this.id})}]}},close:()=>{if(this.id===1){started();return never()}}}),close:async()=>{}}}}
 const createEngine=()=>createDuckDBEngine({loadModule:async()=>({selectBundle:async()=>({mainWorker:'test',mainModule:'test'}),getJsDelivrBundles:()=>({}),AsyncDuckDB:DB,ConsoleLogger:class{}}),WorkerImpl:W,disposeTimeoutMs:10});
 const prefix=street?'logradouro':'cep';const nodes=Object.fromEntries(['form','termo','enviar','estado','lista','uf','municipio','modo'].map(k=>[prefix+'-'+k,new El()]));const get=k=>nodes[prefix+'-'+k];get('termo').value=street?'Av. São João':'01234567';get('uf').value='SP';get('municipio').value='0012';get('modo').value='typed';
 const {onSubmit}=(street?mountStreetSearch:mountCepSearch)({documentRef:{getElementById:id=>nodes[id],createElement:()=>new El()},fetchDataset:async()=>({date:'2026-07',files:{enderecos:{url:'https://example.invalid/a',size:1,sha256:'a'.repeat(64)}}}),probeRange:async()=>{},createEngine,attach:async()=>{},query:(db,plan)=>(street?queryAddresses:queryByCep)(db,plan,10)});
 const submit=()=>onSubmit({preventDefault(){}});const first=submit();await bounded(begun);const field=get(street?'municipio':'termo');field.value=street?'0033':'87654321';field.events.input();await submit();await bounded(first);assert.equal(queries,2);assert.equal(peak,1);assert.equal(live,0);assert.deepEqual(events,['start','exit','start','exit']);assert.equal(get('lista').children[0].children[0].textContent,'record2');
});
