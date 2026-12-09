import test from 'node:test';
import assert from 'node:assert/strict';
import {Worker} from 'node:worker_threads';
import {createDuckDBEngine} from '../static/js/duckdb-runtime.mjs';
import {mountCepSearch,mountStreetSearch} from '../static/js/cep-search.mjs';
const defer=()=>{let resolve,reject;const promise=new Promise((a,b)=>{resolve=a;reject=b});return {promise,resolve,reject}};
async function bounded(p){let timer;try{return await Promise.race([p,new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('cleanup did not finish within 1500ms')),1500)})])}finally{clearTimeout(timer)}}
function runtime(t,{failInit=false,lateReject=false,healthy=false}={}){
 const workers=[],rpcs=[],events=[];let live=0,peak=0,stops=0;
 class RealWorker{constructor(){this.worker=new Worker('setInterval(()=>{},1000)',{eval:true});workers.push(this);live++;peak=Math.max(peak,live);this.worker.once('exit',()=>{live--;events.push('exit')})} terminate(){stops++;return this.worker.terminate()}}
 t.after(async()=>{await Promise.all(workers.map(w=>w.worker.terminate()))});
 class DB{async instantiate(){if(failInit)throw Error('original instantiate')}terminate(){events.push('rpc');const d=defer();rpcs.push(d);if(healthy)d.resolve();if(lateReject)setTimeout(()=>d.reject(Error('late RPC')),100);return d.promise}}
 const create=()=>createDuckDBEngine({loadModule:async()=>({selectBundle:async()=>({mainWorker:'test',mainModule:'test'}),getJsDelivrBundles:()=>({}),AsyncDuckDB:DB,ConsoleLogger:class{}}),WorkerImpl:RealWorker,disposeTimeoutMs:20});
 return {create,events,get live(){return live},get peak(){return peak},get stops(){return stops}};
}
test('pending instantiate cleanup preserves original error and exits real worker',async t=>{const r=runtime(t,{failInit:true});await assert.rejects(bounded(r.create()),/original instantiate/);assert.equal(r.live,0);assert.equal(r.stops,1)});
test('concurrent dispose is idempotent; late RPC rejection is handled',async t=>{const r=runtime(t,{lateReject:true});const e=await r.create();await bounded(Promise.all([e.dispose(),e.dispose()]));assert.equal(r.live,0);assert.equal(r.stops,1);await new Promise(resolve=>setTimeout(resolve,120))});
test('healthy cleanup still exits real worker',async t=>{const r=runtime(t,{healthy:true});const e=await r.create();await bounded(e.dispose());assert.equal(r.live,0);assert.equal(r.stops,1)});
class El{constructor(){this.value='';this.children=[];this.dataset={};this.events={}}append(...xs){this.children.push(...xs)}replaceChildren(){this.children=[]}addEventListener(n,f){this.events[n]=f}setAttribute(){}removeAttribute(){}}
for(const street of [false,true])test((street?'street':'CEP')+' replays queued query only after actual worker exit when RPC never settles',async t=>{
 const r=runtime(t);const prefix=street?'logradouro':'cep';const nodes=Object.fromEntries(['form','termo','enviar','estado','lista','uf','municipio','modo'].map(k=>[prefix+'-'+k,new El()]));const get=k=>nodes[prefix+'-'+k];get('termo').value=street?'Av. São João':'01234567';get('uf').value='SP';get('municipio').value='0012';get('modo').value='typed';const begun=defer(),release=defer();let queries=0;
 const {onSubmit}=(street?mountStreetSearch:mountCepSearch)({documentRef:{getElementById:id=>nodes[id],createElement:()=>new El()},fetchDataset:async()=>({date:'2026-07',files:{enderecos:{url:'https://example.org/a.parquet',size:1,sha256:'a'.repeat(64)}}}),probeRange:async()=>{},createEngine:r.create,attach:async()=>{},query:async()=>{if(++queries===1){begun.resolve();await release.promise}return [{cnpj:'record'+queries}]}});
 const submit=()=>onSubmit({preventDefault(){}});const pending=submit();await bounded(begun.promise);const field=get(street?'municipio':'termo');field.value=street?'0033':'87654321';field.events.input();await submit();release.resolve();await bounded(pending);assert.equal(queries,2);assert.equal(r.peak,1);assert.equal(r.live,0);assert.equal(r.stops,2);assert.deepEqual(r.events,['rpc','exit','rpc','exit']);assert.equal(get('lista').children[0].children[0].textContent,'record2');
});
