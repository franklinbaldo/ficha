import test from 'node:test';
import assert from 'node:assert/strict';
import {Worker} from 'node:worker_threads';
import {createDuckDBEngine} from '../static/js/duckdb-runtime.mjs';
import {mountCepSearch,mountStreetSearch} from '../static/js/cep-search.mjs';
const defer=()=>{let resolve;const promise=new Promise(r=>resolve=r);return {promise,resolve}};
function runtime(t,{constructorFailure=false,instantiateFailure=false,terminateFailure=false}={}) {
 const workers=[], events=[]; let live=0, peak=0;
 class RealWorker {
  constructor(){this.worker=new Worker('setInterval(()=>{},1000)',{eval:true});workers.push(this);live++;peak=Math.max(peak,live);this.worker.once('exit',()=>{live--;events.push('exit')});}
  terminate(){return this.worker.terminate();}
 }
 t.after(async()=>{await Promise.all(workers.map(w=>w.terminate()))});
 class DB {
  constructor(_,worker){if(constructorFailure)throw Error('constructor');this.worker=worker;}
  async instantiate(){if(instantiateFailure)throw Error('instantiate');}
  async terminate(){events.push('db terminate');if(terminateFailure)throw Error('terminate');await this.worker.terminate();}
 }
 const create=()=>createDuckDBEngine({loadModule:async()=>({selectBundle:async()=>({mainWorker:'test',mainModule:'test'}),getJsDelivrBundles:()=>({}),AsyncDuckDB:DB,ConsoleLogger:class{}}),WorkerImpl:RealWorker});
 return {create,events,get live(){return live},get peak(){return peak}};
}
for(const [name,config] of [['constructor',{constructorFailure:true}],['instantiate',{instantiateFailure:true,terminateFailure:true}]])test('runtime preserves '+name+' error and releases actual worker',async t=>{const r=runtime(t,config);await assert.rejects(r.create(),new RegExp(name));assert.equal(r.live,0);assert.equal(r.peak,1)});
test('normal disposal works with real worker',async t=>{const r=runtime(t);const e=await r.create();await (e.dispose?.()??e.db.terminate());assert.equal(r.live,0);assert.equal(r.peak,1)});
class El{constructor(){this.value='';this.children=[];this.dataset={};this.events={};}append(...xs){this.children.push(...xs)}replaceChildren(){this.children=[]}addEventListener(n,f){this.events[n]=f}setAttribute(){}removeAttribute(){}}
for(const street of [false,true])test((street?'street':'CEP')+' queued query starts only after actual worker exits despite DB terminate rejection',async t=>{
 const r=runtime(t,{terminateFailure:true});const prefix=street?'logradouro':'cep';const nodes=Object.fromEntries(['form','termo','enviar','estado','lista','uf','municipio','modo'].map(k=>[prefix+'-'+k,new El()]));const get=k=>nodes[prefix+'-'+k];get('termo').value=street?'Av. São João':'01234567';get('uf').value='SP';get('municipio').value='0012';get('modo').value='typed';const begun=defer(),release=defer();let queries=0;
 const mount=street?mountStreetSearch:mountCepSearch;const {onSubmit}=mount({documentRef:{getElementById:id=>nodes[id],createElement:()=>new El()},fetchDataset:async()=>({date:'2026-07',files:{enderecos:{url:'https://example.org/a.parquet',size:1,sha256:'a'.repeat(64)}}}),probeRange:async()=>{},createEngine:r.create,attach:async()=>{},query:async()=>{if(++queries===1){begun.resolve();await release.promise;}return [{cnpj:'record'+queries}];}});
 const submit=()=>onSubmit({preventDefault(){}});const pending=submit();await begun.promise;const field=get(street?'municipio':'termo');field.value=street?'0033':'87654321';field.events.input();await submit();release.resolve();await pending;assert.equal(queries,2);assert.equal(r.peak,1);assert.equal(r.live,0);assert.equal(get('lista').children[0].children[0].textContent,'record2');
});
