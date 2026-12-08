import test from 'node:test';
import assert from 'node:assert/strict';
import {mountHistory} from '../static/js/history.mjs';

class Element {
  constructor(tag='') {
    this.tag=tag; this.children=[]; this.dataset={}; this.listeners=new Map();
    this.textContent=''; this.value=''; this.attributes={};
  }
  get options(){return this.children;}
  append(child){this.children.push(child); if(this.tag==='select' && this.children.length===1) this.value=child.value;}
  replaceChildren(){this.children=[]; if(this.tag==='select')this.value='';}
  addEventListener(type,cb){this.listeners.set(type,cb);}
  setAttribute(key,value){this.attributes[key]=value;}
  removeAttribute(key){delete this.attributes[key];}
}
const fixture=()=>{
  const nodes=Object.fromEntries(['competencias','inicio','fim','form','cnpj','enviar','estado','resultado']
    .map(k=>['historia-'+k,new Element(['inicio','fim'].includes(k)?'select':k)]));
  return {nodes,doc:{getElementById:id=>nodes[id],createElement:tag=>new Element(tag)}};
};
const manifest=()=>({
  current:'2026-07',snapshots:[
    {date:'2026-05',files:{}},
    ...['2026-06','2026-07'].map(date=>({date,files:{companies:{shard_by:'cnpj_base_prefix_2',shards:[]}}})),
  ],
});
const cnpj='33000167000101';
async function withUrl(query,fn){
  const oldLocation=globalThis.location,oldHistory=globalThis.history;
  globalThis.location=new URL('https://example.org/ficha/historia/?cnpj='+cnpj+'&origem=teste'+query+'#secao');
  globalThis.history={replaceState(_state,_title,url){globalThis.location=new URL(url);}};
  try {await fn();} finally {
    if(oldLocation===undefined)delete globalThis.location;else globalThis.location=oldLocation;
    if(oldHistory===undefined)delete globalThis.history;else globalThis.history=oldHistory;
  }
}

test('História não troca meses explícitos inválidos, vazios, duplicados ou sem Protobuf',async()=>{
  for(const [query,key] of [
    ['&de=2026-05','inicio'],['&ate=2026-05','fim'],
    ['&de=2025-01','inicio'],['&ate=banana','fim'],
    ['&de=','inicio'],['&ate=','fim'],
    ['&de=2026-06&de=2026-07','inicio'],
    ['&ate=2026-07&%61te=2026-07','fim'],
  ]){
    await withUrl(query,async()=>{
      const {nodes,doc}=fixture(),calls=[];
      const original=globalThis.location.href;
      await mountHistory(doc,{loadManifest:async()=>manifest(),lookup:async(_m,date,id)=>{
        calls.push([date,id]);return {date,cnpj:id,state:'found',data:{cnpj:id}};
      }});
      const selected=nodes['historia-'+key],state=nodes['historia-estado'];
      const submit=()=>nodes['historia-form'].listeners.get('submit')({preventDefault(){}});
      assert.equal(selected.value,'',query);
      assert.equal(state.dataset.kind,'error',query);
      assert.match(state.textContent,/inválida, ambígua/);
      assert.equal(globalThis.location.href,original);
      await submit();
      assert.deepEqual(calls,[],query);
      assert.equal(globalThis.location.href,original);
      selected.value=key==='inicio'?'2026-06':'2026-07';
      selected.listeners.get('change')();
      await submit();
      assert.deepEqual(calls,[['2026-06',cnpj],['2026-07',cnpj]],query);
      assert.match(state.textContent,/Comparação concluída/);
      assert.equal(globalThis.location.searchParams.get('origem'),'teste');
      assert.equal(globalThis.location.hash,'#secao');
      assert.deepEqual(globalThis.location.searchParams.getAll('de'),['2026-06']);
      assert.deepEqual(globalThis.location.searchParams.getAll('ate'),['2026-07']);
    });
  }
});

test('História conserva defaults sem parâmetros e par explícito válido',async()=>{
  for(const query of ['', '&de=2026-06&ate=2026-07']){
    await withUrl(query,async()=>{
      const {nodes,doc}=fixture();
      await mountHistory(doc,{loadManifest:async()=>manifest()});
      assert.equal(nodes['historia-inicio'].value,'2026-06');
      assert.equal(nodes['historia-fim'].value,'2026-07');
      assert.equal(nodes['historia-estado'].dataset.kind,'info');
    });
  }
});
