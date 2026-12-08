import test from 'node:test';
import assert from 'node:assert/strict';
import {mountCompany} from '../static/js/pages.mjs';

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
function fixture(){
  const nodes=Object.fromEntries(['cnpj','competencia','form','estado','resultado','enviar']
    .map(k=>['empresa-'+k,new Element(k==='competencia'?'select':k)]));
  return {nodes,doc:{getElementById:id=>nodes[id],createElement:tag=>new Element(tag)}};
}
const manifest={current:'2026-07',snapshots:['2026-06','2026-07'].map(date=>({date,files:{}}))};
const cnpj='33000167000101';
async function withUrl(query,fn){
  const oldLocation=globalThis.location,oldHistory=globalThis.history;
  globalThis.location=new URL('https://example.org/ficha/empresa/?cnpj='+cnpj+'&origem=teste'+query+'#secao');
  globalThis.history={replaceState(_state,_title,url){globalThis.location=new URL(url);}};
  try {await fn();} finally {
    if(oldLocation===undefined)delete globalThis.location;else globalThis.location=oldLocation;
    if(oldHistory===undefined)delete globalThis.history;else globalThis.history=oldHistory;
  }
}
function setup(){
  const {nodes,doc}=fixture(),calls=[];
  const mount=()=>mountCompany(doc,{loadManifest:async()=>manifest,lookup:async(_m,date,id)=>{
    calls.push([date,id]);return {date,cnpj:id,state:'found',decoderProfile:'1.0.0',declaredWire:null,wireProvenance:'legacy-assumed',data:{cnpj:id,razao_social:'Empresa teste'}};
  }});
  const submit=()=>nodes['empresa-form'].listeners.get('submit')({preventDefault(){}});
  return {nodes,calls,mount,submit};
}

test('Ficha impede consulta automática e manual por competência explícita inválida',async()=>{
  for(const query of ['&competencia=2025-01','&competencia=banana','&competencia=',
    '&competencia=2026-06&competencia=2026-07','&competencia=2026-06&%63ompetencia=2026-06']){
    await withUrl(query,async()=>{
      const {nodes,calls,mount,submit}=setup(),original=globalThis.location.href;
      const select=nodes['empresa-competencia'],state=nodes['empresa-estado'];
      await mount();
      assert.equal(select.value,'',query);
      assert.equal(nodes['empresa-cnpj'].value,cnpj);
      assert.equal(state.dataset.kind,'error');
      assert.match(state.textContent,/inválida ou ambígua/);
      assert.deepEqual(calls,[],query);
      assert.equal(globalThis.location.href,original);
      await submit();
      assert.deepEqual(calls,[],query);
      assert.equal(nodes['empresa-resultado'].children.length,0);
      assert.equal(globalThis.location.href,original);
      select.value='2026-06';
      select.listeners.get('change')();
      await submit();
      assert.deepEqual(calls,[['2026-06',cnpj]]);
      assert.match(state.textContent,/Consulta concluída para 2026-06/);
      assert.deepEqual(globalThis.location.searchParams.getAll('competencia'),['2026-06']);
      assert.equal(globalThis.location.searchParams.get('origem'),'teste');
      assert.equal(globalThis.location.hash,'#secao');
    });
  }
});

test('Ficha conserva consulta automática para competência ausente ou explícita válida',async()=>{
  for(const [query,date] of [['','2026-07'],['&competencia=2026-06','2026-06']]){
    await withUrl(query,async()=>{
      const {nodes,calls,mount}=setup();
      await mount();
      assert.deepEqual(calls,[[date,cnpj]]);
      assert.equal(nodes['empresa-competencia'].value,date);
      assert.match(nodes['empresa-estado'].textContent,/Consulta concluída/);
    });
  }
});
