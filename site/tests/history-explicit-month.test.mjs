import test from 'node:test';
import assert from 'node:assert/strict';
import {mountHistory,renderHistoryComparison} from '../static/js/history.mjs';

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

test('História seleciona par cronológico em torno da referência comparável',async()=>{
  const dates=['2026-05','2026-06','2026-07','2026-08'];
  for(const [current,available,expected] of [
    [dates[3],dates,[dates[2],dates[3]]],
    [dates[2],dates,[dates[1],dates[2]]],
    [dates[1],dates,[dates[0],dates[1]]],
    [dates[0],dates,[dates[0],dates[1]]],
    [dates[0],dates.slice(0,2),[dates[0],dates[1]]],
    [dates[3],dates.slice(0,3),[dates[1],dates[2]]],
    [dates[0],dates.slice(1),[dates[2],dates[3]]],
    [dates[2],[dates[0],dates[2],dates[3]],[dates[0],dates[2]]],
  ]){
    await withUrl('',async()=>{
      const {nodes,doc}=fixture(),calls=[];
      const original=globalThis.location.href;
      const catalogue={current,snapshots:dates.map(date=>({date,files:available.includes(date)
        ? {companies:{shard_by:'cnpj_base_prefix_2',shards:[]}} : {}}))};
      await mountHistory(doc,{loadManifest:async()=>catalogue,lookup:async(_m,date,id)=>{
        calls.push([date,id]);return {date,cnpj:id,state:'found',data:{cnpj:id}};
      }});
      assert.deepEqual([nodes['historia-inicio'].value,nodes['historia-fim'].value],expected,current);
      for(const key of ['inicio','fim']){
        const references=nodes['historia-'+key].options
          .filter(o=>o.textContent.endsWith(' · referência')).map(o=>o.value);
        assert.deepEqual(references,available.includes(current)?[current]:[],current);
      }
      const timelineReferences=nodes['historia-competencias'].children
        .filter(li=>li.children.some(child=>child.textContent==='Referência do manifesto'))
        .map(li=>li.children[0].textContent);
      assert.deepEqual(timelineReferences,[current]);
      assert.equal(globalThis.location.href,original);
      await nodes['historia-form'].listeners.get('submit')({preventDefault(){}});
      assert.deepEqual(calls,expected.map(date=>[date,cnpj]));
    });
  }
});

test('História recusa CNPJ repetido e permite correção sem mudar competências',async()=>{
  for(const duplicate of ['&cnpj=00000000000191','&%63npj='+cnpj,'&cnpj=']){
    await withUrl('&de=2026-06&ate=2026-07'+duplicate,async()=>{
      const {nodes,doc}=fixture(),calls=[];
      const original=globalThis.location.href;
      await mountHistory(doc,{loadManifest:async()=>manifest(),lookup:async(_m,date,id)=>{
        calls.push([date,id]);return {date,cnpj:id,state:'found',data:{cnpj:id}};
      }});
      const input=nodes['historia-cnpj'],state=nodes['historia-estado'];
      const submit=()=>nodes['historia-form'].listeners.get('submit')({preventDefault(){}});
      assert.equal(input.value,'');
      assert.equal(state.dataset.kind,'error');
      assert.match(state.textContent,/CNPJ solicitado ambíguo/);
      assert.equal(globalThis.location.href,original);
      await submit();
      assert.deepEqual(calls,[]);
      assert.equal(globalThis.location.href,original);
      assert.match(state.textContent,/CNPJ solicitado ambíguo/);
      input.value=cnpj;
      input.listeners.get('input')();
      await submit();
      assert.deepEqual(calls,[['2026-06',cnpj],['2026-07',cnpj]]);
      assert.deepEqual(globalThis.location.searchParams.getAll('cnpj'),[cnpj]);
      assert.equal(globalThis.location.searchParams.get('de'),'2026-06');
      assert.equal(globalThis.location.searchParams.get('ate'),'2026-07');
      assert.equal(globalThis.location.searchParams.get('origem'),'teste');
      assert.equal(globalThis.location.hash,'#secao');
    });
  }
});

test('História indica diferenças por texto, inclusive quando os valores exibidos coincidem',()=>{
  const {doc}=fixture(),parent=new Element('main');
  renderHistoryComparison(doc,parent,
    {date:'2026-06',state:'found',data:{razao_social:'Antes',nome_fantasia:null,uf:'RO',opcao_simples:false,capital_social:0}},
    {date:'2026-07',state:'found',data:{razao_social:'Depois',nome_fantasia:'',uf:'RO',opcao_simples:true,capital_social:0}});
  const all=(node,tag)=>[...(node.tag===tag?[node]:[]),...node.children.flatMap(c=>all(c,tag))];
  const rows=all(parent,'tr').slice(1);
  for(const [label,oldValue,newValue,marker] of [
    ['Razão social','Antes','Depois',' · Diferença observada'],
    ['Nome fantasia','Não informado','Não informado',' · Valores observados diferentes; exibição igual'],
    ['UF','RO','RO',null],
    ['Opção pelo Simples','Não','Sim',' · Diferença observada'],
    ['Capital social (valor cadastral)','0','0',null],
  ]){
    const r=rows.find(row=>row.children[0].textContent===label);
    assert.ok(r,label);
    assert.equal(r.children.length,3);
    assert.equal(r.children[0].attributes.scope,'row');
    assert.equal(r.children[1].textContent,oldValue);
    assert.equal(r.children[2].textContent,newValue);
    assert.equal(r.children[0].children[0]?.textContent??null,marker);
    assert.equal(r.className==='changed',marker!==null);
  }
});
