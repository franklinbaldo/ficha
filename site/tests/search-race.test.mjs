import test from 'node:test';
import assert from 'node:assert/strict';
import { mountSearch } from '../static/js/search-app.mjs';

class Element {
  constructor() { this.children = []; this.textContent = ''; this.listeners = {}; this.attributes = {}; this.dataset = {}; }
  setAttribute(name, value) { this.attributes[name] = value; }
  removeAttribute(name) { delete this.attributes[name]; }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; }
  addEventListener(type, cb) { this.listeners[type] = cb; }
  dispatch(type) { return this.listeners[type]?.({ preventDefault() {} }); }
}
function mockDOM() {
  const nodes = Object.fromEntries(['busca-form','busca-termo','busca-enviar',
    'consulta-estado','consulta-lista'].map(k => [k,new Element()]));
  return {nodes, documentRef:{
    getElementById:id=>nodes[id], createElement:()=>new Element(),
  }};
}
function deferred() {
  let resolve, reject;
  const promise = new Promise((ok,no)=>{resolve=ok;reject=no;});
  return {promise, resolve, reject};
}
const dataset = {date:'2026-07', files:{cnpjs:{url:'https://example.test/cnpjs.parquet',size:1}}};

for (const outcome of ['success', 'failure']) {
  test(`descarta resposta antiga após alterar entrada (resultado ${outcome})`, async () => {
    const {nodes,documentRef} = mockDOM();
    const waiting = deferred();
    const queries = [];
    mountSearch({documentRef, fetchDataset:async()=>dataset, probeRange:async()=>{},
      createEngine:async()=>({db:{},duckdb:{}}), attach:async()=>{},
      query:async (_,term)=> {
        queries.push(term);
        if (term==='EMPRESA A') return waiting.promise;
        return [{cnpj:'00000000E08G12',razao_social:'EMPRESA B',uf:'RO'}];
      },
    });
    nodes['busca-termo'].value='EMPRESA A';
    const pendingA = nodes['busca-form'].dispatch('submit');
    // Ensure the query for A is pending before changing the input.
    for (let i=0; i<10 && queries.length===0; i++) await Promise.resolve();
    assert.deepEqual(queries,['EMPRESA A']);
    nodes['busca-termo'].value='EMPRESA B';
    nodes['busca-termo'].dispatch('input');
    if(outcome==='success') waiting.resolve([{cnpj:'11222333000181',razao_social:'EMPRESA A',uf:'SP'}]);
    else waiting.reject(new Error('Erro da consulta A'));
    await pendingA;
    assert.equal(nodes['consulta-lista'].children.length,0, 'A não pode aparecer para entrada B');
    assert.match(nodes['consulta-estado'].textContent,/Termo alterado/);
    assert.notEqual(nodes['busca-enviar'].disabled,true);
    await nodes['busca-form'].dispatch('submit');
    assert.equal(nodes['consulta-lista'].children.length,1);
    assert.equal(nodes['consulta-lista'].children[0].children[0].textContent,'EMPRESA B');
    assert.deepEqual(queries,['EMPRESA A','EMPRESA B']);
  });
}

test('edição durante preparação da base impede consulta para CNPJ antigo', async () => {
  const {nodes,documentRef}=mockDOM();
  const initializing=deferred();
  let queried=0,fetched=0;
  mountSearch({documentRef,fetchDataset:async()=>{fetched++;return initializing.promise;},
    probeRange:async()=>{},createEngine:async()=>({db:{},duckdb:{}}),attach:async()=>{},
    query:async()=>{queried++;return [];},
  });
  nodes['busca-termo'].value='11222333000181';
  const pending=nodes['busca-form'].dispatch('submit');
  nodes['busca-termo'].value='00000000E08G12';
  nodes['busca-termo'].dispatch('input');
  initializing.resolve(dataset);
  await pending;
  assert.equal(queried,0);
  assert.equal(fetched,1);
  assert.match(nodes['consulta-estado'].textContent,/Termo alterado/);
  await nodes['busca-form'].dispatch('submit');
  assert.equal(queried,1);
  assert.equal(fetched,1, 'sessão válida deve ser reaproveitada');
});

for (const [label, rows] of [
  ['com resultado', [{cnpj:'00000000E08G12',razao_social:'EMPRESA A',uf:'RO'}]],
  ['sem resultado', []],
]) {
  test(`editar entrada limpa estado de busca concluída ${label}, sem I/O extra`, async () => {
    const {nodes,documentRef}=mockDOM();
    let fetches=0,queries=0;
    mountSearch({documentRef,
      fetchDataset:async()=>{fetches++;return dataset;},
      probeRange:async()=>{},
      createEngine:async()=>({db:{},duckdb:{}}),
      attach:async()=>{},
      query:async()=>{queries++;return rows;},
    });
    nodes['busca-termo'].value='EMPRESA A';
    await nodes['busca-form'].dispatch('submit');
    assert.match(nodes['consulta-estado'].textContent,/Competência 2026-07/);
    assert.equal(nodes['consulta-lista'].children.length, rows.length);
    nodes['busca-termo'].value='EMPRESA B';
    nodes['busca-termo'].dispatch('input');
    assert.equal(nodes['consulta-lista'].children.length,0);
    assert.match(nodes['consulta-estado'].textContent,/Termo alterado.*Pesquise novamente/);
    const announcement=nodes['consulta-estado'].textContent;
    nodes['busca-termo'].value='EMPRESA BC';
    nodes['busca-termo'].dispatch('input');
    assert.equal(nodes['consulta-estado'].textContent,announcement,
      'não repetir anúncio da região viva a cada tecla');
    assert.deepEqual([fetches,queries],[1,1], 'editar não dispara fetch, WASM ou consulta');
    await nodes['busca-form'].dispatch('submit');
    assert.deepEqual([fetches,queries],[1,2], 'consulta nova mantém sessão reutilizável');
  });
}

test('erro de transporte não permanece atribuído a outro termo após editar', async () => {
  const {nodes,documentRef}=mockDOM();
  let requests=0;
  mountSearch({documentRef,fetchDataset:async()=>{requests++;throw Error('Falha CORS');}});
  nodes['busca-termo'].value='00000000E08G12';
  await nodes['busca-form'].dispatch('submit');
  assert.match(nodes['consulta-estado'].textContent,/Falha CORS/);
  nodes['busca-termo'].value='11222333000181';
  nodes['busca-termo'].dispatch('input');
  assert.match(nodes['consulta-estado'].textContent,/Termo alterado.*Pesquise novamente/);
  const message=nodes['consulta-estado'].textContent;
  nodes['busca-termo'].value='11222333000182';
  nodes['busca-termo'].dispatch('input');
  assert.equal(nodes['consulta-estado'].textContent,message, 'região viva não deve repetir a cada tecla');
  assert.equal(requests,1,'digitação não abre consulta nem WASM');
  await nodes['busca-form'].dispatch('submit');
  assert.equal(requests,2,'o novo termo ainda permite uma tentativa explícita');
  assert.match(nodes['consulta-estado'].textContent,/Falha CORS/);
});

test('erro de validação e manifesto ausente são feedbacks obsoletos após editar', async () => {
  const {nodes,documentRef}=mockDOM();
  let requests=0;
  mountSearch({documentRef,fetchDataset:async()=>{requests++;return null;}});
  nodes['busca-termo'].value='ab';
  await nodes['busca-form'].dispatch('submit');
  assert.match(nodes['consulta-estado'].textContent,/ao menos três/);
  nodes['busca-termo'].value='abc';
  nodes['busca-termo'].dispatch('input');
  assert.match(nodes['consulta-estado'].textContent,/Termo alterado/);
  assert.equal(requests,0);
  await nodes['busca-form'].dispatch('submit');
  assert.match(nodes['consulta-estado'].textContent,/manifesto ausente/);
  nodes['busca-termo'].value='abcd';
  nodes['busca-termo'].dispatch('input');
  assert.match(nodes['consulta-estado'].textContent,/Termo alterado/);
  assert.equal(requests,1,'a edição não faz retry automático');
});

test('links analíticos preservam competência da sessão, não a do catálogo futuro', async () => {
  for (const [date,variant] of [
    ['2026-04','absent'],['2026-06','full'],['2026-07','full'],
    ['2026-07','missing'],['2026-07','duplicate'],['2026-07','wrong-url'],
    ['2026-07','wrong-wire'],
  ]) {
    const shards=['33','11'].map(shard=>({shard,
      url:'https://archive.org/download/ficha-'+date+'/companies-'+shard+'.zip'}));
    if(variant==='missing') shards.shift();
    if(variant==='duplicate') shards.push({...shards[0]});
    if(variant==='wrong-url') shards[0].url=shards[1].url;
    const files={...dataset.files};
    if(variant!=='absent') files.companies={shard_by:'cnpj_base_prefix_2',
      schema_version:variant==='wrong-wire'?'1.1.0':'1.0.0',shards};
    const {nodes,documentRef}=mockDOM();
    let fetches=0, queries=0;
    const routes=[];
    mountSearch({documentRef, openNumericFicha:url=>routes.push(url),
      fetchDataset:async()=>({...dataset,files,date:++fetches===1?date:'2026-08'}),
      probeRange:async()=>{},createEngine:async()=>({db:{},duckdb:{}}),
      attach:async()=>{},query:async()=>{queries++;return [
        {cnpj:'33.000.167/0001-01'},{cnpj:'11.222.333/0001-81'},{cnpj:'00000000E08G12'},
      ];},
    });
    for(const term of ['EMPRESA A','EMPRESA B']){
      nodes['busca-termo'].value=term;
      nodes['busca-termo'].dispatch('input');
      await nodes['busca-form'].dispatch('submit');
      assert.ok(nodes['consulta-estado'].textContent.startsWith('Competência '+date+':'));
      const rows=nodes['consulta-lista'].children;
      for(const [i,cnpj] of ['33000167000101','11222333000181'].entries()){
        const link=rows[i].children[1].children[1];
        const url=new URL(link.href,'https://example.org');
        const available=variant==='full' || (i===1 && ['missing','duplicate','wrong-url'].includes(variant));
        assert.equal(url.pathname,available?'/ficha/empresa/':'/ficha/acervo/');
        assert.equal(url.searchParams.get('cnpj'),available?cnpj:null);
        assert.equal(link.textContent,available?'Abrir ficha':'Consultar acervo (ficha sem índice compatível)');
        assert.ok(link.attributes['aria-label'].includes(cnpj));
        assert.deepEqual(url.searchParams.getAll('competencia'),[date]);
      }
      assert.equal(rows[2].children[1].children.length,0);
    }
    assert.deepEqual([fetches,queries],[1,2]);
    nodes['busca-termo'].value='33000167000101';
    await nodes['busca-form'].dispatch('submit');
    assert.deepEqual(routes,['/ficha/empresa/?cnpj=33000167000101']);
    assert.deepEqual([fetches,queries],[1,2]);
  }
});

for (const phase of ['attach', 'query']) {
  for (const mode of ['dispose', 'dispose rejects', 'legacy terminate']) {
    test('recupera sessão nominal após falha de '+phase+' / '+mode, async () => {
      const {nodes,documentRef}=mockDOM();
      const primary=Error('primary '+phase), events=[];
      let created=0, fetched=0;
      mountSearch({documentRef,fetchDataset:async()=>{fetched++;return dataset;},
        probeRange:async()=>{},createEngine:async()=>{
          const id=++created;events.push('create '+id);
          const close=async()=>{events.push('close '+id);if(mode==='dispose rejects')throw Error('secondary');};
          return {db:{id,terminate:close},duckdb:{},...(mode==='legacy terminate'?{}:{dispose:close})};
        },
        attach:async db=>{if(db.id===1&&phase==='attach')throw primary;},
        query:async db=>{if(db.id===1&&phase==='query')throw primary;return [{cnpj:'33000167000101'}];}
      });
      nodes['busca-termo'].value='Empresa Alfa';
      await nodes['busca-form'].dispatch('submit');
      assert.match(nodes['consulta-estado'].textContent,new RegExp('primary '+phase));
      assert.equal(nodes['busca-enviar'].attributes['aria-disabled'],undefined);
      await nodes['busca-form'].dispatch('submit');
      assert.match(nodes['consulta-estado'].textContent,/1 resultado encontrado/);
      assert.deepEqual(events,['create 1','close 1','create 2']);
      assert.deepEqual([created,fetched],[2,2]);
      await nodes['busca-form'].dispatch('submit');
      assert.deepEqual([created,fetched],[2,2]);
    });
  }
}
test('busca nominal informa limite sem alegar total de resultados',async()=>{
  const {nodes,documentRef}=mockDOM();
  let count=20;
  mountSearch({documentRef,fetchDataset:async()=>dataset,probeRange:async()=>{},
    createEngine:async()=>({db:{},duckdb:{}}),attach:async()=>{},
    query:async()=>Array.from({length:count},()=>({cnpj:'33000167000101'}))});
  nodes['busca-termo'].value='Empresa Alfa';
  await nodes['busca-form'].dispatch('submit');
  assert.match(nodes['consulta-estado'].textContent,/20 resultados exibidos.*pode haver mais/);
  count=19;
  await nodes['busca-form'].dispatch('submit');
  assert.match(nodes['consulta-estado'].textContent,/19 resultados encontrados/);
});
