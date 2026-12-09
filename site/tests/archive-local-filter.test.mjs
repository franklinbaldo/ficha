import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {mountArchive,renderArchiveSelection} from '../static/js/pages.mjs';

class FakeElement {
  constructor(tag='div') {
    this.tag=tag;
    this.children=[];
    this.textContent='';
    this.value='';
    this.disabled=false;
    this.dataset={};
    this.attributes={};
    this.listeners=new Map();
    this.focused=false;
  }
  append(child) {
    this.children.push(child);
    if(this.tag==='select' && this.children.length===1) this.value=child.value;
  }
  replaceChildren() {
    this.children=[];
    this.textContent='';
    if(this.tag==='select') this.value='';
  }
  get options() { return this.children; }
  addEventListener(event,callback) { this.listeners.set(event,callback); }
  setAttribute(key,value) { this.attributes[key]=value; }
  removeAttribute(key) { delete this.attributes[key]; }
  focus() { this.focused=true; }
}

function documentWith(ids=[]) {
  const nodes=new Map(ids.map(id=>[id,new FakeElement(
    id==='acervo-competencia'?'select':id==='acervo-filtro'?'input':'div'
  )]));
  return {
    createElement:tag=>new FakeElement(tag),
    getElementById:id=>nodes.get(id)??null,
    at:id=>nodes.get(id),
  };
}
function descendants(node) {
  return [node,...node.children.flatMap(descendants)];
}
const ARCHIVE_IDS=['acervo-competencia','acervo-resultado','acervo-estado',
  'acervo-competencias','acervo-filtro','acervo-contagem','acervo-limpar'];

function manifest() {
  const shards=Array.from({length:100},(_,i)=>({
    shard:String(i).padStart(2,'0'),
    size:500+i,
    sha256:'a'.repeat(64),
    url:'https://archive.org/download/example/companies-'+i+'.zip',
  }));
  return {current:'2026-07',snapshots:[
    {date:'2026-06',files:{cnpjs:{size:12,url:'https://archive.org/download/old/cnpjs.zip'}}},
    {date:'2026-07',files:{
      companies:{shards},
      partners:{shards:Array.from({length:7},(_,i)=>({
        shard:String(i).padStart(2,'0'),size:i+1,
        url:'https://archive.org/download/example/partners-'+i+'.zip',
      }))},
      cnpjs:{size:11,url:'javascript:alert(1)'},
    }},
  ]};
}

async function withUrl(fn) {
  const location=globalThis.location,history=globalThis.history;
  globalThis.location=new URL('https://franklinbaldo.github.io/ficha/acervo/?origem=teste');
  globalThis.history={replaceState(_state,_title,url) { globalThis.location=new URL(String(url)); }};
  try { await fn(); }
  finally {
    if(location===undefined) delete globalThis.location;
    else globalThis.location=location;
    if(history===undefined) delete globalThis.history;
    else globalThis.history=history;
  }
}

test('Acervo filtra somente chave, sem perder totais, digest ou URL segura',()=>{
  const doc=documentWith(), root=new FakeElement();
  const data=manifest();
  assert.deepEqual(renderArchiveSelection(doc,root,data,'2026-07','COMPANIES/00'),
    {shown:1,total:108});
  const nodes=descendants(root);
  const summaries=nodes.filter(node=>node.tag==='summary');
  assert.equal(summaries.length,1);
  const row=summaries[0].children[0];
  assert.equal(row.className,'archive-summary-row');
  assert.equal(row.children[0].tag,'strong');
  assert.equal(row.children[0].textContent,'companies/00');
  assert.equal(row.children[1].className,'archive-summary-size');
  assert.equal(row.children[1].textContent,'500 B');
  assert.equal(nodes.filter(node=>node.tag==='code').length,1);
  assert.match(nodes.find(node=>node.tag==='code').textContent,/^SHA-256 declarado: a{64}$/);
  assert.equal(nodes.find(node=>node.tag==='a').href,
    'https://archive.org/download/example/companies-0.zip');
  assert.equal(nodes.find(node=>node.tag==='a').textContent,
    'Abrir arquivo indicado no catálogo: companies/00');
  assert.ok(nodes.every(node=>!/repositório de origem/i.test(node.textContent)),
    'destino no Internet Archive não prova origem institucional');
  renderArchiveSelection(doc,root,data,'2026-07','companies/0');
  const filteredLinks=descendants(root).filter(node=>node.tag==='a');
  assert.equal(filteredLinks.length,10);
  assert.equal(new Set(filteredLinks.map(node=>node.textContent)).size,10,
    'nomes dos links filtrados precisam ser únicos na lista assistiva');
  assert.ok(filteredLinks.every(node=>node.textContent.startsWith('Abrir arquivo indicado no catálogo: companies/')));
  assert.equal(nodes.find(node=>node.tag==='div' &&
    node.children[0]?.textContent==='108 arquivos declarados').children[0].textContent,
    '108 arquivos declarados');
  assert.deepEqual(renderArchiveSelection(doc,root,data,'2026-07','nome-inexistente'),
    {shown:0,total:108});
  assert.equal(descendants(root).filter(node=>node.tag==='details').length,0);
  assert.ok(descendants(root).some(node=>/Nenhum arquivo corresponde ao filtro/.test(node.textContent)));
  assert.deepEqual(renderArchiveSelection(doc,root,data,'2026-07','cnpjs'),
    {shown:1,total:108});
  assert.equal(descendants(root).filter(node=>node.tag==='a').length,0,
    'URL javascript não vira link mesmo após filtro');
});

test('Acervo filtra sem GET/alteração da URL, anuncia X/Y e restaura foco ao limpar',async()=>{
  await withUrl(async()=>{
    let loads=0;
    const doc=documentWith(ARCHIVE_IDS);
    await mountArchive(doc,{loadManifest:async()=>{loads++;return manifest();}});
    const input=doc.at('acervo-filtro'), count=doc.at('acervo-contagem');
    const clear=doc.at('acervo-limpar'), select=doc.at('acervo-competencia');
    assert.equal(count.textContent,'108 de 108 arquivos exibidos');
    assert.equal(input.disabled,false);
    assert.equal(select.disabled,false,'competência liberada após carregar catálogo');
    assert.deepEqual(select.options.map(item=>item.textContent),
      ['2026-07','2026-06'],
      'rótulos de data cabem no seletor mesmo com ampliação de texto');
    assert.equal(doc.at('acervo-estado').textContent,
      '2 competências declaradas no manifesto publicado.');
    assert.ok(descendants(doc.at('acervo-competencias')).some(n=>n.textContent==='Referência'),
      'identificação de referência continua visível na lista após abreviar opções');
    assert.equal(clear.disabled,true);
    const originalUrl=globalThis.location.href;
    input.value='PARTNERS/0';
    input.listeners.get('input')();
    assert.equal(count.textContent,'7 de 108 arquivos exibidos');
    assert.equal(descendants(doc.at('acervo-resultado')).filter(n=>n.tag==='details').length,7);
    assert.equal(clear.disabled,false);
    assert.equal(globalThis.location.href,originalUrl,'filtro é local, não entra no deep link');
    assert.equal(loads,1,'filtro não refaz a leitura do manifesto');
    input.value='sem-resultados';
    input.listeners.get('input')();
    assert.equal(count.textContent,'0 de 108 arquivos exibidos');
    clear.listeners.get('click')();
    assert.equal(input.value,'');
    assert.equal(count.textContent,'108 de 108 arquivos exibidos');
    assert.equal(input.focused,true);
    assert.equal(clear.disabled,true);
    input.value='companies/00';
    select.value='2026-06';
    select.listeners.get('change')();
    assert.equal(input.value,'','troca de competência elimina filtro antigo');
    assert.equal(count.textContent,'1 de 1 arquivo exibido');
    assert.equal(new URL(globalThis.location).searchParams.get('competencia'),'2026-06');
    assert.equal(new URL(globalThis.location).searchParams.get('origem'),'teste');
    assert.equal(loads,1);
  });
});

test('Acervo preserva estado sem arquivos e não confunde filtro com ausência da competência',()=>{
  const doc=documentWith(),root=new FakeElement();
  const data={current:'2026-07',snapshots:[{date:'2026-07',files:{}}]};
  assert.deepEqual(renderArchiveSelection(doc,root,data,'2026-07','qualquer'),
    {shown:0,total:0});
  assert.ok(descendants(root).some(node=>node.textContent==='Nenhum arquivo listado nesta competência.'));
});

test('Acervo flexiona corretamente uma competência declarada',async()=>{
  await withUrl(async()=>{
    const doc=documentWith(ARCHIVE_IDS);
    const data={current:'2026-07',snapshots:[{date:'2026-07',files:{}}]};
    await mountArchive(doc,{loadManifest:async()=>data});
    assert.equal(doc.at('acervo-estado').textContent,
      '1 competência declarada no manifesto publicado.');
    assert.equal(doc.at('acervo-competencia').options[0].textContent,
      '2026-07');
  });
});

test('Acervo falha fechado no carregamento: estado anunciado e controles desativados',async()=>{
  await withUrl(async()=>{
    const doc=documentWith(ARCHIVE_IDS);
    let rejectLoad;
    const pending=new Promise((_,reject)=>{rejectLoad=reject;});
    const mounting=mountArchive(doc,{loadManifest:()=>pending});
    const filter=doc.at('acervo-filtro'), clear=doc.at('acervo-limpar');
    const select=doc.at('acervo-competencia');
    const count=doc.at('acervo-contagem'), state=doc.at('acervo-estado');
    assert.equal(select.disabled,true,'competência começa desativada enquanto aguarda manifesto');
    assert.equal(filter.disabled,true,'filtro deve iniciar indisponível');
    assert.equal(clear.disabled,true,'limpar deve iniciar indisponível');
    rejectLoad(new Error('falha simulada de manifesto'));
    await mounting;
    assert.equal(select.disabled,true,'competência permanece inativa se manifesto rejeita');
    assert.notEqual(select.attributes['aria-invalid'],'true');
    assert.equal(filter.disabled,true);
    assert.equal(clear.disabled,true);
    assert.equal(count.textContent,'Lista de arquivos indisponível: filtro desativado.');
    assert.equal(count.dataset.kind,'error');
    assert.match(state.textContent,/Não foi possível abrir o acervo: falha simulada de manifesto/);
    assert.equal(filter.listeners.has('input'),false);
    assert.equal(clear.listeners.has('click'),false);
    assert.equal(descendants(doc.at('acervo-resultado')).filter(n=>n.tag==='details').length,0);
  });
});

test('Fonte SSG fornece rótulo, contagem viva e limpeza acessíveis',()=>{
  const html=readFileSync(new URL('../content/acervo.md',import.meta.url),'utf8');
  assert.match(html,/<label for="acervo-filtro">Filtrar arquivos desta competência<\/label>/);
  assert.match(html,/<select id="acervo-competencia" disabled><\/select>/);
  assert.match(html,/<input id="acervo-filtro"[^>]* disabled \/>/);
  assert.match(html,/<button type="button" id="acervo-limpar"[^>]* disabled>/);
  assert.match(html,/<p id="acervo-contagem" role="status" aria-live="polite" aria-atomic="true"/);
  assert.match(html,/<div id="acervo-resultado" role="region" aria-label="Arquivos declarados no manifesto"><\/div>/);
});

test('Acervo não substitui competência explícita inválida ou duplicada',async()=>{
  for(const query of ['competencia=2025-01','competencia=',
    'competencia=banana','competencia=2026-06&competencia=2026-07',
    'competencia=2026-06&%63ompetencia=2026-06']){
    await withUrl(async()=>{
      globalThis.location=new URL(globalThis.location.href+'&'+query+'#secao');
      const original=globalThis.location.href;
      let loads=0;
      const doc=documentWith(ARCHIVE_IDS);
      await mountArchive(doc,{loadManifest:async()=>{loads++;return manifest();}});
      const select=doc.at('acervo-competencia'), filter=doc.at('acervo-filtro');
      assert.equal(select.value,'');
      assert.equal(select.attributes['aria-invalid'],'true');
      assert.equal(select.attributes['aria-describedby'],'acervo-estado');
      assert.equal(select.disabled,false);
      assert.equal(filter.disabled,true);
      assert.equal(doc.at('acervo-limpar').disabled,true);
      assert.equal(doc.at('acervo-estado').dataset.kind,'error');
      assert.match(doc.at('acervo-estado').textContent,/inválida ou ambígua/);
      assert.equal(descendants(doc.at('acervo-resultado')).filter(n=>n.tag==='details').length,0);
      assert.equal(globalThis.location.href,original);
      select.value='2026-06';
      select.listeners.get('change')();
      assert.equal(select.attributes['aria-invalid'],'false');
      assert.equal(select.attributes['aria-describedby'],undefined);
      assert.equal(filter.disabled,false);
      assert.equal(doc.at('acervo-estado').dataset.kind,'info');
      assert.equal(doc.at('acervo-contagem').textContent,'1 de 1 arquivo exibido');
      assert.deepEqual(globalThis.location.searchParams.getAll('competencia'),['2026-06']);
      assert.equal(globalThis.location.searchParams.get('origem'),'teste');
      assert.equal(globalThis.location.hash,'#secao');
      assert.equal(loads,1);
    });
  }
});

test('Acervo respeita competência histórica explícita válida',async()=>{
  await withUrl(async()=>{
    globalThis.location.searchParams.set('competencia','2026-06');
    const doc=documentWith(ARCHIVE_IDS);
    await mountArchive(doc,{loadManifest:async()=>manifest()});
    assert.equal(doc.at('acervo-competencia').value,'2026-06');
    assert.equal(doc.at('acervo-competencia').attributes['aria-invalid'],'false');
    assert.equal(doc.at('acervo-competencia').attributes['aria-describedby'],undefined);
    assert.equal(doc.at('acervo-contagem').textContent,'1 de 1 arquivo exibido');
    assert.equal(doc.at('acervo-filtro').disabled,false);
    assert.equal(doc.at('acervo-estado').dataset.kind,'info');
  });
});
