import test from 'node:test';
import assert from 'node:assert/strict';
import { normalizeCep, queryByCep, mountCepSearch } from '../static/js/cep-search.mjs';

test('CEP textual exato conserva zero inicial e rejeita curingas', () => {
  for (const value of ['01234-567','01234567']) assert.equal(normalizeCep(value),'01234567');
  for (const value of ['01234%567','0123456','012345678','12345-67x',''])
    assert.equal(normalizeCep(value),null);
});

test('consulta parametrizada, limite mais sentinela e fechamento', async () => {
  const events = [];
  const db = {connect:async()=>({
    prepare:async sql=>{
      assert.match(sql,/FROM enderecos WHERE cep = \?/);
      assert.match(sql,/LIMIT 51$/);
      return {query:async cep=>{events.push(cep);return {toArray:()=>[{toJSON:()=>({cep})}]};},
        close:async()=>events.push('stmt')};
    },close:async()=>events.push('conn')})};
  assert.deepEqual(await queryByCep(db,'01234567'),[{cep:'01234567'}]);
  assert.deepEqual(events,['01234567','stmt','conn']);
  await assert.rejects(()=>queryByCep(db,'01234%567'),/CEP inválido/);
});

class Element {
  constructor(){this.children=[];this.dataset={};this.textContent='';this.value='';}
  append(...nodes){this.children.push(...nodes);}
  replaceChildren(){this.children=[];}
  setAttribute(){}
  removeAttribute(){}
  addEventListener(type,cb){this[type]=cb;}
}
const companies = date => ({
  shard_by:'cnpj_base_prefix_2', schema_version:'1.0.0',
  shards:[{shard:'33',url:'https://archive.org/download/ficha-'+date+'/companies-33.zip'}],
});
const harness=overrides=>{
  const nodes=Object.fromEntries(['cep-form','cep-termo','cep-enviar','cep-estado','cep-lista'].map(k=>[k,new Element()]));
  const file={url:'https://example.org/addresses.parquet',size:123,sha256:'a'.repeat(64)};
  const events=[];
  const {onSubmit}=mountCepSearch({
    documentRef:{getElementById:id=>nodes[id],createElement:()=>new Element()},
    fetchDataset:async()=>{events.push('manifest');return {date:'2026-07',files:{enderecos:file,companies:companies('2026-07')}};},
    probeRange:async args=>{events.push(args);},
    createEngine:async()=>{events.push('engine');return {db:{terminate:async()=>events.push('close')}};},
    attach:async()=>events.push('attach'),
    query:async(_,cep)=>{events.push(cep);return [{cnpj:'33000167000101',cep,logradouro_normalizado:'<b>RUA A</b>'}];},
    ...overrides,
  });
  const submit=async value=>{nodes['cep-termo'].value=value;await onSubmit({preventDefault(){}});};
  return {nodes,events,submit,file};
};

test('handler consulta somente arquivo de endereços e renderiza texto',async()=>{
  const {nodes,events,submit,file}=harness();
  await submit('123');
  assert.deepEqual(events,[]);
  await submit('01234-567');
  assert.deepEqual(events,['manifest',{url:file.url,size:file.size},'engine','attach','01234567','close']);
  assert.match(nodes['cep-estado'].textContent,/2026-07: 1 resultado/);
  assert.equal(nodes['cep-lista'].children[0].children[1].textContent,'<b>RUA A</b> · 01234567');
  assert.equal(nodes['cep-lista'].children[0].children[1].children[1].href,'/ficha/empresa/?cnpj=33000167000101&competencia=2026-07');
});

test('falha Range não inicia WASM e não simula zero resultados',async()=>{
  const {nodes,events,submit}=harness({probeRange:async()=>{throw Error('CORS');}});
  await submit('01234567');
  assert.deepEqual(events,['manifest']);
  assert.equal(nodes['cep-estado'].dataset.kind,'error');
  assert.match(nodes['cep-estado'].textContent,/CORS.*não comprova ausência/);
});

test('zero, truncamento e ausência do arquivo são distintos',async()=>{
  let rows=[];
  const {nodes,submit}=harness({query:async()=>rows});
  await submit('01234567');
  assert.match(nodes['cep-estado'].textContent,/nenhum resultado/);
  rows=Array.from({length:51},()=>({cnpj:'123',cep:'01234567'}));
  await submit('01234567');
  assert.equal(nodes['cep-lista'].children.length,50);
  assert.match(nodes['cep-estado'].textContent,/há outros registros/);
  const missing=harness({fetchDataset:async()=>({date:'2026-07',files:{}})});
  await missing.submit('01234567');
  assert.match(missing.nodes['cep-estado'].textContent,/não declara o arquivo/);
});

test('edição durante consulta impede resultado obsoleto',async()=>{
  let finish,started;
  const begun=new Promise(resolve=>{started=resolve;});
  const {nodes,events,submit}=harness({query:async()=>{started();return new Promise(resolve=>{finish=resolve;});}});
  const pending=submit('01234567');
  await begun;
  nodes['cep-termo'].value='99999999';
  nodes['cep-termo'].input();
  finish([{cnpj:'123'}]);
  await pending;
  assert.equal(nodes['cep-lista'].children.length,0);
  assert.match(nodes['cep-estado'].textContent,/CEP alterado/);
  assert.equal(events.at(-1),'close');
});

test('link preserva a competência consultada mesmo que current avance', async () => {
  let date = '2026-06';
  const h = harness({fetchDataset: async () => ({date, files:{enderecos:{
    url:'https://example.org/addresses.parquet',size:123,sha256:'a'.repeat(64),
  },companies:companies(date)}})});
  await h.submit('01234567');
  date = '2026-07';
  const link = h.nodes['cep-lista'].children[0].children[1].children[1];
  assert.equal(link.href,'/ficha/empresa/?cnpj=33000167000101&competencia=2026-06');
  await h.submit('01234567');
  assert.equal(h.nodes['cep-lista'].children[0].children[1].children[1].href,
    '/ficha/empresa/?cnpj=33000167000101&competencia=2026-07');
});

test('CEP offers only a manifest-declared ficha or same-month acervo', async () => {
  const date = '2026-07';
  const file = {url:'https://example.org/addresses.parquet',size:123,sha256:'a'.repeat(64)};
  for (const [layer,available] of [
    [companies(date),true],
    [undefined,false],
    [{...companies(date),shards:[]},false],
    [{...companies(date),shards:[...companies(date).shards,...companies(date).shards]},false],
    [companies('2026-06'),false],
    [{...companies(date),schema_version:'1.1.0'},false],
  ]) {
    const h = harness({fetchDataset:async()=>({date,files:{enderecos:file,companies:layer}}),
      query:async()=>[{cnpj:'33000167000101'},{cnpj:'00000000E08G12'}]});
    await h.submit('01234567');
    const [numeric,alpha]=h.nodes['cep-lista'].children;
    assert.equal(numeric.children[1].children[1].href, available
      ? '/ficha/empresa/?cnpj=33000167000101&competencia='+date
      : '/ficha/acervo/?competencia='+date);
    assert.equal(alpha.children[1].children.length,0);
    assert.deepEqual(h.events,[{url:file.url,size:file.size},'engine','attach','close']);
    assert.match(h.nodes['cep-estado'].textContent,/2026-07: 2 resultados/);
  }
});
