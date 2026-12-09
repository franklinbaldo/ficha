import test from 'node:test';
import assert from 'node:assert/strict';
import {mountCepSearch,mountStreetSearch} from '../static/js/cep-search.mjs';
const defer=()=>{let resolve;const promise=new Promise(r=>resolve=r);return {promise,resolve}};
class El {constructor(){this.value='';this.children=[];this.dataset={};this.events={};this.attrs={};} append(...xs){this.children.push(...xs)} replaceChildren(){this.children=[]} addEventListener(n,f){this.events[n]=f} setAttribute(n,v){this.attrs[n]=v} removeAttribute(n){delete this.attrs[n]} }
function harness(){
 const nodes={};for(const prefix of ['cep','logradouro'])for(const k of ['form','termo','enviar','estado','lista','uf','municipio','modo'])nodes[prefix+'-'+k]=new El();
 const doc={getElementById:id=>nodes[id],createElement:()=>new El()};
 const events=[], begun=defer(), releaseQuery=defer(), closing=defer(), releaseClose=defer();let engines=0;
 const setup=prefix=>{const get=k=>nodes[prefix+'-'+k];get('termo').value=prefix==='cep'?'01234567':'Av. São João';get('uf').value='SP';get('municipio').value='0012';get('modo').value='typed';
 const {onSubmit}=(prefix==='cep'?mountCepSearch:mountStreetSearch)({documentRef:doc,fetchDataset:async()=>({date:'2026-07',files:{enderecos:{url:'https://example.org/a.parquet',size:1,sha256:'a'.repeat(64)}}}),probeRange:async()=>{},createEngine:async()=>{const id=++engines;events.push('engine'+id);return {db:{id,terminate:async()=>{events.push('closing'+id);if(id===1){closing.resolve();await releaseClose.promise}events.push('closed'+id)}}}},attach:async()=>{},query:async(db,plan)=>{events.push([db.id,prefix,typeof plan==='string'?plan:plan.params]);if(db.id===1){begun.resolve();await releaseQuery.promise}return [{cnpj:'record'+db.id}]}});
 return {get,submit:()=>onSubmit({preventDefault(){}}),edit:(k,v)=>{get(k).value=v;get(k).events.input()},ids:()=>get('lista').children.map(el=>el.children[0].textContent)};};
 return {cep:setup('cep'),street:setup('logradouro'),events,begun,releaseQuery,closing,releaseClose};
}
async function finish(h,p){h.releaseQuery.resolve();await h.closing.promise;h.releaseClose.resolve();await p;}
for(const mode of ['cep','street'])test(mode+' reenvio após edição aguarda terminate e conserva só último envio',async()=>{const h=harness(),f=h[mode];const p=f.submit();await h.begun.promise;const k=mode==='cep'?'termo':'municipio';f.edit(k,mode==='cep'?'12345678':'0022');const enabled=f.get('enviar').attrs['aria-disabled'];await f.submit();f.edit(k,mode==='cep'?'87654321':'0033');await f.submit();await f.submit();h.releaseQuery.resolve();await h.closing.promise;const before=h.events.slice();const other=h[mode==='cep'?'street':'cep'];await other.submit();const otherStatus=other.get('estado').textContent;h.releaseClose.resolve();await p;assert.equal(enabled,undefined);assert.deepEqual(before.filter(x=>typeof x==='string'),['engine1','closing1']);assert.match(otherStatus,/Outra consulta/);assert.deepEqual(h.events.filter(x=>typeof x==='string'),['engine1','closing1','closed1','engine2','closing2','closed2']);assert.deepEqual(h.events.filter(Array.isArray).at(-1),[2,mode==='cep'?'cep':'logradouro',mode==='cep'?'87654321':['SP','0033','AVENIDA SAO JOAO']]);assert.deepEqual(f.ids(),['record2']);});
test('edição posterior sem envio cancela fila',async()=>{const h=harness(),f=h.cep,p=f.submit();await h.begun.promise;f.edit('termo','12345678');await f.submit();f.edit('termo','87654321');await finish(h,p);assert.deepEqual(f.ids(),[]);assert.equal(h.events.filter(Array.isArray).length,1);assert.match(f.get('estado').textContent,/CEP alterado/)});
test('envio inválido não dispara motor nem desaparece durante cleanup',async()=>{const h=harness(),f=h.street,p=f.submit();await h.begun.promise;f.edit('municipio','3550308');await f.submit();await finish(h,p);assert.equal(f.get('estado').dataset.kind,'error');assert.equal(h.events.filter(Array.isArray).length,1)});
test('envio duplicado sem edição não cria consulta',async()=>{const h=harness(),f=h.cep,p=f.submit();await h.begun.promise;await f.submit();await finish(h,p);assert.deepEqual(f.ids(),['record1']);assert.equal(h.events.filter(Array.isArray).length,1)});
test('alteração silenciosa depois de enfileirar impede consulta obsoleta',async()=>{const h=harness(),f=h.cep,p=f.submit();await h.begun.promise;f.edit('termo','12345678');await f.submit();f.get('termo').value='87654321';await finish(h,p);assert.deepEqual(f.ids(),[]);assert.equal(h.events.filter(Array.isArray).length,1)});

class AccessibleEl extends El {
 getAttribute(n){return this.attrs[n] ?? null}
}
function accessibleHarness(street, failTransport = false) {
 const prefix=street?'logradouro':'cep', keys=['form','termo','enviar','estado','lista','uf','municipio','modo'];
 const nodes=Object.fromEntries(keys.map(k=>[prefix+'-'+k,new AccessibleEl()]));
 const get=k=>nodes[prefix+'-'+k]; get('termo').value=street?'Av. São João':'01234567';
 get('uf').value='SP';get('municipio').value='0012';get('modo').value='typed';
 if(!street)get('termo').setAttribute('aria-describedby','cep-ajuda');
 let fetches=0;
 const {onSubmit}=(street?mountStreetSearch:mountCepSearch)({
  documentRef:{getElementById:id=>nodes[id],createElement:()=>new AccessibleEl()},
  fetchDataset:async()=>{fetches++;if(failTransport)throw Error('CORS');return null}
 });
 return {get,submit:()=>onSubmit({preventDefault(){}}),edit:(k,v)=>{get(k).value=v;get(k).events.input()},prefix,fetches:()=>fetches};
}
for(const [street,k,bad,good] of [[false,'termo','123','01234567'],[true,'termo','AB','Av. São João'],[true,'uf','XX','SP'],[true,'municipio','123','0012'],[true,'modo','bad','typed']]) {
 test('erro de endereço identifica campo '+(street?'logradouro':'cep')+'/'+k,async()=>{
  const h=accessibleHarness(street,true);
  h.edit(k,bad);await h.submit();
  assert.equal(h.fetches(),0);
  assert.equal(h.get(k).attrs['aria-invalid'],'true');
  assert.equal(h.get(k).attrs['aria-describedby'],street?h.prefix+'-estado':'cep-ajuda cep-estado');
  for(const other of ['termo','uf','municipio','modo'].filter(x=>x!==k))assert.equal(h.get(other).attrs['aria-invalid'],undefined);
  h.edit(k,good);
  assert.equal(h.get(k).attrs['aria-invalid'],undefined);
  assert.equal(h.get(k).attrs['aria-describedby'],street?undefined:'cep-ajuda');
  await h.submit();assert.equal(h.fetches(),1);assert.match(h.get('estado').textContent,/CORS/);
  assert.equal(h.get(k).attrs['aria-invalid'],undefined);
 });
}
test('falha do manifesto não atribui erro a campo de endereço',async()=>{
 const h=accessibleHarness(true);await h.submit();assert.equal(h.fetches(),1);
 assert.match(h.get('estado').textContent,/Manifesto ausente/);
 for(const k of ['termo','uf','municipio','modo'])assert.equal(h.get(k).attrs['aria-invalid'],undefined);
});
test('novo envio inválido sem input restaura descrição anterior e troca campo',async()=>{
 const h=accessibleHarness(true);h.get('uf').value='XX';await h.submit();
 h.get('uf').value='SP';h.get('municipio').value='123';await h.submit();
 assert.equal(h.get('uf').attrs['aria-invalid'],undefined);
 assert.equal(h.get('uf').attrs['aria-describedby'],undefined);
 assert.equal(h.get('municipio').attrs['aria-invalid'],'true');
 assert.equal(h.fetches(),0);
});

for(const street of [false,true]) test('zero de '+(street?'logradouro':'CEP')+' é limitado ao arquivo publicado; falha e sucesso permanecem distintos',async()=>{
 const prefix=street?'logradouro':'cep';
 const nodes=Object.fromEntries(['form','termo','enviar','estado','lista','uf','municipio','modo'].map(k=>[prefix+'-'+k,new El()]));
 const get=k=>nodes[prefix+'-'+k];get('termo').value=street?'Av. São João':'01234567';
 get('uf').value='SP';get('municipio').value='0012';get('modo').value='typed';
 let rows=[],fail=false,closed=0;
 const {onSubmit}=(street?mountStreetSearch:mountCepSearch)({
  documentRef:{getElementById:id=>nodes[id],createElement:()=>new El()},
  fetchDataset:async()=>({date:'2026-07',files:{enderecos:{url:'https://example.org/a.parquet',size:1,sha256:'a'.repeat(64)}}}),
  probeRange:async()=>{},createEngine:async()=>({db:{terminate:async()=>{closed++}}}),attach:async()=>{},
  query:async()=>{if(fail)throw Error('CORS');return rows}
 });
 const submit=()=>onSubmit({preventDefault(){}});
 await submit();assert.match(get('estado').textContent,/2026-07: nenhum resultado encontrado.*arquivo de endereços publicado.*não comprova ausência no cadastro integral/);
 assert.equal(get('estado').dataset.kind,'info');assert.equal(get('lista').children.length,0);
 if(street)assert.match(get('estado').textContent,/tipo da via pode estar ausente/);
 rows=[{cnpj:'row'}];await submit();assert.match(get('estado').textContent,/1 resultado encontrado/);
 assert.doesNotMatch(get('estado').textContent,/ausência no cadastro integral/);assert.equal(get('lista').children.length,1);
 fail=true;await submit();assert.match(get('estado').textContent,/indisponível: CORS.*não comprova ausência cadastral/);
 assert.doesNotMatch(get('estado').textContent,/nenhum resultado/);assert.equal(get('estado').dataset.kind,'error');assert.equal(closed,3);
});
