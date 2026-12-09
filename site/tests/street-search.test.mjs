import test from 'node:test';
import assert from 'node:assert/strict';
import {DatabaseSync} from 'node:sqlite';
import {mountCepSearch,mountStreetSearch,queryByCep,queryAddresses} from '../static/js/cep-search.mjs';
class El { constructor(){this.value='';this.children=[];this.dataset={};this.events={};} append(...xs){this.children.push(...xs)} replaceChildren(){this.children=[]} addEventListener(n,f){this.events[n]=f} setAttribute(){} removeAttribute(){} }
const db=new DatabaseSync(':memory:');
db.function('contains',{deterministic:true},(s,t)=>s===null?null:Number(s.includes(t)));
db.exec('CREATE TABLE enderecos(cnpj TEXT, uf TEXT, municipio_codigo TEXT, logradouro_normalizado TEXT, numero TEXT, bairro TEXT, cep TEXT)');
const insert=db.prepare('INSERT INTO enderecos VALUES (?,?,?,?,?,?,?)');
for(const [id,uf,city,street,cep] of [['a','SP','0012','SAO JOAO','01234567'],['b','SP','0012','AVENIDA SAO JOAO','01234567'],['c','SP','0012','RUA SAO JOAO','99999999'],['d','RO','0012','AVENIDA SAO JOAO','99999999'],['e','SP','0013','AVENIDA SAO JOAO','99999999']])insert.run(id,uf,city,street,'1','CENTRO',cep);
function harness(street=true,overrides={}){
 const prefix=street?'logradouro':'cep'; const nodes=Object.fromEntries(['form','termo','enviar','estado','lista','uf','municipio','modo'].map(k=>[prefix+'-'+k,new El()]));
 const get=k=>nodes[prefix+'-'+k]; Object.assign(get('termo'),{value:street?'Av. São João':'01234-567'}); get('uf').value='SP';get('municipio').value='0012';get('modo').value='typed';
 const events=[]; const engine={db:{connect:async()=>({prepare:async sql=>({query:async(...params)=>{events.push(params);return {toArray:()=>db.prepare(sql).all(...params).map(r=>({toJSON:()=>r}))}},close:async()=>events.push('stmt')}),close:async()=>events.push('conn')}),terminate:async()=>events.push('terminate')}};
 const file={url:'https://example.org/a.parquet',size:123,sha256:'a'.repeat(64)};
 const {onSubmit}=(street?mountStreetSearch:mountCepSearch)({documentRef:{getElementById:id=>nodes[id],createElement:()=>new El()},fetchDataset:async()=>{events.push('manifest');return {date:'2026-07',files:{enderecos:file}}},probeRange:async()=>events.push('range'),createEngine:async()=>{events.push('engine');return engine},attach:async()=>events.push('attach'),...overrides});
 return {get,events,submit:()=>onSubmit({preventDefault(){}}),ids:()=>get('lista').children.map(el=>el.children[0].textContent)};
}
test('street typed mode executes actual prepared SQL through shared handler',async()=>{const h=harness();await h.submit();assert.deepEqual(h.ids(),['b']);assert.deepEqual(h.events,['manifest','range','engine','attach',['SP','0012','AVENIDA SAO JOAO'],'stmt','conn','terminate']);assert.match(h.get('estado').textContent,/tipo da via pode estar ausente/)});
test('name mode returns historical row with warning',async()=>{const h=harness();h.get('modo').value='name';await h.submit();assert.deepEqual(h.ids(),['b','c','a']);assert.match(h.get('estado').textContent,/tipo de via não é confirmado/)});
test('invalid municipality or UF never starts transport',async()=>{const h=harness();h.get('municipio').value='3550308';await h.submit();assert.deepEqual(h.events,[]);assert.equal(h.get('estado').dataset.kind,'error');h.get('municipio').value='';h.get('uf').value='XX';await h.submit();assert.deepEqual(h.events,[])});
test('each filter edit invalidates outstanding query and closes engine',async()=>{for(const k of ['termo','uf','municipio','modo']){let start,finish;const begun=new Promise(r=>start=r);const h=harness(true,{query:async()=>{start();return new Promise(r=>finish=r)}});const pending=h.submit();await begun;h.get(k).value+='X';h.get(k).events[k==='modo'?'change':'input']();finish([{cnpj:'a'}]);await pending;assert.deepEqual(h.ids(),[]);assert.match(h.get('estado').textContent,/Filtros alterados/);assert.equal(h.events.at(-1),'terminate')}});
test('Range failure is not zero; real zero displays competence and warning',async()=>{const h=harness(true,{probeRange:async()=>{throw Error('CORS')}});await h.submit();assert.deepEqual(h.events,['manifest']);assert.match(h.get('estado').textContent,/não comprova ausência/);const z=harness();z.get('termo').value='RUA INEXISTENTE';await z.submit();assert.match(z.get('estado').textContent,/2026-07: nenhum resultado.*tipo da via pode estar ausente/)});
test('CEP original route retains exact matching and lifecycle',async()=>{const h=harness(false);await h.submit();assert.deepEqual(h.ids(),['b','a']);assert.deepEqual(h.events,['manifest','range','engine','attach',['01234567'],'stmt','conn','terminate']);assert.doesNotMatch(h.get('estado').textContent,/tipo da via/)});

test('name mode full dotted type finds old untyped and modern typed rows',async()=>{const h=harness();h.get('modo').value='name';h.get('termo').value='Avenida. São João';await h.submit();assert.deepEqual(h.ids(),['b','c','a']);assert.deepEqual(h.events.find(Array.isArray),['SP','0012','SAO JOAO']);});
test('name mode full dotted type with short name does not start I/O',async()=>{const h=harness();h.get('modo').value='name';h.get('termo').value='Rua. AB';await h.submit();assert.deepEqual(h.events,[]);assert.equal(h.get('estado').dataset.kind,'error');});
