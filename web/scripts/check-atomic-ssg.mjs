// Exercise the *built* FICHA SSG route with actual public Protobuf and
// snapshot lookups. No Parquet, writes, credentials or remote side effects.
import assert from 'node:assert/strict';
import {mkdir, writeFile} from 'node:fs/promises';
import {chromium} from 'playwright';
import {ficha} from '../src/generated/company.pb.js';

const base = process.argv[2] || 'http://127.0.0.1:4321/ficha/';
const out = process.argv[3] || '../accessibility-evidence';
await mkdir(out, {recursive:true});
const browser = await chromium.launch({headless:true});
const results = [];
const MAX_MS = 65_000;
const cases = [
  {cnpj:'18236120000158', name:'Nubank', city:/S[AÃ]O PAULO/i},
  {cnpj:'33000167000101', name:'Petrobras', city:/RIO DE JANEIRO/i},
];
try {
  // Real DOM journey: the home must hand a numeric full CNPJ to the existing
  // Protobuf-first page before it can open a Parquet/DuckDB session.
  const homePage = await browser.newPage({serviceWorkers:'block'});
  try {
    const requested = [];
    homePage.on('request', request => requested.push(request.url()));
    await homePage.goto(base, {waitUntil:'domcontentloaded'});
    await homePage.locator('#busca-termo').fill('33.000.167/0001-01');
    await Promise.all([
      homePage.waitForURL(url => url.pathname === '/ficha/empresa/' &&
        url.searchParams.get('cnpj') === '33000167000101', {timeout:15000}),
      homePage.locator('#busca-enviar').click({noWaitAfter:true}),
    ]);
    await homePage.locator('#empresa-competencia option[value="2026-07"]')
      .waitFor({state:'attached'});
    assert.ok(!requested.some(url => /cnpjs\.parquet|\.wasm(?:[?#]|$)/i.test(url)),
      'home numérica não deve ler Parquet nem carregar WASM');
    assert.equal(requested.filter(url => /\/js\/(?:duckdb-runtime|dataset)\.mjs/.test(url)).length,0,
      'não carregar módulos analíticos JS na navegação Protobuf');
    results.push({name:'Home CNPJ numérico → ficha Protobuf, zero Parquet/WASM',
      requests:requested.length, status:'PASS'});
  } finally {await homePage.close();}
  for (const {cnpj,name,city} of cases) {
    const page = await browser.newPage({serviceWorkers:'block'});
    try {
      const visited = [];
      let runtimeLoads=0;
      page.on('request',request=>{
        const url=request.url();
        if(url.includes('archive.org/download/'))visited.push(url);
        if(url.includes('/js/duckdb-runtime.mjs'))runtimeLoads++;
      });
      await page.goto(base+'empresa/',{waitUntil:'domcontentloaded'});
      await page.locator('#empresa-competencia option[value="2026-07"]').waitFor({state:'attached'});
      await page.locator('#empresa-cnpj').fill(cnpj);
      await page.locator('#empresa-enviar').click();
      await page.waitForFunction(
        () => /Consulta concluída|Consulta indisponível|Consulta inconclusiva/.test(
          document.getElementById('empresa-estado')?.textContent||''),
        null, {timeout:MAX_MS},
      );
      const message = await page.locator('#empresa-estado').textContent();
      assert.match(message,/Consulta concluída/,name+': '+message);
      const record = await page.locator('#empresa-resultado').textContent();
      assert.ok(record.includes(cnpj),name+': CNPJ da resposta');
      assert.match(record,city,name+': município RFB da competência');
      assert.match(record,/Porte empresarial: Não determinado/);
      assert.ok(visited.some(url=>url.includes('.zip/')&&url.endsWith('.pb')),
        'membro Protobuf remoto não observado');
      assert.ok(visited.some(url=>url.endsWith('/lookups.json')),
        'lookup remoto não observado');
      assert.ok(!visited.some(url=>url.includes('.parquet')),
        'não pode carregar Parquet na ficha numérica');
      assert.equal(runtimeLoads,0,'ficha Protobuf não deve importar DuckDB JS');
      results.push({name,cnpj,state:'found',requests:visited.length,status:'PASS'});
    } finally {await page.close();}
  }
  // Synthetic wire, real built decoder and DOM: the exclusion date must survive
  // both pages, while absent/false legacy MEI remains unknown. The real catalog
  // and lookup checks still run; no synthetic data is published.
  const mei = await browser.newPage({serviceWorkers:'block'});
  try {
    const members=[];
    await mei.route('**/companies-33.zip/**', async route => {
      const url=route.request().url();
      const month=url.includes('/ficha-2026-06/') ? 202606 :
        url.includes('/ficha-2026-07/') ? 202607 : null;
      assert.ok(month,'competência inesperada no replay MEI');
      members.push(month);
      const wire=ficha.v1.Company.encode({
        cnpj_base:33000167,snapshot_yyyymm:month,qtd_estabelecimentos:1,
        razao_social:'REPLAY SINTÉTICO MEI',
        estabelecimentos:[{cnpj_ordem:1,cnpj_dv:1,
          ...(month===202607 ? {data_exclusao_mei:20260711,opcao_mei:false} : {})}],
      }).finish();
      await route.fulfill({status:200,body:Buffer.from(wire),
        headers:{'access-control-allow-origin':'*','content-type':'application/octet-stream'}});
    });
    await mei.goto(base+'empresa/',{waitUntil:'domcontentloaded'});
    await mei.locator('#empresa-competencia option[value="2026-07"]').waitFor({state:'attached'});
    await mei.locator('#empresa-competencia').selectOption('2026-07');
    await mei.locator('#empresa-cnpj').fill('33000167000101');
    await mei.locator('#empresa-enviar').click();
    await mei.locator('#empresa-estado').filter({hasText:/Consulta concluída/}).waitFor({timeout:MAX_MS});
    const field=label=>mei.locator('#empresa-resultado .record-field').filter({
      has:mei.getByText(label,{exact:true}),
    }).locator('dd');
    assert.equal(await field('Data da exclusão do MEI').textContent(),'2026-07-11');
    assert.equal(await field('Opção pelo MEI').textContent(),'Não informado');
    await mei.goto(base+'historia/',{waitUntil:'domcontentloaded'});
    await mei.locator('#historia-inicio option[value="2026-06"]').waitFor({state:'attached'});
    await mei.locator('#historia-cnpj').fill('33000167000101');
    await mei.locator('#historia-inicio').selectOption('2026-06');
    await mei.locator('#historia-fim').selectOption('2026-07');
    await mei.locator('#historia-enviar').click();
    await mei.locator('#historia-estado').filter({hasText:/Comparação concluída/}).waitFor({timeout:MAX_MS});
    const row=mei.locator('#historia-resultado tbody tr').filter({
      has:mei.getByRole('rowheader',{name:'Data da exclusão do MEI',exact:true}),
    });
    assert.deepEqual(await row.locator('td').allTextContents(),['Não informado','2026-07-11']);
    assert.equal(await row.evaluate(el=>el.classList.contains('changed')),true);
    assert.deepEqual(members,[202607,202606,202607]);
    results.push({name:'MEI exclusão: wire sintético, ficha e História',status:'PASS'});
  } finally {await mei.close();}
  // Negative DV must fail before *any* archival request.
  const page = await browser.newPage({serviceWorkers:'block'});
  try {
    let archiveGets = 0;
    page.on('request',r=>{if(r.url().includes('archive.org/'))archiveGets++;});
    await page.goto(base+'empresa/',{waitUntil:'domcontentloaded'});
    await page.locator('#empresa-competencia option[value="2026-07"]').waitFor({state:'attached'});
    await page.locator('#empresa-cnpj').fill('33000167000102');
    await page.locator('#empresa-enviar').click();
    await page.locator('#empresa-estado').filter({hasText:/dígitos verificadores/}).waitFor({state:'attached'});
    assert.equal(archiveGets,0,'DV inválido causou GET no IA');
    results.push({name:'DV inválido',archiveGets,status:'PASS'});
  }finally{await page.close();}
  // An HTTP 404 for the member is inconclusive, never a negative company hit.
  const missing = await browser.newPage({serviceWorkers:'block'});
  try {
    await missing.route('**/companies-33.zip/**',route=>route.fulfill({status:404,body:''}));
    await missing.goto(base+'empresa/',{waitUntil:'domcontentloaded'});
    await missing.locator('#empresa-competencia option[value="2026-07"]').waitFor({state:'attached'});
    await missing.locator('#empresa-cnpj').fill('33000167000101');
    await missing.locator('#empresa-enviar').click();
    await missing.locator('#empresa-estado').filter({hasText:/Consulta inconclusiva/}).waitFor({state:'attached'});
    const body=await missing.locator('#empresa-resultado').textContent();
    assert.match(body,/Arquivo indisponível/);
    assert.doesNotMatch(body,/Nenhum registro encontrado/);
    results.push({name:'HTTP 404 inconclusivo',status:'PASS'});
  }finally{await missing.close();}
  // HTTP 503 is not a proof of company absence.
  const unavailable = await browser.newPage({serviceWorkers:'block'});
  try {
    await unavailable.route('**/companies-33.zip/**', route =>
      route.fulfill({status:503, body:'Temporariamente indisponível'}));
    await unavailable.goto(base+'empresa/',{waitUntil:'domcontentloaded'});
    await unavailable.locator('#empresa-competencia option[value="2026-07"]').waitFor({state:'attached'});
    await unavailable.locator('#empresa-cnpj').fill('33000167000101');
    await unavailable.locator('#empresa-enviar').click();
    await unavailable.locator('#empresa-estado')
      .filter({hasText:/Consulta indisponível/}).waitFor({timeout:MAX_MS});
    const body = await unavailable.locator('#empresa-resultado').textContent();
    assert.doesNotMatch(body,/Nenhum registro encontrado|não localizado no registro/);
    results.push({name:'HTTP 503 indisponível',status:'PASS'});
  } finally {await unavailable.close();}
  // An invalid member is a decoding error, never an intact negative result.
  const invalid = await browser.newPage({serviceWorkers:'block'});
  try {
    await invalid.route('**/companies-33.zip/**', route =>
      route.fulfill({status:200,body:Buffer.from([255,255,255])}));
    await invalid.goto(base+'empresa/',{waitUntil:'domcontentloaded'});
    await invalid.locator('#empresa-competencia option[value="2026-07"]').waitFor({state:'attached'});
    await invalid.locator('#empresa-cnpj').fill('33000167000101');
    await invalid.locator('#empresa-enviar').click();
    await invalid.locator('#empresa-estado')
      .filter({hasText:/Consulta indisponível/}).waitFor({timeout:MAX_MS});
    assert.doesNotMatch(await invalid.locator('#empresa-resultado').textContent(),
      /Nenhum registro encontrado|não localizado no registro/);
    results.push({name:'Protobuf inválido não é ausência',status:'PASS'});
  } finally {await invalid.close();}
  // A→B→A while A is in flight must invalidate the old request, even when
  // the final input once again equals the original CNPJ.
  const stale = await browser.newPage({serviceWorkers:'block'});
  let release;
  const held = new Promise(resolve => {release = resolve;});
  try {
    await stale.route('**/companies-33.zip/**', async route => {
      await held;
      await route.fulfill({status:503,body:''}).catch(()=>{});
    });
    await stale.goto(base+'empresa/',{waitUntil:'domcontentloaded'});
    await stale.locator('#empresa-competencia option[value="2026-07"]').waitFor({state:'attached'});
    await stale.locator('#empresa-cnpj').fill('33000167000101');
    const requested = stale.waitForRequest(request =>
      request.url().includes('companies-33.zip/') && request.url().endsWith('.pb'),
    {timeout:20_000});
    await stale.locator('#empresa-enviar').click();
    await requested;
    await stale.locator('#empresa-cnpj').fill('18236120000158');
    await stale.locator('#empresa-cnpj').fill('33000167000101');
    release();
    await stale.locator('#empresa-estado')
      .filter({hasText:/Pesquise novamente/}).waitFor({timeout:MAX_MS});
    assert.doesNotMatch(await stale.locator('#empresa-estado').textContent(),
      /Consulta indisponível|Consulta concluída/);
    assert.equal((await stale.locator('#empresa-resultado').textContent()).trim(),'');
    assert.ok(!new URL(stale.url()).searchParams.has('cnpj'),
      'resposta antiga não pode restaurar o deep link após edição');
    results.push({name:'Resposta obsoleta A→B→A',status:'PASS'});
  } finally {release?.(); await stale.close();}
  // History: the same real v1 record can be compared across two declared PB
  // snapshots without invoking Parquet, DuckDB-WASM or any monolithic ZIP.
  const history = await browser.newPage({serviceWorkers:'block'});
  try {
    const visited=[];
    let runtimeLoads=0;
    history.on('request',r=>{
      const url=r.url();
      if(url.includes('archive.org/download/'))visited.push(url);
      if(url.includes('/js/duckdb-runtime.mjs'))runtimeLoads++;
    });
    await history.goto(base+'historia/',{waitUntil:'domcontentloaded'});
    await history.locator('#historia-inicio option[value="2026-06"]').waitFor({state:'attached'});
    assert.equal(await history.locator('#historia-inicio').inputValue(),'2026-06',
      'default comparison starts at a PB-enabled month');
    await history.locator('#historia-cnpj').fill('33000167000101');
    await history.locator('#historia-fim').selectOption('2026-07');
    await history.locator('#historia-enviar').click();
    await history.locator('#historia-estado')
      .filter({hasText:/Comparação concluída|Comparação indisponível/})
      .waitFor({timeout:MAX_MS});
    const status=await history.locator('#historia-estado').textContent();
    assert.match(status,/Comparação concluída/,status);
    const text=await history.locator('#historia-resultado').textContent();
    assert.match(text,/PETROLEO BRASILEIRO/i);
    assert.match(text,/2026-06.*2026-07/s);
    assert.match(text,/porte histórico não pode ser determinado/);
    assert.ok(visited.filter(url=>url.endsWith('.pb')).length >= 2,
      'membros Protobuf das duas competências ausentes');
    assert.ok(!visited.some(url=>/\.parquet|\.wasm/.test(url)),
      'a comparação numérica não deve invocar Parquet ou WASM');
    assert.equal(runtimeLoads,0,'história Protobuf não deve importar DuckDB JS');
    // Audit the rendered result, not a synthetic accessibility fixture.
    // At mobile width the three-column table must stay readable by scrolling
    // within a labelled, keyboard-focusable region, preserving native headers.
    await history.setViewportSize({width:375,height:812});
    const table=history.locator('.comparison-scroll');
    await table.waitFor({state:'visible'});
    const widths=await table.evaluate(el=>({
      client:el.clientWidth,scroll:el.scrollWidth,
    }));
    assert.ok(widths.scroll>widths.client,'a tabela móvel deve rolar sem achatar as colunas');
    assert.equal(await table.getAttribute('role'),'region');
    assert.match(await table.getAttribute('aria-label'),/2026-06.*2026-07/);
    assert.equal(await table.getAttribute('tabindex'),'0');
    assert.equal(await table.locator('table caption').count(),1);
    assert.equal(await table.locator('thead th[scope="col"]').count(),3);
    assert.ok(await table.locator('tbody th[scope="row"]').count()>0);
    await table.focus();
    assert.equal(await table.evaluate(el=>document.activeElement===el),true);
    await history.keyboard.press('ArrowRight');
    await history.waitForFunction(
      ()=>document.querySelector('.comparison-scroll')?.scrollLeft>0,
      null,{timeout:5000},
    );
    await history.screenshot({path:out+'/history-mobile-keyboard-scroll.png'});
    results.push({name:'História móvel: tabela acessível por teclado',widths,status:'PASS'});
    results.push({name:'História PB real 2026-06/07',requests:visited.length,status:'PASS'});
    // CSS 200% testa reflow, não zoom nativo nem leitor de tela.
    for (const width of [320,375]) {
      await history.setViewportSize({width,height:812});
      await history.evaluate(() => {document.documentElement.style.fontSize='200%';});
      const geometry=await history.evaluate(() => {
        const root=document.documentElement;
        const dimensions=el=>{
          const box=el.getBoundingClientRect();
          return {left:box.left,right:box.right,client:el.clientWidth,
            scroll:el.scrollWidth};
        };
        return {viewport:root.clientWidth,pageScroll:root.scrollWidth,
          font:getComputedStyle(root).fontSize,
          title:dimensions(document.querySelector('main h1')),
          timeline:dimensions(document.querySelector('#historia-competencias')),
          controls:[...document.querySelectorAll(
            '#historia-form input, #historia-form select, #historia-form button'
          )].map(dimensions),
          outside:[...document.querySelectorAll('body *')]
            .map(el=>({tag:el.tagName,id:el.id,cls:String(el.className).slice(0,60),
              ...dimensions(el)}))
            .filter(r=>r.right>root.clientWidth+1).slice(0,16)};
      });
      await history.screenshot({path:out+'/history-css-text-200-'+width+'.png',
        fullPage:true});
      assert.equal(geometry.font,'32px','fonte raiz 200% esperada');
      assert.ok(geometry.pageScroll<=geometry.viewport+1,
        '200% CSS '+width+'px: overflow da página: '+JSON.stringify(geometry));
      assert.ok(geometry.title.scroll<=geometry.title.client+1,
        '200% CSS '+width+'px: título recortado: '+JSON.stringify(geometry));
      assert.ok(geometry.timeline.right<=geometry.viewport+1,
        '200% CSS '+width+'px: cronologia sai da tela: '+JSON.stringify(geometry));
      assert.equal(geometry.controls.length,4,'CNPJ, duas competências e botão');
      assert.ok(geometry.controls.every(r=>r.client>0 &&
        r.left>=-1 && r.right<=geometry.viewport+1),
        '200% CSS '+width+'px: controle recortado: '+JSON.stringify(geometry));
      results.push({name:'História texto CSS 200% em '+width+'px',
        geometry,status:'PASS'});
      await history.evaluate(() => {document.documentElement.style.fontSize='';});
    }
  } finally {await history.close();}
  // Pages público precisa de auditoria própria após merge; apenas leitura.
  const publicHistory = await browser.newPage({serviceWorkers:'block',
    viewport:{width:375,height:812}});
  try {
    const requests=[];
    publicHistory.on('request',r=>{
      if(r.url().includes('archive.org/download/'))requests.push(r.url());
    });
    const pageUrl='https://franklinbaldo.github.io/ficha/historia/';
    await publicHistory.goto(pageUrl,{waitUntil:'domcontentloaded',timeout:30_000});
    await publicHistory.locator('#historia-inicio option[value="2026-06"]')
      .waitFor({state:'attached'});
    await publicHistory.locator('#historia-cnpj').fill('33000167000101');
    await publicHistory.locator('#historia-inicio').selectOption('2026-06');
    await publicHistory.locator('#historia-fim').selectOption('2026-07');
    await publicHistory.locator('#historia-enviar').click();
    await publicHistory.locator('#historia-estado')
      .filter({hasText:/Comparação concluída|Comparação indisponível/})
      .waitFor({timeout:MAX_MS});
    const message=await publicHistory.locator('#historia-estado').textContent();
    assert.match(message,/Comparação concluída/,'Pages público: '+message);
    assert.ok(requests.filter(url=>url.endsWith('.pb')).length>=2,
      'Pages público não consultou duas competências Protobuf');
    assert.ok(!requests.some(url=>/\.parquet|\.wasm/.test(url)),
      'Pages público solicitou Parquet ou WASM inesperadamente');
    const region=publicHistory.locator('.comparison-scroll');
    await region.waitFor({state:'visible'});
    for(const width of [320,375]){
      await publicHistory.setViewportSize({width,height:812});
      const dims=await region.evaluate(el=>({
        viewport:document.documentElement.clientWidth,
        document:document.documentElement.scrollWidth,
        client:el.clientWidth,scroll:el.scrollWidth,
      }));
      assert.ok(dims.document<=dims.viewport+1,
        'Pages '+width+'px: overflow horizontal de toda a página: '+JSON.stringify(dims));
      assert.ok(dims.scroll>dims.client,
        'Pages '+width+'px: comparação perdeu rolagem interna: '+JSON.stringify(dims));
      assert.equal(await region.getAttribute('tabindex'),'0');
      assert.equal(await region.getAttribute('role'),'region');
      assert.equal(await region.locator('thead th[scope="col"]').count(),3);
      assert.ok(await region.locator('tbody th[scope="row"]').count()>0);
      // Prove Tab focusability, not just an artificial .focus() call.
      await publicHistory.locator('#historia-enviar').focus();
      let reached=false;
      for(let tab=0;tab<12;tab++){
        await publicHistory.keyboard.press('Tab');
        if(await region.evaluate(el=>document.activeElement===el)){reached=true;break;}
      }
      assert.ok(reached,'Pages '+width+'px: região ausente da ordem Tab');
      await region.evaluate(el=>{el.scrollLeft=0;});
      await publicHistory.keyboard.press('ArrowRight');
      await publicHistory.waitForFunction(
        ()=>document.querySelector('.comparison-scroll')?.scrollLeft>0,
        null,{timeout:5000});
      await publicHistory.screenshot({path:out+'/pages-history-'+width+'-keyboard.png',
        fullPage:true});
      results.push({name:'Pages público História: teclado e reflow '+width+'px',
        url:pageUrl,dimensions:dims,status:'PASS'});
    }
  } catch(error) {
    results.push({name:'Pages público História: teclado e reflow',status:'FAIL',
      error:String(error)});
    await publicHistory.screenshot({path:out+'/pages-history-failure.png',
      fullPage:true}).catch(()=>{});
    throw error;
  } finally {await publicHistory.close();}
  const missingHistory = await browser.newPage({serviceWorkers:'block'});
  try {
    let members=0;
    await missingHistory.route('**/companies-33.zip/**',route=>{
      members++;return route.fulfill({status:404,body:''});
    });
    await missingHistory.goto(base+'historia/',{waitUntil:'domcontentloaded'});
    await missingHistory.locator('#historia-inicio option[value="2026-06"]')
      .waitFor({state:'attached'});
    await missingHistory.locator('#historia-cnpj').fill('33000167000101');
    await missingHistory.locator('#historia-enviar').click();
    await missingHistory.locator('#historia-estado')
      .filter({hasText:/inconclusiva/i}).waitFor({timeout:MAX_MS});
    assert.equal(members,1,'404 inconclusivo não deve gerar GET do segundo snapshot');
    assert.doesNotMatch(await missingHistory.locator('#historia-estado').textContent(),
      /Comparação concluída/);
    results.push({name:'História PB 404 inconclusivo',members,status:'PASS'});
  } finally {await missingHistory.close();}
}finally {
  await browser.close();
  await writeFile(out+'/atomic-ssg-browser-report.json',
    JSON.stringify(results,null,2)+'\n');
}
console.log('FICHA_ATOMIC_SSG_BROWSER_PASS '+JSON.stringify(results));
