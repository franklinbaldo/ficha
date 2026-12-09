// Browser replay of Explorar against the built SSG, with an intercepted manifest.
import assert from 'node:assert/strict';

const fixture=()=>({current:'2026-06',snapshots:[
  {date:'2026-06',files:{cnpjs:{size:100},socios:{size:20}},row_counts:{cnpjs:0}},
  {date:'2026-07',files:{cnpjs:{size:200}},row_counts:{socios:8}},
]});

export async function checkExploreStates(browser,base,viewport) {
  const origin=new URL(base).origin;
  const requested=new URL('explorar/?competencia=2026-13&keep=1#secao',base).href;
  const manifestUrl=new URL('manifest.json',base).href;
  const valid=fixture(), invalid=fixture(), noCounts=fixture();
  invalid.snapshots[1].files.cnpjs=null;
  for(const snapshot of noCounts.snapshots) delete snapshot.row_counts;
  const cases=[
    ['503',503,JSON.stringify(valid)],
    ['206',206,JSON.stringify(valid)],
    ['200-range',200,JSON.stringify(valid),{'content-range':'bytes 0-1/2'}],
    ['bad-json',200,'{'],
    ['invalid-other-month',200,JSON.stringify(invalid)],
    ['valid',200,JSON.stringify(valid)],
    ['no-series',200,JSON.stringify(noCounts)],
  ];
  const results=[];
  for(const [name,status,body,headers] of cases) {
    const positive=name==='valid'||name==='no-series';
    const page=await browser.newPage({viewport:{width:viewport.width,height:viewport.height},serviceWorkers:'block'});
    const errors=[],hits=[];
    let release;
    const gate=new Promise(resolve=>{release=resolve;});
    page.on('pageerror',error=>errors.push(error.message));
    try {
      await page.route('**/*',async route=>{
        const url=route.request().url();
        if(new URL(url).origin!==origin) return route.abort('blockedbyclient');
        if(url!==manifestUrl) return route.continue();
        hits.push(route.request().method());
        await gate;
        await route.fulfill({status,body,headers:{'content-type':'application/json',...headers}});
      });
      const arrival=page.waitForRequest(manifestUrl,{timeout:10000});
      await Promise.all([arrival,page.goto(requested,{waitUntil:'domcontentloaded'})]);
      const state=page.locator('#explorar-estado'),date=page.locator('#explorar-competencia');
      const filter=page.locator('#explorar-filtro'),kind=page.locator('#explorar-serie');
      const archive=page.locator('#explorar-acervo');
      const assertArchiveLink=async(date='')=>{
        assert.equal(await archive.getAttribute('href'),'/ficha/acervo/'+(date?'?competencia='+date:''));
        assert.equal(await archive.textContent(),date?'Conferir o catálogo de '+date:'Conferir o catálogo completo');
      };
      const outputs=['contador','grafico','serie-grafico'].map(id=>page.locator('#explorar-'+id));
      const disabled=()=>Promise.all([date,filter,kind].map(control=>control.isDisabled()));
      const empty=async()=>assert.deepEqual(await Promise.all(outputs.map(x=>x.textContent())),['','','']);
      assert.equal(await state.getAttribute('role'),'status',name);
      assert.equal(await state.textContent(),'Lendo o manifesto…',name);
      assert.deepEqual(await disabled(),[true,true,true],name+' loading');
      await empty();
      await assertArchiveLink();
      release();
      await page.waitForFunction(()=>document.querySelector('#explorar-estado')?.dataset.kind==='error');
      await assertArchiveLink();
      if(!positive) {
        assert.match(await state.textContent(),/Exploração indisponível/);
        assert.equal(await date.getAttribute('aria-invalid'),null);
        assert.equal(await date.getAttribute('aria-describedby'),null);
        assert.deepEqual(await disabled(),[true,true,true],name);
        assert.equal(page.url(),requested,name);
        await empty();
        await filter.dispatchEvent('input');
        await date.dispatchEvent('change');
        await kind.dispatchEvent('change');
        await empty();
      } else {
        // A usable manifest does not authorize substituting an explicitly invalid month.
        assert.deepEqual(await disabled(),[false,true,name==='no-series'],name);
        assert.equal(await date.inputValue(),'');
        assert.deepEqual(await date.locator('option').allTextContents(),['2026-07','2026-06','Selecione']);
        assert.match(await state.textContent(),/Referência do manifesto: 2026-06/);
        assert.match(await state.textContent(),/Competência solicitada inválida ou ambígua/);
        assert.equal(await date.getAttribute('aria-invalid'),'true');
        assert.equal(await date.getAttribute('aria-describedby'),'explorar-estado');
        assert.equal(page.url(),requested,name);
        assert.equal(await page.locator('.asset-row').count(),0);
        assert.equal(await outputs[1].textContent(),'');
        await filter.dispatchEvent('input');
        assert.equal(await outputs[1].textContent(),'');
        assert.equal(page.url(),requested,name);
        const query=()=>new URL(page.url()).searchParams;
        if(name==='no-series') assert.match(await outputs[2].textContent(),/Nenhuma série de linhas declarada/);
        else {
          assert.match(await outputs[2].textContent(),/0 linhas/);
          assert.match(await outputs[2].textContent(),/Não declarado/);
        }
        await date.selectOption('2026-06');
        await assertArchiveLink('2026-06');
        assert.equal(await date.getAttribute('aria-invalid'),'false');
        assert.equal(await date.getAttribute('aria-describedby'),null);
        assert.deepEqual(await disabled(),[false,false,name==='no-series'],name);
        assert.equal(await state.getAttribute('data-kind'),'info');
        assert.match(await state.textContent(),/Referência do manifesto: 2026-06/);
        assert.deepEqual(query().getAll('competencia'),['2026-06']);
        assert.equal(query().get('keep'),'1');
        assert.equal(new URL(page.url()).hash,'#secao');
        const recoveredUrl=page.url();
        const bar=page.locator('.asset-row').filter({hasText:'socios'}).locator('.asset-bar');
        const before=await bar.evaluate(el=>el.style.width);
        await filter.fill('socios');
        await assertArchiveLink('2026-06');
        assert.doesNotMatch(await outputs[1].textContent(),/cnpjs/);
        assert.equal(await bar.evaluate(el=>el.style.width),before);
        assert.equal(page.url(),recoveredUrl,'filter must not rewrite the link');
        assert.equal(await state.getAttribute('data-kind'),'info');
        await date.selectOption('2026-07');
        await assertArchiveLink('2026-07');
        assert.equal(await state.getAttribute('data-kind'),'info');
        assert.deepEqual(query().getAll('competencia'),['2026-07']);
        assert.equal(query().get('keep'),'1');
        assert.equal(new URL(page.url()).hash,'#secao');
      }
      assert.deepEqual(hits,['GET'],name);
      const exploreGets=hits.length;
      let archiveNavigation;
      if(positive) {
        // Follow the actual contextual link by keyboard, not just its href.
        // July is deliberately not the manifest reference (June).
        const target=new URL('acervo/?competencia=2026-07',base).href;
        await Promise.all([page.waitForURL(target),archive.press('Enter')]);
        await page.waitForFunction(()=>
          document.querySelectorAll('#acervo-resultado .archive-file').length>0);
        assert.equal(page.url(),target,name+' archive URL');
        assert.equal(await page.locator('#acervo-competencia').inputValue(),'2026-07');
        const rows=page.locator('#acervo-resultado .archive-file');
        assert.equal(await rows.count(),1,name+' archive must show July only');
        assert.equal(await rows.locator('summary strong').textContent(),'cnpjs');
        assert.match(await rows.locator('summary').textContent(),/200 B/);
        assert.doesNotMatch(await page.locator('#acervo-resultado').textContent(),/socios/);
        assert.deepEqual(hits,['GET','GET'],name+' one manifest GET per page');
        archiveNavigation={date:'2026-07',manifestGets:hits.length-exploreGets,keyboard:true};
      }
      assert.deepEqual(errors,[],name);
      results.push({case:name,status:'PASS',manifestGets:exploreGets,
        ...(archiveNavigation?{archiveNavigation}:{})});
    } finally {
      release();
      await page.close();
    }
  }
  return results;
}
