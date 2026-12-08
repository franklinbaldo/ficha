import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {createServer} from 'node:http';
import {once} from 'node:events';

// A real HTTP origin (different port), not a Playwright mock of worker I/O.
// Only the manifest is intercepted; the browser uses its production WASM loader.
export async function checkCepPositive(browser, base, timeout) {
  const page = await browser.newPage({serviceWorkers:'block'});
  let server;
  try {
    await page.goto(base,{waitUntil:'domcontentloaded'});
    const bytes = Buffer.from(await page.evaluate(async () => {
      const {createDuckDBEngine} = await import('/ficha/js/duckdb-runtime.mjs');
      const {db} = await createDuckDBEngine();
      try {
        const conn = await db.connect();
        try {
          await conn.query(`COPY (SELECT * FROM (VALUES
            ('33000167000101','RO','0001','RUA B','20','CENTRO','01234567'),
            ('33000167000101','RO','0001','RUA A','10','CENTRO','01234567'),
            ('33000167000101','RO','0001','RUA EXCLUIDA','30','CENTRO','99999999'),
            ('33000167000101','SP','0012','AVENIDA SAO JOAO','10','CENTRO','99999999'),
            ('33000167000101','SP','0012','RUA SAO JOAO','20','CENTRO','99999999'),
            ('33000167000101','SP','0012','SAO JOAO','30','CENTRO','99999999'),
            ('33000167000101','SP','0013','AVENIDA SAO JOAO','40','CENTRO','99999999'),
            ('33000167000101','RO','0012','AVENIDA SAO JOAO','50','CENTRO','99999999')
          ) AS t(cnpj,uf,municipio_codigo,logradouro_normalizado,numero,bairro,cep))
          TO 'cep-fixture.parquet' (FORMAT PARQUET)`);
          return Array.from(await db.copyFileToBuffer('cep-fixture.parquet'));
        } finally { await conn.close(); }
      } finally { await db.terminate(); }
    }));
    assert.equal(bytes.subarray(0,4).toString(),'PAR1');
    assert.equal(bytes.subarray(-4).toString(),'PAR1');
    const traffic = [];
    let hold;
    server = createServer((req,res) => {
      const range = req.headers.range;
      traffic.push({method:req.method,range:range ?? null,path:req.url});
      res.setHeader('Access-Control-Allow-Origin','*');
      res.setHeader('Access-Control-Allow-Methods','GET, HEAD, OPTIONS');
      res.setHeader('Access-Control-Allow-Headers','Range, Content-Type');
      res.setHeader('Access-Control-Expose-Headers','Content-Range, Content-Length, Accept-Ranges');
      res.setHeader('Cache-Control','no-store');
      res.setHeader('Accept-Ranges','bytes');
      res.setHeader('Content-Type','application/octet-stream');
      if (req.url !== '/addresses.parquet') {res.writeHead(404).end();return;}
      if (req.method === 'OPTIONS') {res.writeHead(204).end();return;}
      if (req.method !== 'GET' && req.method !== 'HEAD') {res.writeHead(405).end();return;}
      let start=0,end=bytes.length-1,status=200;
      if (range) {
        const m=/^bytes=(\d*)-(\d*)$/.exec(range);
        if (!m || (!m[1] && !m[2])) {res.writeHead(416).end();return;}
        if (!m[1]) start=Math.max(0,bytes.length-Number(m[2]));
        else {
          start=Number(m[1]);
          if (m[2]) end=Math.min(end,Number(m[2]));
        }
        if (start>end || start>=bytes.length) {
          res.writeHead(416,{'Content-Range':'bytes */'+bytes.length}).end();return;
        }
        status=206;
        res.setHeader('Content-Range',`bytes ${start}-${end}/${bytes.length}`);
      }
      const body=bytes.subarray(start,end+1);
      res.setHeader('Content-Length',body.length);
      const send=()=>res.writeHead(status).end(req.method==='HEAD'?undefined:body);
      // Delay a real WASM data GET, never the one-byte admission probe.
      if (hold && req.method==='GET' && range!=='bytes=0-0') {
        hold.started();
        hold.release.then(send);
      } else send();
    });
    server.listen(0,'127.0.0.1');
    await once(server,'listening');
    const url='http://127.0.0.1:'+server.address().port+'/addresses.parquet';
    const date='2026-07';
    const address={url,size:bytes.length,sha256:createHash('sha256').update(bytes).digest('hex')};
    const files=Object.fromEntries(['cnpjs','raizes','socios','lookups'].map(name=>[
      name,{url:new URL('unused-fixture/'+name+'.parquet',base).href,size:1,sha256:'a'.repeat(64)},
    ]));
    files.enderecos=address;
    files.companies={shard_by:'cnpj_base_prefix_2',schema_version:'1.0.0',
      shards:[{shard:'33',url:'https://archive.org/download/ficha-'+date+'/companies-33.zip'}]};
    const requests=[];
    page.on('request',r=>requests.push(r.url()));
    await page.route('**/ficha/manifest.json',route=>route.fulfill({
      json:{current:date,snapshots:[{date,files}]},
    }));
    // Fresh document: the fixture writer's DB and module state are not reused.
    await page.reload({waitUntil:'domcontentloaded'});
    assert.equal(traffic.length,0,'no eager Parquet reads');
    await page.locator('#cep-termo').fill('01234-567');
    await page.locator('#cep-enviar').click();
    const status=page.locator('#cep-estado');
    await status.filter({hasText:/2 resultados encontrados|Consulta de CEP indisponível|nenhum resultado/})
      .waitFor({timeout});
    assert.match(await status.textContent(),/2026-07: 2 resultados encontrados/);
    const rows=page.locator('#cep-lista li');
    assert.equal(await rows.count(),2);
    assert.match(await rows.nth(0).textContent(),/RUA A.*01234567/s);
    assert.match(await rows.nth(1).textContent(),/RUA B.*01234567/s);
    assert.equal(await rows.nth(0).locator('a').getAttribute('href'),
      '/ficha/empresa/?cnpj=33000167000101&competencia=2026-07');
    await page.waitForFunction(()=>!document.querySelector('#cep-enviar').hasAttribute('aria-disabled'),null,{timeout});
    assert.ok(traffic.some(r=>r.method==='GET' && r.range==='bytes=0-0'));
    assert.ok(traffic.filter(r=>r.method==='GET').length>=2,'WASM did not read fixture');
    assert.ok(!requests.some(u=>u.includes('unused-fixture/')||u.includes('archive.org/download/')));
    await page.locator('#cep-termo').fill('88888888');
    await page.locator('#cep-enviar').click();
    await status.filter({hasText:/nenhum resultado|Consulta de CEP indisponível/})
      .waitFor({timeout});
    assert.match(await status.textContent(),/2026-07: nenhum resultado/);
    assert.equal(await rows.count(),0);
    await page.waitForFunction(()=>!document.querySelector('#cep-enviar').hasAttribute('aria-disabled'),null,{timeout});
    const streetStatus=page.locator('#logradouro-estado');
    const streetRows=page.locator('#logradouro-lista li');
    const submitStreet=async ({term,uf='SP',city='0012',mode='typed',expected,warning})=>{
      await page.locator('#logradouro-termo').fill(term);
      await page.locator('#logradouro-uf').fill(uf);
      await page.locator('#logradouro-municipio').fill(city);
      await page.locator('#logradouro-modo').selectOption(mode);
      await page.locator('#logradouro-enviar').click();
      await streetStatus.filter({hasText:/Competência 2026-07:|Consulta de logradouro indisponível/}).waitFor({timeout});
      assert.match(await streetStatus.textContent(),/Competência 2026-07:/);
      assert.match(await streetStatus.textContent(),warning);
      assert.equal(await streetRows.count(),expected.length);
      for (let i=0;i<expected.length;i++) {
        assert.ok((await streetRows.nth(i).textContent()).includes(expected[i]),expected[i]);
        assert.equal(await streetRows.nth(i).locator('a').getAttribute('href'),
          '/ficha/empresa/?cnpj=33000167000101&competencia=2026-07');
      }
      await page.waitForFunction(()=>!document.querySelector('#logradouro-enviar').hasAttribute('aria-disabled'),null,{timeout});
    };
    const typed=/tipo da via pode estar ausente/;
    const name=/tipo de via não é confirmado/;
    await submitStreet({term:'Av. São João',expected:['AVENIDA SAO JOAO · 10'],warning:typed});
    await submitStreet({term:'Av. São João',mode:'name',expected:['AVENIDA SAO JOAO · 10','RUA SAO JOAO · 20','SAO JOAO · 30'],warning:name});
    await submitStreet({term:'Av. São João',city:'',expected:['AVENIDA SAO JOAO · 10','AVENIDA SAO JOAO · 40'],warning:typed});
    await submitStreet({term:'Av. São João',uf:'RO',expected:['AVENIDA SAO JOAO · 50'],warning:typed});
    await submitStreet({term:'RUA INEXISTENTE',expected:[],warning:typed});
    assert.match(await streetStatus.textContent(),/nenhum resultado encontrado/);
    // Exercise real browser input while a real worker waits for Parquet bytes.
    // Only the HTTP fixture is delayed; the production loader/query is unchanged.
    const requeue=async ({prefix,first,second,expected,prepare})=>{
      if (prepare) await prepare();
      const field=page.locator('#'+prefix+'-termo');
      const button=page.locator('#'+prefix+'-enviar');
      const state=page.locator('#'+prefix+'-estado');
      const results=page.locator('#'+prefix+'-lista li');
      await field.fill(first);
      let started,release,timer;
      const seen=new Promise(resolve=>{started=resolve;});
      hold={started,release:new Promise(resolve=>{release=resolve;})};
      try {
        await button.click();
        await Promise.race([seen,new Promise((_,reject)=>{
          timer=setTimeout(()=>reject(new Error(prefix+': no WASM data GET')),timeout);
        })]);
        await field.fill(second);
        await field.press('Enter');
        assert.match(await state.textContent(),/Nova consulta solicitada/);
        assert.equal(await results.count(),0,'stale results while queued');
      } finally {
        clearTimeout(timer);
        hold=null;
        release();
      }
      await state.filter({hasText:/Competência 2026-07:|indisponível/}).waitFor({timeout});
      assert.match(await state.textContent(),/Competência 2026-07:/);
      await page.waitForFunction(id=>!document.querySelector(id).hasAttribute('aria-disabled'),
        '#'+prefix+'-enviar',{timeout});
      assert.equal(await results.count(),expected.length);
      for(let i=0;i<expected.length;i++) {
        assert.ok((await results.nth(i).textContent()).includes(expected[i]),expected[i]);
      }
    };
    await requeue({prefix:'cep',first:'01234567',second:'99999999',
      expected:['RUA EXCLUIDA','AVENIDA SAO JOAO · 50','AVENIDA SAO JOAO · 10',
        'RUA SAO JOAO · 20','SAO JOAO · 30','AVENIDA SAO JOAO · 40']});
    await requeue({prefix:'logradouro',first:'RUA SAO JOAO',second:'Av. São João',
      prepare:async()=>{
        await page.locator('#logradouro-uf').fill('SP');
        await page.locator('#logradouro-municipio').fill('0012');
        await page.locator('#logradouro-modo').selectOption('typed');
      },expected:['AVENIDA SAO JOAO · 10']});
    const beforeInvalid=traffic.length;
    await page.locator('#logradouro-uf').fill('XX');
    await page.locator('#logradouro-enviar').click();
    await streetStatus.filter({hasText:/Informe uma UF válida/}).waitFor({timeout});
    assert.equal(traffic.length,beforeInvalid,'invalid UF initiated Parquet I/O');
    assert.equal(await streetRows.count(),0);
    assert.ok(!requests.some(u=>u.includes('unused-fixture/')||u.includes('archive.org/download/')));
    return {name:'CEP e logradouro: Parquet sintético HTTP Range + DuckDB-WASM real',
      status:'PASS',fixtureBytes:bytes.length,matchingRows:2,absentRows:0,streetCases:6,resubmitCases:2,requests:traffic};
  } finally {
    await page.close();
    if (server) {
      server.closeAllConnections();
      await new Promise(resolve=>server.close(resolve));
    }
  }
}
