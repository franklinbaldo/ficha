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
            ('33000167000101','RO','0001','RUA EXCLUIDA','30','CENTRO','99999999')
          ) AS t(cnpj,uf,municipio_codigo,logradouro_normalizado,numero,bairro,cep))
          TO 'cep-fixture.parquet' (FORMAT PARQUET)`);
          return Array.from(await db.copyFileToBuffer('cep-fixture.parquet'));
        } finally { await conn.close(); }
      } finally { await db.terminate(); }
    }));
    assert.equal(bytes.subarray(0,4).toString(),'PAR1');
    assert.equal(bytes.subarray(-4).toString(),'PAR1');
    const traffic = [];
    server = createServer((req,res) => {
      const range = req.headers.range;
      traffic.push({method:req.method,range:range ?? null,path:req.url});
      res.setHeader('Access-Control-Allow-Origin','*');
      res.setHeader('Access-Control-Allow-Methods','GET, HEAD, OPTIONS');
      res.setHeader('Access-Control-Allow-Headers','Range, Content-Type');
      res.setHeader('Access-Control-Expose-Headers','Content-Range, Content-Length, Accept-Ranges');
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
      res.writeHead(status).end(req.method==='HEAD'?undefined:body);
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
    return {name:'CEP: Parquet sintético HTTP Range + DuckDB-WASM real',
      status:'PASS',fixtureBytes:bytes.length,matchingRows:2,absentRows:0,requests:traffic};
  } finally {
    await page.close();
    if (server) {
      server.closeAllConnections();
      await new Promise(resolve=>server.close(resolve));
    }
  }
}
