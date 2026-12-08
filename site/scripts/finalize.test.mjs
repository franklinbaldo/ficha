import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, mkdir, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, test } from 'node:test';

const originalScript = await readFile(new URL('./finalize.mjs', import.meta.url));
const dirs = [];
const helperFiles = await Promise.all(['scripts/publish-optional-index.mjs','static/js/catalog.mjs','static/js/atomic-v11-index.mjs'].map(async path=>[path,await readFile(new URL('../'+path,import.meta.url))]));
const sample = () => ({
  current: '2026-07',
  snapshots: [{ date: '2026-07', files: { cnpjs: {
    url: 'https://archive.org/download/ficha-2026-07/cnpjs.parquet',
    sha256: 'a'.repeat(64), size: 6_076_313_170,
  } } }],
});
const pwa = {
  background_color: '#ffffff',
  description: 'Dados públicos de CNPJ por competência e arquivos declarados no catálogo FICHA.',
  display: 'standalone', name: 'FICHA', orientation: 'portrait-primary',
  scope: '/', short_name: null, start_url: '.', theme_color: null,
};
const nav = '<a href="/ficha/">Início</a><a href="/ficha/sobre/">Sobre</a><link href="/ficha/css/site.css">';
const index = `<!doctype html><html lang="pt-BR"><body>${nav}<main id="main">
  <form id="busca-form"><button id="busca-enviar" aria-label="Pesquisar" type="submit">Pesquisar <span aria-hidden="true">↗</span></button></form>
  <span>__FICHA_CURRENT_COMPETENCE__</span><a href="/ficha/manifest.json">Dados</a>
  <a href="__FICHA_CURRENT_SOURCE_URL__">Fonte</a><span>__FICHA_CURRENT_SOURCE_SIZE__ GB</span>
</main><script type="module" src="/ficha/js/boot.mjs"></script></body></html>`;
const empresa = '<!doctype html><html lang="pt-BR"><button id="empresa-enviar" aria-label="Abrir ficha" type="submit">Abrir ficha</button></html>';
const about = `<!doctype html><html lang="pt-BR"><body>${nav}<main id="main">Sobre o FICHA</main></body></html>`;

async function fixture(mutator = async () => {}) {
  const root = await mkdtemp(join(tmpdir(), 'ficha-finalize-'));
  dirs.push(root);
  const file = path => join(root, path);
  for (const dir of ['web/public', 'site/scripts', 'site/static/css', 'site/static/js', 'site/dist/ficha/sobre', 'site/dist/ficha/empresa']) {
    await mkdir(file(dir), { recursive: true });
  }
  for (const jsFile of ['boot.mjs', 'examples.mjs', 'search-app.mjs', 'duckdb-runtime.mjs', 'query-core.mjs',
    'dataset.mjs', 'catalog.mjs', 'record.mjs', 'pages.mjs', 'history.mjs', 'page-helpers.mjs',
    'atomic-record.mjs', 'atomic-browser.mjs', 'atomic-v11-index.mjs', 'company-index-selection.mjs']) {
    await writeFile(file('site/static/js/' + jsFile), '// mock: ' + jsFile);
  }
  for (const [path,bytes] of helperFiles) await writeFile(file('site/'+path),bytes);
  const manifest = sample();
  await mutator({ manifest, file });
  const canonical = Buffer.from(JSON.stringify(manifest, null, 2) + '\n');
  await writeFile(file('web/public/manifest.json'), canonical);
  await writeFile(file('site/scripts/finalize.mjs'), originalScript);
  await writeFile(file('site/static/css/site.css'), 'a:focus-visible{outline:2px solid}');
  await writeFile(file('site/dist/ficha/index.html'), index);
  await writeFile(file('site/dist/ficha/sobre/index.html'), about);
  await writeFile(file('site/dist/ficha/empresa/index.html'), empresa);
  await writeFile(file('site/dist/ficha/manifest.json'), JSON.stringify(pwa));
  return { file, canonical, manifest };
}
function run(f) {
  return spawnSync(process.execPath, [f.file('site/scripts/finalize.mjs')], { encoding: 'utf8' });
}
function rejected(f, pattern) {
  const result = run(f);
  assert.notEqual(result.status, 0, result.stdout);
  assert.match(result.stderr, pattern);
}
afterEach(async () => {
  await Promise.all(dirs.splice(0).map(d => rm(d, { recursive: true, force: true })));
});

test('preserva exatamente os bytes da origem no destino e anuncia a competência', async () => {
  const f = await fixture();
  const result = run(f);
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(await readFile(f.file('site/dist/ficha/manifest.json')), f.canonical);
  const html = await readFile(f.file('site/dist/ficha/index.html'), 'utf8');
  assert.match(html, /julho de 2026 \(2026-07\)/);
  assert.match(html, /6,08 GB/);
  assert.doesNotMatch(html, /__FICHA_CURRENT_/);
});

test('preserva bytes de todos os módulos JS e do CSS SSG', async () => {
  const f = await fixture();
  assert.equal(run(f).status, 0);
  for (const name of ['boot.mjs', 'examples.mjs', 'search-app.mjs', 'duckdb-runtime.mjs', 'query-core.mjs',
    'dataset.mjs', 'catalog.mjs', 'record.mjs', 'pages.mjs', 'history.mjs', 'page-helpers.mjs',
    'atomic-record.mjs', 'atomic-browser.mjs', 'atomic-v11-index.mjs', 'company-index-selection.mjs']) {
    assert.deepEqual(await readFile(f.file('site/dist/ficha/js/' + name)),
      await readFile(f.file('site/static/js/' + name)), name);
  }
  assert.deepEqual(await readFile(f.file('site/dist/ficha/css/site.css')),
    await readFile(f.file('site/static/css/site.css')), 'site.css');
});

test('rejeita manifesto PWA inesperado sem sobrescrevê-lo', async () => {
  const f = await fixture();
  const other = JSON.stringify({ name: 'outro PWA' });
  await writeFile(f.file('site/dist/ficha/manifest.json'), other);
  rejected(f, /SSG produziu manifest.json desconhecido/);
  assert.equal(await readFile(f.file('site/dist/ficha/manifest.json'), 'utf8'), other);
});

test('rejeita manifesto de destino como link simbólico', { skip: process.platform === 'win32' }, async () => {
  const f = await fixture();
  await rm(f.file('site/dist/ficha/manifest.json'));
  await symlink(f.file('web/public/manifest.json'), f.file('site/dist/ficha/manifest.json'));
  rejected(f, /Arquivo regular exigido/);
});

test('rejeita fonte canônica como link simbólico', { skip: process.platform === 'win32' }, async () => {
  const f = await fixture();
  await writeFile(f.file('web/public/source.json'), f.canonical);
  await rm(f.file('web/public/manifest.json'));
  await symlink(f.file('web/public/source.json'), f.file('web/public/manifest.json'));
  rejected(f, /Arquivo regular exigido/);
});

for (const [name, change] of [
  ['SHA-256 ausente', m => { delete m.snapshots[0].files.cnpjs.sha256; }],
  ['SHA-256 inválido', m => { m.snapshots[0].files.cnpjs.sha256 = 'z'.repeat(64); }],
  ['tamanho ausente', m => { delete m.snapshots[0].files.cnpjs.size; }],
  ['tamanho fracionário', m => { m.snapshots[0].files.cnpjs.size = 6.5; }],
  ['tamanho booleano', m => { m.snapshots[0].files.cnpjs.size = true; }],
  ['tamanho não seguro', m => { m.snapshots[0].files.cnpjs.size = 9_007_199_254_740_992; }],
  ['URL sem HTTPS', m => { m.snapshots[0].files.cnpjs.url = 'http://archive.org/file'; }],
  ['current ausente', m => { m.current = '2026-08'; }],
]) {
  test(`falha fechado quando ${name}`, async () => {
    const f = await fixture(({ manifest }) => change(manifest));
    const originalPwa = await readFile(f.file('site/dist/ficha/manifest.json'));
    rejected(f, /Current sem CNPJ HTTPS e identidade sha256\/size completas/);
    assert.deepEqual(await readFile(f.file('site/dist/ficha/manifest.json')), originalPwa);
  });
}

test('rejeita competências duplicadas antes de copiar', async () => {
  const f = await fixture(({ manifest }) => manifest.snapshots.push(structuredClone(manifest.snapshots[0])));
  rejected(f, /Competências duplicadas/);
});

test('rejeita marcador ausente na página', async () => {
  const f = await fixture();
  await writeFile(f.file('site/dist/ficha/index.html'), index.replace('__FICHA_CURRENT_COMPETENCE__',''));
  rejected(f, /Marcador de competência ausente ou repetido/);
});


test('rejeita nome acessível do botão transformado em nome de ícone', async () => {
  const f = await fixture();
  await writeFile(f.file('site/dist/ficha/index.html'),
    index.replace('aria-label="Pesquisar"', 'aria-label="north-east-arrow"'));
  rejected(f, /Botão Pesquisar sem nome acessível em português/);
});
test('rejeita botão Pesquisar sem rótulo explícito no SSG', async () => {
  const f = await fixture();
  await writeFile(f.file('site/dist/ficha/index.html'),
    index.replace(' aria-label="Pesquisar"', ''));
  rejected(f, /Botão Pesquisar sem nome acessível em português/);
});


test('rejeita rótulo slug no botão Abrir ficha da página empresa', async () => {
  const f = await fixture();
  await writeFile(f.file('site/dist/ficha/empresa/index.html'),
    empresa.replace('aria-label="Abrir ficha"', 'aria-label="abrir-ficha"'));
  rejected(f, /Botão Abrir ficha sem nome acessível em português/);
});

function v11Index(){const date='2026-08';return {current:date,snapshots:[{date,files:{lookups:{url:'https://archive.org/download/ficha-'+date+'/lookups.json',size:100,sha256:'b'.repeat(64)},companies:{schema_version:'1.1.0',shard_by:'cnpj_base_prefix_or_base36_mod_100_v1',shards:Array.from({length:100},(_,i)=>{const shard=String(i).padStart(2,'0');return {shard,url:'https://archive.org/download/ficha-'+date+'/wire-1.1/companies-'+shard+'.zip',size:100,sha1:'a'.repeat(40)};})}}}]};}
test('publica índice 1.1 opcional byte a byte, sem substituir julho',async()=>{const bytes=Buffer.from(JSON.stringify(v11Index(),null,2)+'\n');const f=await fixture(({file})=>writeFile(file('web/public/manifest-atomic-v1.1.json'),bytes));const result=run(f);assert.equal(result.status,0,result.stderr);assert.deepEqual(await readFile(f.file('site/dist/ficha/manifest-atomic-v1.1.json')),bytes);assert.deepEqual(await readFile(f.file('site/dist/ficha/manifest.json')),f.canonical);});
test('recusa índice opt-in com shard fora do namespace',async()=>{const m=v11Index();m.snapshots[0].files.companies.shards[0].url='https://archive.org/download/ficha-2026-08/companies-00.zip';const f=await fixture(({file})=>writeFile(file('web/public/manifest-atomic-v1.1.json'),JSON.stringify(m)));rejected(f,/Identidade de shard 1.1 inválida/);});

test('recusa índice opt-in sem identidade do lookup',async()=>{const m=v11Index();delete m.snapshots[0].files.lookups;const f=await fixture(({file})=>writeFile(file('web/public/manifest-atomic-v1.1.json'),JSON.stringify(m)));rejected(f,/Lookup da competência ausente/);});
