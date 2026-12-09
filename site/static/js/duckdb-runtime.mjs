/** Browser-only DuckDB loader. Exact version pinned; remote CDN loading is a
 * temporary migration boundary and is NOT an offline/integrity guarantee. */
const DUCKDB_ESM = 'https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.33.1-dev45.0/+esm';

export async function createDuckDBEngine({
  loadModule = () => import(DUCKDB_ESM),
  WorkerImpl = Worker,
  URLImpl = URL,
  BlobImpl = Blob,
  disposeTimeoutMs = 1000,
} = {}) {
  const duckdb = await loadModule();
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  if (!bundle?.mainWorker || !bundle.mainModule) {
    throw new Error('DuckDB-WASM: bundle incompleto');
  }
  // Mirrors web/src/lib/analytical.ts: worker script URL comes from the
  // selected DuckDB bundle, not from user input or the dataset manifest.
  const source = 'importScripts(' + JSON.stringify(bundle.mainWorker) + ');';
  const blobURL = URLImpl.createObjectURL(new BlobImpl([source], { type: 'text/javascript' }));
  let worker;
  try {
    worker = new WorkerImpl(blobURL);
  } finally {
    URLImpl.revokeObjectURL(blobURL);
  }
  let db;
  let disposal;
  // Own the worker independently of the DuckDB RPC wrapper. A rejected
  // terminate RPC must not leave it alive when the next query starts.
  const dispose = () => disposal ??= (async () => {
    let timer;
    try {
      await Promise.race([
        Promise.resolve().then(() => db?.terminate()),
        new Promise(resolve => { timer = setTimeout(resolve, disposeTimeoutMs); }),
      ]);
    } finally {
      clearTimeout(timer);
      await worker.terminate();
    }
  })();
  try {
    db = new duckdb.AsyncDuckDB(new duckdb.ConsoleLogger(), worker);
    await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
    return { db, duckdb, dispose };
  } catch (error) {
    try { await dispose(); } catch { /* preserve the initialization error */ }
    throw error;
  }
}
