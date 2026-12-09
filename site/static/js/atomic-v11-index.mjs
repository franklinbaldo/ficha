import {validateManifest, fetchManifest, lookupPin} from './catalog.mjs';

const WIRE = '1.1.0';
const MAPPING = 'cnpj_base_prefix_or_base36_mod_100_v1';
const INDEX = '/ficha/manifest-atomic-v1.1.json';
const archive = (date, shard) => 'https://archive.org/download/ficha-' + date + '/wire-1.1/companies-' + shard + '.zip';

export function shardV11(root) {
  if (typeof root !== 'string' || !/^[A-Z0-9]{8}$/.test(root)) throw new Error('Raiz inválida');
  const p = root.slice(0, 2);
  return /^\d{2}$/.test(p) ? p : String(parseInt(p, 36) % 100).padStart(2, '0');
}

export function validateAtomicV11Index(raw) {
  const manifest = validateManifest(raw);
  if (manifest.snapshots.some(snapshot => snapshot.date > manifest.current)) {
    throw new Error('Competência current 1.1 anterior à última publicada');
  }
  for (const {date, files} of manifest.snapshots) {
    lookupPin(files, date);
    if (Object.hasOwn(files.lookups, 'shards')) throw new Error('Lookup 1.1 não pode ser particionado');
    const layer = files.companies;
    if (Object.hasOwn(files, 'companies_zip') || layer?.schema_version !== WIRE ||
        layer.shard_by !== MAPPING || !Array.isArray(layer.shards) || layer.shards.length !== 100) {
      throw new Error('Camada opt-in 1.1 inválida: ' + date);
    }
    for (const entry of layer.shards) {
      if (Object.hasOwn(entry, 'schema_version') || entry.url !== archive(date, entry.shard) ||
          !Number.isSafeInteger(entry.size) || entry.size <= 0 ||
          typeof entry.sha1 !== 'string' || !/^[0-9a-f]{40}$/.test(entry.sha1)) {
        throw new Error('Identidade de shard 1.1 inválida: ' + date + '/' + entry.shard);
      }
    }
  }
  return manifest;
}

export async function fetchAtomicV11Index({fetchImpl = fetch} = {}) {
  // Preserve full-body and partial-response checks in the existing catalogue reader.
  let missing = false;
  const manifest = await fetchManifest({url:INDEX, fetchImpl:async (url, options) => {
    const response = await fetchImpl(url, options);
    if (response.status === 404) {
      missing = true;
      // Keep 404 distinct from every other transport failure.
      throw new Error('Opt-in index unavailable');
    }
    return response;
  }}).catch(error => { if (missing) return null; throw error; });
  return manifest === null ? null : validateAtomicV11Index(manifest);
}

export function planAtomicV11Root(manifest, date, root) {
  const checked = validateAtomicV11Index(manifest);
  const snapshot = checked.snapshots.find(s => s.date === date);
  if (!snapshot) throw new Error('Competência 1.1 não publicada');
  const shard = shardV11(root);
  const entry = snapshot.files.companies.shards.find(s => s.shard === shard);
  const member = root.slice(0,2) + '/' + root.slice(2,5) + '/' + root.slice(5) + '.pb';
  return Object.freeze({date,root,shard,archiveUrl:entry.url,memberUrl:entry.url+'/'+member,
    wire:WIRE,declaredWire:WIRE,decoderProfile:WIRE,wireProvenance:'declared',
    producerSemantics:'unattested'});
}
