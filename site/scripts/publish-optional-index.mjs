import assert from 'node:assert/strict';
import { lstat, readFile, writeFile } from 'node:fs/promises';

// This does not promote current in the legacy catalogue. The output tree must
// be fresh; never inherit a previous opt-in catalogue when its source is absent.
export async function publishOptionalIndex(source, target, validate) {
  try {
    await lstat(target);
    throw new Error('Índice opt-in de destino já existe; não sobrescrever');
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  let stat;
  try { stat = await lstat(source); }
  catch (error) {
    if (error?.code === 'ENOENT') return false;
    throw error;
  }
  if (!stat.isFile() || stat.isSymbolicLink()) {
    throw new Error('Índice opt-in exige arquivo regular');
  }
  const bytes = await readFile(source);
  validate(JSON.parse(new TextDecoder('utf-8', {fatal:true}).decode(bytes)));
  await writeFile(target, bytes, {flag:'wx'});
  assert.deepStrictEqual(await readFile(target), bytes);
  return true;
}
