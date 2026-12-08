import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

// Run the actual post-deploy branch offline, even though verify is skipped on PRs.
const workflow = readFileSync(new URL('../../.github/workflows/deploy.yml', import.meta.url), 'utf8');
const verify = workflow.split('\n  verify:\n')[1];
assert.ok(verify, 'verify job missing');
const block = verify.match(/^ {10}if test -f web\/public\/manifest-atomic-v1\.1\.json; then\n[\s\S]*?^ {10}fi$/m)?.[0];
assert.ok(block, 'public opt-in index verification missing');

const curlDouble = `
curl() {
  local fail=0 format='' output=''
  while (( $# )); do
    case "$1" in
      -fsSL) fail=1; shift ;;
      -sSL) shift ;;
      --retry) shift 2 ;;
      -o) output="$2"; shift 2 ;;
      -w) format="$2"; shift 2 ;;
      https://fixture.invalid/manifest-atomic-v1.1.json) shift ;;
      *) return 99 ;;
    esac
  done
  [[ -n "$output" ]] || return 99
  [[ "$FIXTURE_HTTP" != network ]] || return 7
  if (( fail && FIXTURE_HTTP >= 400 )); then return 22; fi
  printf '%s' "$FIXTURE_BODY" > "$output"
  if [[ "$format" == '%{http_code}' ]]; then printf '%s' "$FIXTURE_HTTP"; fi
}
`;

for (const [label, present, status, body, expected] of [
  ['present, identical', true, '200', 'exact', true],
  ['present, different', true, '200', 'stale', false],
  ['present, missing', true, '404', '', false],
  ['absent, missing', false, '404', '', true],
  ['absent, stale public index', false, '200', 'stale', false],
  ['absent, forbidden', false, '403', '', false],
  ['absent, server error', false, '500', '', false],
  ['absent, transport failure', false, 'network', '', false],
]) {
  test(`Pages opt-in index: ${label}`, () => {
    const cwd = mkdtempSync(join(tmpdir(), 'ficha-pages-v11-'));
    try {
      mkdirSync(join(cwd, 'web/public'), { recursive: true });
      if (present) writeFileSync(join(cwd, 'web/public/manifest-atomic-v1.1.json'), 'exact');
      const result = spawnSync('bash', ['-c', `set -euo pipefail\nBASE=https://fixture.invalid\n${curlDouble}\n${block}`], {
        cwd, encoding: 'utf8', env: { ...process.env, FIXTURE_HTTP: status, FIXTURE_BODY: body },
      });
      assert.ifError(result.error);
      assert.equal(result.signal, null);
      assert.equal(result.status === 0, expected, result.stderr);
    } finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  });
}
