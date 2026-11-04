// Import kit time contract, JavaScript side: the same cases as
// tests/test_import_kit_time.py, run with `node --test tests/import_kit_time.test.mjs`.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import * as kitTime from '../static/modules/shared/time.mjs';

const cases = JSON.parse(readFileSync(fileURLToPath(new URL('../import_kit/time_cases.json', import.meta.url)), 'utf8'));

for (const c of cases.cases) {
  test(`${c.precision}:${c.value}`, () => {
    const [ms, precision] = kitTime.parse(c.value, c.precision);
    assert.deepEqual([ms, precision], [c.epoch_ms, c.precision]);
    assert.equal(kitTime.periodYear(ms, precision), c.period_year);
    assert.equal(kitTime.format(ms, precision), c.label);
    assert.equal(kitTime.periodStart(ms, precision), ms);
  });
}

for (const c of cases.errors) {
  test(`rejects ${c.precision}:${c.value}`, () => {
    assert.throws(() => kitTime.parse(c.value, c.precision));
  });
}

test('no year zero', () => {
  assert.equal(kitTime.toAstronomical(-1), 0);
  assert.equal(kitTime.toHistorical(0), -1);
  assert.throws(() => kitTime.toAstronomical(0));
});
