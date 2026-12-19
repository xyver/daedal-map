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

test('year ranges', () => {
  const { start, end } = kitTime.yearRangeMs(2020);
  assert.equal(start, kitTime.parse(2020, 'year')[0]);
  assert.equal(end + 1, kitTime.parse(2021, 'year')[0]);
  assert.equal(kitTime.yearRangeMs(-1).end + 1, kitTime.parse(1, 'year')[0]);
  assert.equal(kitTime.yearRangeMs(50).start, kitTime.parse(50, 'year')[0]);
});

test('animation times keep epoch zero and use UTC regardless of local timezone', () => {
  const time = kitTime.animationTime;
  assert.equal(time(0), 0);
  assert.equal(time(-1), -1);
  assert.equal(time('1970-01-01 00:00:00'), 0);
  assert.equal(time('1970-01-01T01:00:00+01:00'), 0);
  assert.equal(time('1969-12-31T23:59:59.999999Z'), -1);
  assert.equal(time('-0001-01-01'), kitTime.parse(-1, 'year')[0]);
  for (const bad of [null, '', 'local_only', '2025-02-29T12:00:00', '2000-01-01T25:00:00Z', false, NaN]) {
    assert.ok(Number.isNaN(time(bad)));
  }
});
