import {test} from 'node:test';
import assert from 'node:assert/strict';
import {rangeFacts, disasterSummary} from '../static/modules/shared/disaster-summary.mjs';

test('disaster report uses the final URL and exact response, including repeated loads', () => {
  const cache = {};
  const url = 'http://localhost/events?min_magnitude=4.5&start=1&end=2';
  const features = Array.from({length: 150000}, (_, i) => ({properties:{year:i ? 2023 : 2017}}));
  const fact = rangeFacts(cache, 'earthquakes', url, features);
  const text = disasterSummary([fact], Date.UTC(2017,0), Date.UTC(2026,11));
  assert.match(text, /M4.5.*150,000.*2017-2023/);
  assert.deepEqual(rangeFacts(cache, 'earthquakes', url), fact);
  assert.equal(rangeFacts(cache, 'earthquakes', url.replace('4.5','5.5')).count, undefined);
  assert.equal(rangeFacts({}, 'earthquakes', url).count, undefined);
  const empty = rangeFacts(cache, 'floods', 'http://localhost/floods?min_severity=2', []);
  assert.match(disasterSummary([empty], 0, 1), /Floods severity 2[+] - 0$/);
});
