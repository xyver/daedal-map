import test from 'node:test';
import assert from 'node:assert/strict';

import { disasterSourceLinks } from '../static/modules/disaster-source-links.js';

test('disaster popup uses provider-native event IDs over catalog links', () => {
  const inputs = [
    ['earthquake', { event_id: 'usgs_comcat:official19600522191120_30', source_url: 'https://www.usgs.gov/' },
      'https://earthquake.usgs.gov/earthquakes/eventpage/official19600522191120_30'],
    ['earthquake', { event_id: 'noaa_significant:9799' },
      'https://www.ngdc.noaa.gov/hazel/view/hazards/earthquake/event-more-info/9799'],
    ['tsunami', { event_id: 'TS001902' },
      'https://www.ngdc.noaa.gov/hazel/view/hazards/tsunami/event-more-info/1902'],
    ['volcano', { event_id: 'noaa_volcanic_impact_episodes:4153', volcano_number: 357031, source_event_id: '4153' },
      'https://www.ngdc.noaa.gov/hazel/view/hazards/volcano/event-more-info/4153'],
    ['volcano', { event_id: 'WORLD-VOLC-15902', volcano_number: 263250 },
      'https://volcano.si.edu/volcano.cfm?vn=263250&vtab=Eruptions#erupt_15902'],
    ['hurricane', { storm_id: '2019236N10314', source_page_url: 'https://www.nhc.noaa.gov/' },
      'https://ncics.org/ibtracs/index.php?name=v04r01-2019236N10314'],
    ['flood', { event_id: 'noaa_storm_events_floods:1318063' },
      'https://www.ncei.noaa.gov/access/storm-events-database/event-details/1318063'],
  ];
  for (const [type, row, expected] of inputs) {
    assert.equal(disasterSourceLinks(type, row).eventUrl, expected, type);
  }
});

test('an exact report leads the storm link while catalog fallbacks stay separate', () => {
  const report = 'https://www.nhc.noaa.gov/data/tcr/AL052019_Dorian.pdf#page=8';
  const advisory = 'https://www.nhc.noaa.gov/archive/2019/al05/al052019.public.001.shtml';
  const storm = disasterSourceLinks('hurricane', {
    source_url: report, storm_id: '2019236N10314', source_product_url: advisory,
  });
  assert.equal(storm.eventUrl, report);
  assert.equal(storm.productUrl, advisory);
  const tornado = disasterSourceLinks('tornado', {
    source_event_id: '1104271719', source_id: 'spc_tornado', source_event_url: 'file:///tmp/popup',
  });
  assert.equal(tornado.eventUrl, null);
  assert.equal(tornado.catalogUrl, 'https://www.ncei.noaa.gov/access/storm-events-database');
  assert.equal(disasterSourceLinks('flood', { event_id: 'dfo_v090:5268' }).eventUrl, null);
});

test('Explore renders distinct event and generator links and labels earthquake impact figures', async () => {
  const { document, window } = globalThis;
  globalThis.document = { readyState: 'loading', addEventListener() {}, getElementById() { return null; } };
  globalThis.window = { addEventListener() {}, location: { search: '', origin: 'https://app.daedalmap.com' } };
  try {
    const { DisasterPopup } = await import('../static/modules/disaster-popup.js');
    const html = DisasterPopup.buildSourceTab({
      event_id: 'noaa_ncei_hazel:1902',
      generator_earthquake_source_url: 'https://www.ngdc.noaa.gov/hazel/view/hazards/earthquake/event-more-info/4227',
    }, 'tsunami');
    assert.match(html, /tsunami\/event-more-info\/1902/);
    assert.match(html, /Earthquake generator.*earthquake\/event-more-info\/4227/);
    assert.match(html, /hazard-service\/api\/v1\/tsunamis\/events\/1902/);
    assert.match(html, /hazard-service\/api\/v1\/earthquakes\/4227/);
    assert.match(DisasterPopup.buildSourceTab({ event_id: 'dfo_v090:5268' }, 'flood'), /Source catalog/);
    const impact = DisasterPopup.buildImpactTab({ reported_deaths: 1475, reported_total_deaths: 18428 }, 'earthquake');
    assert.match(impact, /Earthquake-attributed deaths/);
    assert.match(impact, /Reported total deaths/);
  } finally {
    globalThis.document = document;
    globalThis.window = window;
  }
});

test('NOAA JSON links keep provider record IDs and exclude lookalike hosts', () => {
  const url = 'https://www.ngdc.noaa.gov/hazel/hazard-service/api/v1';
  assert.equal(disasterSourceLinks('earthquake', {
    event_id: 'usgs_comcat:usp0008rpa', noaa_significant_match_id: 5501,
  }).eventJsonUrl, `${url}/earthquakes/5501`);
  assert.equal(disasterSourceLinks('volcano', {
    event_id: 'noaa_volcanic_impact_episodes:4153',
  }).eventJsonUrl, `${url}/volcanoes/4153`);
  assert.equal(disasterSourceLinks('tsunami', {
    generator_earthquake_source_url: 'https://www.ngdc.noaa.gov.example.org/hazel/view/hazards/earthquake/event-more-info/4227',
  }).earthquakeGeneratorJsonUrl, null);
});
