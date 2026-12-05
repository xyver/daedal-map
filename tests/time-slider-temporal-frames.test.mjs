import assert from 'node:assert/strict';
import test from 'node:test';

import { TimeSlider, TIME_SYSTEM } from '../static/modules/time-slider.js';
import { ChoroplethModel } from '../static/modules/models/model-choropleth.js';
import { MetricDisplayRegistry } from '../static/modules/metric-display-registry.js';

test('timestamp snapshots hold each location until its next authored value', () => {
  const first = Date.parse('2024-06-01T00:00:00Z');
  const second = Date.parse('2024-07-01T00:00:00Z');
  const third = Date.parse('2024-08-01T00:00:00Z');
  const slider = {
    ...TimeSlider,
    useTimestamps: true,
    sortedTimes: [first, second, third],
  };

  try {
    ChoroplethModel.baseGeojson = {
      type: 'FeatureCollection',
      features: [
        { type: 'Feature', properties: { loc_id: 'A' }, geometry: null },
        { type: 'Feature', properties: { loc_id: 'B' }, geometry: null },
      ],
    };
    ChoroplethModel.timeData = {
      [first]: { A: { value: 1 } },
      [second]: { B: { value: 2 } },
      [third]: { A: { value: 3 } },
    };
    ChoroplethModel.timeDataFilled = ChoroplethModel.buildFilledTimeData(slider);

    assert.equal(slider.getDataLookupKey(first - 1), null);
    assert.equal(slider.getDataLookupKey(second - 1), first);
    assert.equal(slider.getDataLookupKey(second), second);
    assert.equal(slider.getDataLookupKey(third + 1), third);

    const before = ChoroplethModel.buildTimeGeojson(slider, first - 1);
    assert.equal(before.features[0].properties.value, undefined);
    const held = ChoroplethModel.buildTimeGeojson(slider, second + 1);
    assert.equal(held.features[0].properties.value, 1);
    assert.equal(held.features[0].properties.data_time, first);
    assert.equal(held.features[1].properties.value, 2);
    const updated = ChoroplethModel.buildTimeGeojson(slider, third);
    assert.equal(updated.features[0].properties.value, 3);
    assert.equal(updated.features[1].properties.value, 2);
    assert.equal(updated.features[1].properties.data_time, second);
  } finally {
    ChoroplethModel.reset();
  }
});

test('focused playback restores the prior slider speed on exit', () => {
  const speedSlider = { value: 0.41 };
  const slider = {
    ...TimeSlider,
    speedSlider,
    speedLabel: { textContent: '' },
    speedSliderValue: 0.41,
    _inEventMode: false,
    _previousSpeedSlider: null,
  };
  slider.setSpeedFromSlider(0.41);
  const originalSteps = slider.stepsPerFrame;
  const start = Date.parse('2026-05-01T00:00:00Z');
  slider.enterEventAnimation(start, start + 60 * 60 * 1000);
  assert.notEqual(slider.speedSliderValue, 0.41);
  slider.enterEventAnimation(start, start + 2 * 60 * 60 * 1000);
  slider.exitEventAnimation();
  assert.equal(slider.speedSliderValue, 0.41);
  assert.equal(slider.stepsPerFrame, originalSteps);
  assert.equal(speedSlider.value, 0.41);
  assert.equal(slider._inEventMode, false);
});

test('switching to a focused fire scale updates the visible title and playback state', () => {
  const start = Date.parse('2019-01-01T00:00:00Z');
  const end = Date.parse('2019-01-20T00:00:00Z');
  const titleLabel = { textContent: 'Year' };
  let playbackSynced = 0;
  const slider = {
    ...TimeSlider,
    titleLabel,
    scales: [
      { id: 'primary', currentTime: 2020 },
      { id: 'fireprog-full-event-id', label: 'Fire Jan 1, 2019 (20d)', granularity: 'daily',
        useTimestamps: true, currentTime: start, timeRange: { min: start, max: end, available: [start, end] } }
    ],
    activeScaleId: 'primary',
    currentTime: 2020,
    configureSliderScale() {},
    renderTabs() {},
    syncPlaybackAvailability() { playbackSynced += 1; }
  };
  try {
    slider.setActiveScale('fireprog-full-event-id');
    assert.equal(slider.activeScaleId, 'fireprog-full-event-id');
    assert.equal(titleLabel.textContent, 'Fire Jan 1, 2019 (20d)');
    assert.equal(playbackSynced, 1);
  } finally {
    ChoroplethModel.reset();
  }
});

test('default playback follows observation cadence across yearly and currency-like series', () => {
  const slider = {
    ...TimeSlider,
    speedLabel: { textContent: '' },
    speedSlider: { value: 0 },
    _speedMode: 'auto',
  };
  const cases = [
    ['yearly', ['2000-01-01', '2001-01-01', '2002-01-01', '2003-01-01'], 365, '1.0yr/sec'],
    ['monthly', ['2024-01-01', '2024-02-01', '2024-03-01', '2024-04-01'], 30, '1mo/sec'],
    ['weekly', ['2024-01-01', '2024-01-08', '2024-01-15', '2024-01-22'], 7, '1w/sec'],
    // One weekend gap should not turn a daily currency series into 2d/sec.
    ['daily', ['2024-01-04', '2024-01-05', '2024-01-08', '2024-01-09'], 1, '1d/sec'],
  ];
  for (const [granularity, dates, expectedDays, expectedLabel] of cases) {
    slider.granularity = granularity;
    slider.sortedTimes = dates.map((date) => Date.parse(`${date}T00:00:00Z`));
    slider.applyAutomaticSpeed();
    const daysPerSecond = slider.stepsPerFrame * TIME_SYSTEM.BASE_STEP_MS *
      (1000 / TIME_SYSTEM.FRAME_INTERVAL_MS) / 86400000;
    assert.ok(Math.abs(daysPerSecond - expectedDays) < expectedDays * 0.1,
      `${granularity}: ${daysPerSecond} days/sec`);
    assert.equal(slider.getEffectiveSpeedLabel(), expectedLabel);
    assert.equal(Number(slider.speedSlider.value), slider.speedSliderValue);
  }

  slider._speedMode = 'manual';
  slider.setSpeedFromSlider(0.42);
  slider.sortedTimes = [Date.parse('2024-01-01'), Date.parse('2025-01-01')];
  slider.applyAutomaticSpeed();
  assert.equal(slider.speedSliderValue, 0.42);
  assert.equal(slider.setSourceAnimationSpeed({ hours_per_second: 24 }), true);
  assert.equal(slider._speedMode, 'source');
  slider.applyAutomaticSpeed();
  assert.equal(slider.getEffectiveSpeedLabel(), '1d/sec');
});

test('automatic speed uses the selected metric observations rather than the merged range', () => {
  const slider = {
    ...TimeSlider,
    metricKey: 'annual',
    granularity: 'yearly',
    _speedMode: 'auto',
    speedLabel: { textContent: '' },
    speedSlider: { value: 0 },
    currentTime: Date.parse('2024-01-01'),
    sortedTimes: [],
    metricYearRanges: {
      annual: { min: 2000, max: 2002, available_years: [2000, 2001, 2002] },
      sparse: { min: 2021, max: 2023, available_years: [2021, 2023] },
    },
  };
  slider.applyCurrentMetricTimeRange();
  slider.applyAutomaticSpeed();
  assert.equal(slider.sortedTimes.length, 3);
  assert.equal(slider.getEffectiveSpeedLabel(), '1.0yr/sec');

  slider.metricKey = 'sparse';
  slider.applyCurrentMetricTimeRange();
  slider.applyAutomaticSpeed();
  assert.equal(slider.sortedTimes.length, 2);
  assert.equal(slider.getEffectiveSpeedLabel(), '2.0yr/sec');
});

test('sparse frame cache holds prior metrics without allocating every location-year pair', () => {
  const slider = { ...TimeSlider, useTimestamps: false };
  const features = Array.from({ length: 1200 }, (_, i) => ({
    type: 'Feature', geometry: null, properties: { loc_id: `L${i}` },
  }));
  try {
    ChoroplethModel.baseGeojson = { type: 'FeatureCollection', features };
    ChoroplethModel.timeData = {
      2000: Object.fromEntries(features.map((feature, i) => [feature.properties.loc_id, { population: i }])),
      2020: { L0: { 'Debt service (% of GDP)': 0.01 } },
    };
    ChoroplethModel.timeDataFilled = ChoroplethModel.buildFilledTimeData(slider);
    const frame = ChoroplethModel.buildTimeGeojson(slider, slider.yearToTimestamp(2020));
    assert.equal(frame.features.length, 1200);
    assert.equal(frame.features[0].properties.population, 0);
    assert.equal(frame.features[0].properties['Debt service (% of GDP)'], 0.01);
    assert.equal(frame.features[1199].properties.population, 1199);
    assert.equal(Object.keys(ChoroplethModel.timeDataFilled).length, 1200);
    const earlier = ChoroplethModel.buildTimeGeojson(slider, slider.yearToTimestamp(2000));
    assert.equal(earlier.features[0].properties['Debt service (% of GDP)'], undefined);
  } finally {
    ChoroplethModel.reset();
  }
});

test('metric display retains only its own value from a broad merged response', () => {
  try {
    const manyMetrics = Object.fromEntries(Array.from({ length: 80 }, (_, i) => [`metric_${i}`, i]));
    const display = MetricDisplayRegistry.upsertFromPayload('explore', {
      data_type: 'metrics', source_id: 'broad', metric_key: 'metric_17',
      geojson: { type: 'FeatureCollection', features: [{
        type: 'Feature', geometry: null,
        properties: { loc_id: 'AUS', name: 'Australia', ...manyMetrics },
      }] },
    });
    assert.equal(display.feature_map.get('AUS').metric_17, 17);
    assert.equal(display.feature_map.get('AUS').metric_79, undefined);
    assert.ok(Object.keys(display.geojson.features[0].properties).length < 10);
  } finally {
    MetricDisplayRegistry.clearAll();
  }
});
