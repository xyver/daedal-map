// Capture the final URL after overlay overrides. Never infer dates from the
// union cache, which may contain other windows or less restrictive filters.
const ranges = new WeakMap();

export function rangeFacts(cache, id, url, features) {
  const params = new URL(url).searchParams;
  const key = url;
  if (features) {
    let first = Infinity, last = -Infinity;
    for (const feature of features) {
      const year = Number(feature.properties?.year);
      if (Number.isInteger(year) && year > 0) {
        first = Math.min(first, year);
        last = Math.max(last, year);
      }
    }
    if (!ranges.has(cache)) ranges.set(cache, new Map());
    ranges.get(cache).set(key, { count: features.length, first, last });
  }
  return { id, params, ...ranges.get(cache)?.get(key) };
}

export function disasterSummary(facts, start, end) {
  const year = ms => new Date(ms).getUTCFullYear();
  const rows = facts.map(({id, params, count, first, last}) => {
    const threshold = (key, prefix = '', unit = '') => {
      const raw = params.get(key);
      return raw && /^(?:EF|Cat)?[0-9]+(?:[.][0-9]+)?$/.test(raw)
        ? ' ' + prefix + raw + unit + '+' : '';
    };
    const label = {
      earthquakes: 'Earthquakes' + threshold('min_magnitude', 'M'),
      hurricanes: 'Hurricanes' + threshold('min_category'),
      volcanoes: 'Eruptions' + threshold('min_vei', 'VEI ') +
        (params.get('exclude_ongoing') === 'true' ? ' (ongoing excluded)' : ''),
      wildfires: 'Wildfires' + threshold('min_area_km2', '', ' km2'),
      tsunamis: 'Tsunamis',
      tornadoes: 'Tornadoes' + threshold('min_scale'),
      floods: 'Floods' + threshold('min_severity', 'severity ')
    }[id];
    const years = Number.isFinite(first) ? ' (' + first + (last === first ? '' : '-' + last) + ')' : '';
    return label + (count == null ? ' (cached range)' : ' - ' + count.toLocaleString('en-US') + years);
  });
  return ['Disaster layers for ' + year(start) + '-' + year(end) + '. Counts and years reflect matching records.', ...rows].join('\n');
}
