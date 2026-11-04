import { TIMESTAMP_GRANULARITIES } from './time-slider.js';

function coerceAvailableTimes(rawRange, timeData) {
  if (Array.isArray(rawRange?.available)) {
    return rawRange.available;
  }
  if (Array.isArray(rawRange?.available_years)) {
    return rawRange.available_years;
  }
  if (Array.isArray(rawRange)) {
    return rawRange;
  }
  return Object.keys(timeData || {});
}

function coerceMinMax(rawRange, availableTimes) {
  if (rawRange && !Array.isArray(rawRange)) {
    if (rawRange.min != null || rawRange.max != null) {
      return {
        min: rawRange.min,
        max: rawRange.max
      };
    }
  }

  if (Array.isArray(rawRange) && rawRange.length >= 2) {
    return {
      min: rawRange[0],
      max: rawRange[rawRange.length - 1]
    };
  }

  if (availableTimes.length) {
    const sorted = [...availableTimes].sort((a, b) => Number(a) - Number(b));
    return {
      min: sorted[0],
      max: sorted[sorted.length - 1]
    };
  }

  return { min: null, max: null };
}

// The server declares the granularity; a payload that does not is yearly.
function declaredGranularity(rawRange, data) {
  return rawRange?.granularity || data?.time_granularity || data?.granularity || 'yearly';
}

function sortTemporalValues(values) {
  return [...new Set(values)].sort((a, b) => Number(a) - Number(b));
}

export function getTemporalMetricPayload(data) {
  const timeData = data?.time_data || data?.year_data || null;
  const rawRange = data?.time_range || data?.year_range || null;
  if (!timeData || !rawRange) return null;

  const available = coerceAvailableTimes(rawRange, timeData);
  const { min, max } = coerceMinMax(rawRange, available);
  const granularity = declaredGranularity(rawRange, data);
  const useTimestamps = Boolean(rawRange?.useTimestamps) || TIMESTAMP_GRANULARITIES.has(granularity);

  return {
    timeData,
    timeRange: {
      min,
      max,
      available,
      granularity,
      useTimestamps
    },
    metricTimeRanges: data?.metric_time_ranges || data?.metric_year_ranges || {},
    availableMetrics: data?.available_metrics || [],
    metricKey: data?.metric_key || null
  };
}

export function hasTemporalMetricPayload(data) {
  return Boolean(getTemporalMetricPayload(data));
}

export function mergeTemporalMetricPayload(existing, incoming) {
  const existingTemporal = getTemporalMetricPayload(existing);
  const incomingTemporal = getTemporalMetricPayload(incoming);
  if (!existingTemporal || !incomingTemporal) {
    return incomingTemporal || existingTemporal || null;
  }

  const mergedTimeData = { ...(existingTemporal.timeData || {}) };
  for (const [timeKey, locData] of Object.entries(incomingTemporal.timeData || {})) {
    if (!mergedTimeData[timeKey]) {
      mergedTimeData[timeKey] = {};
    }
    for (const [locId, metrics] of Object.entries(locData || {})) {
      if (!mergedTimeData[timeKey][locId]) {
        mergedTimeData[timeKey][locId] = {};
      }
      Object.assign(mergedTimeData[timeKey][locId], metrics || {});
    }
  }

  const mergedAvailable = sortTemporalValues([
    ...(existingTemporal.timeRange?.available || []),
    ...(incomingTemporal.timeRange?.available || [])
  ]);

  const mergedMin = existingTemporal.timeRange?.min != null && incomingTemporal.timeRange?.min != null
    ? Math.min(existingTemporal.timeRange.min, incomingTemporal.timeRange.min)
    : (existingTemporal.timeRange?.min ?? incomingTemporal.timeRange?.min ?? null);
  const mergedMax = existingTemporal.timeRange?.max != null && incomingTemporal.timeRange?.max != null
    ? Math.max(existingTemporal.timeRange.max, incomingTemporal.timeRange.max)
    : (existingTemporal.timeRange?.max ?? incomingTemporal.timeRange?.max ?? null);

  return {
    timeData: mergedTimeData,
    timeRange: {
      min: mergedMin,
      max: mergedMax,
      available: mergedAvailable,
      granularity: incomingTemporal.timeRange?.granularity || existingTemporal.timeRange?.granularity || 'yearly',
      useTimestamps: Boolean(
        incomingTemporal.timeRange?.useTimestamps ||
        existingTemporal.timeRange?.useTimestamps
      )
    },
    metricTimeRanges: {
      ...(existingTemporal.metricTimeRanges || {}),
      ...(incomingTemporal.metricTimeRanges || {})
    },
    availableMetrics: [...new Set([
      ...(existingTemporal.availableMetrics || []),
      ...(incomingTemporal.availableMetrics || [])
    ])],
    metricKey: incomingTemporal.metricKey || existingTemporal.metricKey || null
  };
}
