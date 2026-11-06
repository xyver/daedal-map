/**
 * Shared chat helpers for display color and lifecycle commands across lanes.
 */

import { MetricDisplayRegistry } from '../metric-display-registry.js';
export function getNamedColors() {
  return {
    red: '#ef4444',
    blue: '#3b82f6',
    green: '#10b981',
    orange: '#f59e0b',
    yellow: '#eab308',
    purple: '#8b5cf6',
    pink: '#ec4899',
    cyan: '#06b6d4',
    teal: '#14b8a6'
  };
}

function normalizeCommandText(value) {
  return String(value || '')
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, ' ');
}

function hasMetricStyleTarget(normalized, metricState) {
  if (!metricState) return false;
  if (/\b(this|that|current|selected|active|shown)\b/.test(normalized) && /\b(data|layer|map|metric)\b/.test(normalized)) {
    return true;
  }
  const candidates = [
    metricState.source_id,
    metricState.source_name,
    metricState.metric_key,
    ...(Array.isArray(metricState.available_metrics) ? metricState.available_metrics : [])
  ]
    .map(normalizeCommandText)
    .filter(Boolean);

  return candidates.some((candidate) => candidate && normalized.includes(candidate));
}

export function parseDisplayStyleCommand(query, options = {}) {
  const normalized = String(query || '').trim().toLowerCase();
  if (!normalized) return null;
  if (!/(red|blue|green|orange|yellow|purple|pink|cyan|teal)/.test(normalized)) return null;
  const namedColors = getNamedColors();
  const colorNameMatch = normalized.match(/(red|blue|green|orange|yellow|purple|pink|cyan|teal)/);
  const requestedColorName = colorNameMatch?.[1] || '';
  const requestedColor = requestedColorName ? namedColors[requestedColorName] : null;

  const app = options.App || null;
  const metricState = typeof app?.getCurrentMetricDisplayState === 'function'
    ? app.getCurrentMetricDisplayState()
    : null;

  if (!metricState) return null;
  if (!hasMetricStyleTarget(normalized, metricState)) return null;
  return {
    choroplethStyleUpdates: {
      paletteBaseColor: requestedColor
    },
    reply: 'Updated the current data colors.'
  };
}

// =============================================================================
// Per-display remove/hide lifecycle commands
// =============================================================================
//
// Deterministic parser for commands like:
//   "remove the flood risk layer"
//   "hide fire risk"
//   "unhide flood risk" / "show the flood risk layer again"
// Matches the same deterministic-regex style used by parseDisplayStyleCommand
// above: no LLM, fall through to null (normal chat path) on anything not
// confidently matched.

function tokensForDisplay(display) {
  return [
    display?.source_id,
    display?.source_name,
    display?.metric_key,
    ...(Array.isArray(display?.available_metrics) ? display.available_metrics : [])
  ]
    .map(normalizeCommandText)
    .filter(Boolean);
}

function matchDisplayByText(laneDisplays, normalizedDescriptor) {
  if (!normalizedDescriptor) return null;
  for (const display of laneDisplays) {
    const tokens = tokensForDisplay(display);
    for (const token of tokens) {
      if (!token) continue;
      if (token === normalizedDescriptor || token.includes(normalizedDescriptor) || normalizedDescriptor.includes(token)) {
        return display;
      }
    }
  }
  return null;
}

function stripLifecycleWords(text) {
  return String(text || '')
    .replace(/\blayer\b/g, '')
    .replace(/\bdisplay\b/g, '')
    .replace(/\s+/g, ' ')
    .trim();
}

export function parseDisplayLifecycleCommand(ctx, query, options = {}, deps = {}) {
  const normalized = normalizeCommandText(query);
  if (!normalized) return null;
  const registry = MetricDisplayRegistry;
  if (!registry) return null;

  let action = null;
  let descriptor = '';

  let match = normalized.match(/^(?:remove|delete|drop)\s+(?:the\s+)?(.+)$/);
  if (match) {
    action = 'remove';
    descriptor = match[1];
  }

  if (!action) {
    match = normalized.match(/^(?:unhide|restore)\s+(?:the\s+)?(.+)$/);
    if (match) {
      action = 'show';
      descriptor = match[1];
    }
  }

  if (!action) {
    match = normalized.match(/^show\s+(?:the\s+)?(.+?)\s+again$/);
    if (match) {
      action = 'show';
      descriptor = match[1];
    }
  }

  if (!action) {
    match = normalized.match(/^hide\s+(?:the\s+)?(.+)$/);
    if (match) {
      action = 'hide';
      descriptor = match[1];
    }
  }

  if (!action) return null;

  descriptor = stripLifecycleWords(descriptor);
  if (!descriptor) return null;

  const mode = options.mode || ctx?.mode || 'explore';
  const laneDisplays = registry.getLaneDisplays(mode);
  if (!laneDisplays.length) return null;

  const target = matchDisplayByText(laneDisplays, descriptor);
  if (!target) return null;

  const label = target.source_name || target.metric_key || 'layer';
  const reply = action === 'remove'
    ? `Removed the ${label} layer.`
    : action === 'hide'
      ? `Hid the ${label} layer.`
      : `Restored the ${label} layer.`;

  return {
    action,
    lane: mode,
    displayId: target.display_id,
    label,
    reply
  };
}

export function getDisplayFallbackMessage(response) {
  if (!response) return '';
  const featureCount = response?.geojson?.features?.length || 0;
  if (!featureCount) return '';
  const sourceId = String(response?.source_id || '').trim();
  if (response?.raster || /lst|raster|heat/i.test(sourceId)) {
    return `Highlighted ${featureCount} raster-linked area${featureCount === 1 ? '' : 's'} on the map.`;
  }
  return `Highlighted ${featureCount} matching feature${featureCount === 1 ? '' : 's'} on the map.`;
}
