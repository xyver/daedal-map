/**
 * Chat payload assembly helpers.
 */

import { CONFIG } from '../config.js';
import { MapAdapter } from '../map-adapter.js';
import { OverlayController } from '../overlay-controller.js';
import { OverlaySelector, getOpsFeedIdForOverlay } from '../overlay-selector.js';
import * as SavedOrders from '../order/saved.js';
import { TimeSlider } from '../time-slider.js';
import { TutorialMode } from '../tutorial-mode.js';
import { getLoadedDataList } from '../chat-panel.js';

export function getActiveOverlays() {
  const activeList = OverlaySelector.getActiveOverlays();
  if (activeList.length === 0) {
    return { type: null, filters: {} };
  }

  const primaryOverlay = activeList[0];
  const filters = OverlayController.getActiveFilters(primaryOverlay) || {};

  return {
    type: primaryOverlay,
    filters,
    allActive: activeList
  };
}

function getActiveOpsFeedIds() {
  const activeList = OverlaySelector.getActiveOverlays();
  const feedIds = [];
  for (const overlayId of activeList) {
    const feedId = String(getOpsFeedIdForOverlay(overlayId) || '').trim();
    if (feedId && !feedIds.includes(feedId)) {
      feedIds.push(feedId);
    }
  }
  return feedIds;
}

function summarizeOverlayForChat(overlay) {
  const overlayId = String(overlay?.id || '').trim();
  if (!overlayId) return null;
  const feedId = String(getOpsFeedIdForOverlay(overlayId) || '').trim();
  return {
    id: overlayId,
    label: String(overlay?.label || overlayId).trim(),
    model: String(overlay?.model || '').trim(),
    live: Boolean(overlay?.live),
    ...(feedId ? { feedId } : {})
  };
}

function getOverlayAvailabilityForChat() {
  const activeIds = new Set(OverlaySelector.getActiveOverlays());
  const visibleOverlays = OverlaySelector.getVisibleOverlays();
  const available = [];
  const inactive = [];
  for (const overlay of visibleOverlays) {
    const summary = summarizeOverlayForChat(overlay);
    if (!summary) continue;
    available.push(summary);
    if (!activeIds.has(summary.id)) {
      inactive.push(summary);
    }
  }
  return { available, inactive };
}

export function getCacheStats() {
  const stats = {};
  const activeList = OverlaySelector.getActiveOverlays();

  for (const overlayId of activeList) {
    const cached = OverlayController.getCachedData(overlayId);
    if (cached && cached.features) {
      const features = cached.features;
      stats[overlayId] = {
        count: features.length,
        years: OverlayController.getLoadedYears(overlayId),
        loadedFilters: OverlayController.getLoadedFilters(overlayId) || {}
      };

      if (overlayId === 'earthquakes') {
        const mags = features.map(f => f.properties?.magnitude).filter(m => m != null);
        if (mags.length > 0) {
          stats[overlayId].minMag = mags.reduce((a, b) => Math.min(a, b));
          stats[overlayId].maxMag = mags.reduce((a, b) => Math.max(a, b));
        }
      } else if (overlayId === 'hurricanes') {
        const cats = features.map(f => f.properties?.max_category).filter(c => c != null);
        if (cats.length > 0) {
          stats[overlayId].categories = [...new Set(cats)].sort();
        }
      } else if (overlayId === 'wildfires') {
        const areas = features.map(f => f.properties?.area_km2).filter(a => a != null);
        if (areas.length > 0) {
          stats[overlayId].minAreaKm2 = areas.reduce((a, b) => Math.min(a, b));
          stats[overlayId].maxAreaKm2 = areas.reduce((a, b) => Math.max(a, b));
        }
      } else if (overlayId === 'volcanoes') {
        const veis = features.map(f => f.properties?.vei).filter(v => v != null);
        if (veis.length > 0) {
          stats[overlayId].minVei = veis.reduce((a, b) => Math.min(a, b));
          stats[overlayId].maxVei = veis.reduce((a, b) => Math.max(a, b));
        }
      } else if (overlayId === 'tornadoes') {
        const scales = features.map(f => f.properties?.scale).filter(s => s != null);
        if (scales.length > 0) {
          stats[overlayId].scales = [...new Set(scales)].sort();
        }
      }
    }
  }

  return stats;
}

export function getTimeState() {
  return {
    available: true,
    isLiveLocked: TimeSlider.isLiveLocked || false,
    isLiveMode: TimeSlider.isLiveMode || false,
    currentTime: TimeSlider.currentTime,
    currentTimeFormatted: TimeSlider.formatTimeLabel(TimeSlider.currentTime) || null,
    minTime: TimeSlider.minTime,
    maxTime: TimeSlider.maxTime,
    granularity: TimeSlider.granularity || 'yearly',
    timezone: TimeSlider.liveTimezone || 'local'
  };
}

export function buildPayload(ctx, query, resolvedLocation = null, extraOptions = {}, modeOverride = ctx.mode, orderPanel = null) {
  const view = MapAdapter.getView();

  if (!resolvedLocation) {
    const navLocations = orderPanel?.currentOrder?.navigationLocations;
    if (navLocations && navLocations.length === 1) {
      const loc = navLocations[0];
      resolvedLocation = {
        loc_id: loc.loc_id,
        iso3: loc.iso3,
        matched_term: loc.matched_term,
        country_name: loc.country_name
      };
    }
  }

  const normalizedQuery = String(query || '').trim();
  // A selected popup is useful only when the user deliberately refers to it.
  // Sending every old click as active context silently turns broad follow-up
  // requests (for example, "FEMA declarations from 2010 to present") into a
  // single-county query.
  const queryUsesSelectedPopup = /\b(this|that|these|those|here|there|nearby|around\s+here)\b/i.test(normalizedQuery);
  const sourceHistory = Array.isArray(ctx.modeHistories?.[modeOverride])
    ? ctx.modeHistories[modeOverride]
    : (modeOverride === ctx.mode ? ctx.history : []);
  const historyForPayload = Array.isArray(sourceHistory) ? [...sourceHistory] : [];
  const lastHistoryMessage = historyForPayload[historyForPayload.length - 1];
  if (
    normalizedQuery &&
    lastHistoryMessage?.role === 'user' &&
    String(lastHistoryMessage.content || '').trim() === normalizedQuery
  ) {
    historyForPayload.pop();
  }

  const activeOpsFeedIds = modeOverride === 'ops'
    ? getActiveOpsFeedIds()
    : [];
  const overlayAvailability = getOverlayAvailabilityForChat();
  const availableOpsFeedIds = modeOverride === 'ops'
    ? overlayAvailability.available
      .map((overlay) => String(overlay.feedId || '').trim())
      .filter((feedId, index, values) => feedId && values.indexOf(feedId) === index)
    : [];
  const inactiveOpsFeedIds = modeOverride === 'ops'
    ? overlayAvailability.inactive
      .map((overlay) => String(overlay.feedId || '').trim())
      .filter((feedId, index, values) => feedId && values.indexOf(feedId) === index)
    : [];

  return {
    query,
    catalog_surface: ctx.getEffectiveCatalogSurface(),
    viewport: {
      center: { lat: view.center.lat, lng: view.center.lng },
      zoom: view.zoom,
      bounds: view.bounds,
      adminLevel: view.adminLevel
    },
    chatHistory: historyForPayload.slice(-CONFIG.chatHistorySendLimit),
    sessionId: ctx.getSessionIdForMode(modeOverride),
    resolved_location: resolvedLocation,
    previous_disambiguation_options: ctx.lastDisambiguationOptions || [],
    activeOverlays: getActiveOverlays(),
    overlayAvailability,
    cacheStats: getCacheStats(),
    timeState: getTimeState(),
    savedOrderNames: SavedOrders.getNames(),
    loadedData: getLoadedDataList(),
    selectedAddress: ctx.addressContext,
    selectedPopup: queryUsesSelectedPopup ? (MapAdapter.getSelectedPopupContext() || null) : null,
    tutorialMode: { enabled: TutorialMode.enabled },
    ...(modeOverride === 'ops'
      ? {
          watch_id: ctx.opsWatchId || ctx.getSessionIdForMode('ops'),
          watch_context: {
            label: 'Ops watch',
            ...(activeOpsFeedIds.length ? { sources: activeOpsFeedIds } : {}),
            ...(availableOpsFeedIds.length ? { available_sources: availableOpsFeedIds } : {}),
            ...(inactiveOpsFeedIds.length ? { inactive_sources: inactiveOpsFeedIds } : {})
          }
        }
      : {}),
    ...extraOptions
  };
}
