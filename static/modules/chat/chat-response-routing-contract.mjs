export function hasNonEmptyFeatures(response = null) {
  return Boolean(response?.geojson?.features?.length);
}

export function isEventPayload(response = null) {
  if (!hasNonEmptyFeatures(response)) {
    return false;
  }
  const dataType = String(response?.data_type || '').trim().toLowerCase();
  const responseType = String(response?.type || '').trim().toLowerCase();
  return dataType === 'events' || responseType === 'events' || Boolean(String(response?.event_type || '').trim());
}

export function routeMapPayloadContract(ctx, response, options = {}, deps = {}) {
  const App = deps.App || null;
  const renderUnifiedOverlayEventResult = deps.renderUnifiedOverlayEventResult || null;
  if (!response || !App) return false;

  const origin = options.origin || 'unknown';

  if (response.action === 'remove' && response.data_type) {
    App.displayMapPayload?.(response, {
      origin,
      order: options.order,
      restoringViewState: options.restoringViewState,
      skipAdminLevelFilter: options.skipAdminLevelFilter,
      skipOrderModeLevelHold: options.skipOrderModeLevelHold,
      preserveExistingRuntimeLayers: options.preserveExistingRuntimeLayers,
      suppressAutoRasterPanel: options.suppressAutoRasterPanel
    });
    return true;
  }

  if (isEventPayload(response)) {
    if (typeof renderUnifiedOverlayEventResult === 'function') {
      return Boolean(renderUnifiedOverlayEventResult(response, options.order || null));
    }
    return false;
  }

  if (hasNonEmptyFeatures(response)) {
    App.displayMapPayload?.(response, {
      origin,
      order: options.order,
      restoringViewState: options.restoringViewState,
      skipAdminLevelFilter: options.skipAdminLevelFilter,
      skipOrderModeLevelHold: options.skipOrderModeLevelHold,
      preserveExistingRuntimeLayers: options.preserveExistingRuntimeLayers,
      suppressAutoRasterPanel: options.suppressAutoRasterPanel
    });
    return true;
  }

  return false;
}
