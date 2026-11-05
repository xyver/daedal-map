/**
 * Warning confirmation and resend helpers for chat flows.
 */

export async function resendWithForce(ctx, deps = {}) {
  const sendStreamingRequest = deps.sendStreamingRequest;
  if (typeof sendStreamingRequest !== 'function') {
    throw new Error('sendStreamingRequest dependency is required');
  }
  if (!ctx.lastQuery) return;

  const requestMode = ctx.mode;
  if (ctx.modeRequestInFlight[requestMode]) return;
  ctx.modeRequestInFlight[requestMode] = true;
  ctx.updateComposerState();

  const indicator = ctx.showTypingIndicator(true);

  try {
    const payload = ctx.buildPayload(ctx.lastQuery, null, { force_metrics: true });
    const response = await sendStreamingRequest(payload, (stage, message) => {
      indicator.updateStage(stage, message);
    });

    if (response) {
      ctx.history.push({ role: 'assistant', content: response.message || response.summary });
      ctx.handleResponse(response);
    }
  } catch (error) {
    console.error('Force metrics re-send error:', error);
    ctx.addMessage('Sorry, something went wrong. Please try again.', 'assistant');
  } finally {
    indicator.remove();
    ctx.modeRequestInFlight[requestMode] = false;
    ctx.updateComposerState();
    ctx.elements.input?.focus();
  }
}

export async function resendWithDisplayForce(ctx, deps = {}) {
  const sendStreamingRequest = deps.sendStreamingRequest;
  if (typeof sendStreamingRequest !== 'function') {
    throw new Error('sendStreamingRequest dependency is required');
  }
  if (!ctx.pendingDisplayWarning?.overrideAllowed) return;

  const requestMode = ctx.mode;
  if (ctx.modeRequestInFlight[requestMode]) return;
  ctx.modeRequestInFlight[requestMode] = true;
  ctx.updateComposerState();

  const indicator = ctx.showTypingIndicator(true, requestMode);

  try {
    if (ctx.pendingDisplayOrder) {
      await ctx.executeOrder(ctx.pendingDisplayOrder, { forceLargeDisplay: true });
      ctx.pendingDisplayOrder = null;
      ctx.pendingDisplayWarning = null;
      return;
    }
    if (!ctx.lastQuery) return;
    const payload = ctx.buildPayload(
      ctx.lastQuery,
      null,
      { force_large_display: true },
      requestMode
    );
    const endpoint = requestMode === 'ops'
      ? '/chat/ops/stream'
      : '/chat/stream';
    const response = await sendStreamingRequest(payload, (stage, message, deltaText, rawEvent) => {
      if (stage === 'display' && rawEvent?.map_payload) {
        ctx.applySupplementalChatActions(rawEvent.map_payload);
        return;
      }
      indicator.updateStage(stage, message);
    }, endpoint);

    if (response) {
      ctx.pendingDisplayWarning = null;
      ctx.history.push({ role: 'assistant', content: response.message || response.summary });
      ctx.handleResponse({ ...response, _requestMode: requestMode });
    }
  } catch (error) {
    console.error('Force display re-send error:', error);
    ctx.addMessage('Sorry, something went wrong. Please try again.', 'assistant', { mode: requestMode });
  } finally {
    indicator.remove();
    ctx.modeRequestInFlight[requestMode] = false;
    ctx.updateComposerState();
    ctx.elements.input?.focus();
  }
}
