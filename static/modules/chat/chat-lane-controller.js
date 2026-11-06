/**
 * Lane switching and chat-mode UI helpers.
 *
 * ``deps`` carries the map-side singletons the chat panel receives through
 * setDependencies (App, OverlaySelector, OverlayController); app.js sets them
 * before ChatManager.init(), so every call here has them.
 */

import { writeLane, setLaneTitle } from '../routing/app-route-state.js';
import { buildExploreWelcomeMessage, buildExploreWelcomeStatusMessage } from '../explore/welcome.js';
import { buildOpsFriendlyWelcomeMessage, buildOpsWelcomeMessage } from '../ops/welcome.js';
import { TickerController } from '../ticker-controller.js';
import { App } from '../app.js';
import { OverlayController } from '../overlay-controller.js';
import { OverlaySelector } from '../overlay-selector.js';

const CHAT_MODES = ['explore', 'ops'];

function paneHasMessages(pane) {
  if (!pane) return false;
  if (pane.querySelector('.chat-message')) return true;
  return String(pane.textContent || '').trim().length > 0;
}

function paneHasWelcomeMessage(pane) {
  if (!pane) return false;
  return Boolean(
    pane.querySelector('[data-welcome-kind="intro"]')
    || pane.querySelector('[data-welcome-message="true"]')
  );
}

function paneHasWelcomeStatus(pane) {
  if (!pane) return false;
  return Boolean(pane.querySelector('[data-welcome-kind="status"], [data-welcome-status="true"]'));
}

function clearWelcomeMessages(pane) {
  if (!pane) return;
  pane.querySelectorAll('[data-welcome-message="true"], [data-welcome-status="true"], [data-welcome-kind]').forEach((node) => {
    node.remove();
  });
}

function addAssistantMessageIfPresent(ctx, text, options = {}) {
  const content = String(text || '').trim();
  if (!content) return;
  ctx.addMessage(content, 'assistant', {
    ...options,
    skipAssistantDedup: true
  });
}

export async function switchChatMode(ctx, mode, deps) {
  mode = CHAT_MODES.includes(mode) ? mode : 'explore';
  if (mode === ctx.mode) return;

  ctx.syncModeMessagesHtml(ctx.mode);
  ctx.modeHistories[ctx.mode] = ctx.history;

  ctx.mode = mode;
  writeLane(mode);
  setLaneTitle(mode);
  ctx.history = ctx.modeHistories[mode] || [];
  applyModeUiState(ctx, deps);
  App.activateLaneMapView(mode);

  if (mode === 'ops') {
    try {
      await ctx.refreshOpsReport({ loadWatch: true });
      OverlaySelector.refreshVisibility();
    } catch (error) {
      console.warn('Ops report refresh failed:', error);
    }
  }

  const pane = ctx.messagePanes[mode];
  if (!paneHasWelcomeMessage(pane) || !paneHasWelcomeStatus(pane)) {
    await seedEmptyConversation(ctx, mode);
  }

  applyModeUiState(ctx, deps);
  ctx.saveState();
}

export async function seedEmptyConversation(ctx, mode = ctx.mode) {
  const pane = ctx.messagePanes[mode];
  const hasIntro = paneHasWelcomeMessage(pane);
  const hasStatus = paneHasWelcomeStatus(pane);
  if (hasIntro && hasStatus) return;
  if (hasIntro || hasStatus) {
    clearWelcomeMessages(pane);
  }
  const welcomeOptions = {
    mode,
    prepend: paneHasMessages(pane),
    className: 'chat-message--welcome',
    dataset: { welcomeMessage: 'true', welcomeKind: 'intro', lane: mode }
  };
  const statusOptions = {
    mode,
    className: 'chat-message--welcome',
    dataset: { welcomeStatus: 'true', welcomeKind: 'status', lane: mode }
  };

  if (mode === 'ops') {
    try {
      const payload = ctx.latestOpsPayload || await ctx.refreshOpsReport({ loadWatch: true });
      addAssistantMessageIfPresent(ctx, buildOpsFriendlyWelcomeMessage(), { ...welcomeOptions, html: true });
      addAssistantMessageIfPresent(
        ctx,
        buildOpsWelcomeMessage(payload, ctx.getOpsEmptyStateMessage()),
        { ...statusOptions, html: true }
      );
    } catch (error) {
      console.warn('Ops report check failed:', error);
      ctx.addMessage('Ops mode is available, but I could not read the active watch yet.', 'assistant', welcomeOptions);
    }
    return;
  }

  addAssistantMessageIfPresent(ctx, buildExploreWelcomeMessage(), { ...welcomeOptions, html: true });
  addAssistantMessageIfPresent(ctx, buildExploreWelcomeStatusMessage(), statusOptions);
}

export function applyModeUiState(ctx, deps) {
  const inOps = ctx.mode === 'ops';
  enforceLaneUiBoundaries(ctx);
  const modeTitle = document.getElementById('sidebarModeTitle');
  if (modeTitle) {
    modeTitle.textContent = inOps ? 'Ops Mode' : 'Explore Mode';
  }
  ctx.setActiveMessagePane(ctx.mode);
  OverlaySelector.syncToCurrentMode();
  if (inOps) {
    OverlaySelector.expand();
  }
  // Ops mode is "what's happening now" - there is no historical time window, so
  // enabling an overlay should not pop the time slider / animation bar. Suppress
  // (and hide) it in Ops; allow it again in Explore.
  OverlayController.setTimelineAutoShowSuppressed(inOps, { hide: inOps });
  TickerController.setEnabled(inOps);
  updateComposerState(ctx);
}

export function updateComposerState(ctx) {
  const { input, sendBtn } = ctx.elements;
  const disabled = !!ctx.modeRequestInFlight[ctx.mode];
  if (sendBtn) sendBtn.disabled = disabled;
  if (input) input.disabled = disabled;
}

export function syncSidebarToggleVisibility(ctx) {
  const { sidebar, toggle } = ctx.elements;
  if (!sidebar || !toggle) return;
  toggle.style.display = sidebar.classList.contains('collapsed') ? 'flex' : 'none';
}

export function enforceLaneUiBoundaries(ctx) {
  const inOps = ctx.mode === 'ops';
  const hideOrderTaker = inOps || (ctx.mode === 'explore' && !ctx.isExploreOrderTakerEnabled());
  const { orderPanel, resizeOrder, form } = ctx.elements;
  const container = document.getElementById('chatContainer');
  document.body.classList.toggle('chat-mode-ops', inOps);
  document.body.classList.toggle('chat-mode-explore', ctx.mode === 'explore');
  if (container) {
    container.classList.toggle('chat-container--ops', inOps);
    container.classList.toggle('chat-container--explore', ctx.mode === 'explore');
  }
  for (const element of [orderPanel, resizeOrder]) {
    if (!element) continue;
    element.hidden = hideOrderTaker;
    element.setAttribute('aria-hidden', hideOrderTaker ? 'true' : 'false');
    element.style.display = hideOrderTaker ? 'none' : '';
    element.style.visibility = hideOrderTaker ? 'hidden' : '';
    element.style.pointerEvents = hideOrderTaker ? 'none' : '';
  }
  if (form) {
    form.setAttribute('data-chat-mode', ctx.mode);
  }
}
