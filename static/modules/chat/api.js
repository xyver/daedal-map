/**
 * Chat API Communication
 * Handles all HTTP communication with the chat backend.
 * Uses MessagePack for requests, responses, and stream frames.
 * Reusable across map app and admin dashboard.
 */

import { postMsgpack, postMsgpackStream } from '../utils/fetch.js';

/**
 * Send a chat request via msgpack.
 * @param {Object} payload - Full request payload (query, viewport, history, etc.)
 * @returns {Promise<Object>} Parsed response
 */
export async function sendChatRequest(payload, path = '/chat') {
  const url = path;
  return await postMsgpack(url, payload);
}

/** Send a chat request and report each MessagePack stream stage. */
export async function sendStreamingRequest(payload, onProgress, path = '/chat/stream') {
  let result = null;
  let deltaText = '';
  let lastStage = 'initial';
  let eventCount = 0;
  let traceId = null;
  await postMsgpackStream(path, payload, (data) => {
    eventCount += 1;
    lastStage = data.stage || lastStage;
    traceId = data.extra?.trace_id || traceId;
    if (data.stage === 'complete') {
      result = data.result;
      if (deltaText && result && result.type === 'chat') {
        result.message = deltaText;
        result._streamed = true;
      }
    } else if (data.stage === 'delta') {
      const text = data.text || data.message || '';
      deltaText += text;
      onProgress?.(data.stage, text, deltaText, data);
    } else if (data.stage === 'answer_start') {
      onProgress?.(data.stage, data.message || '', deltaText, data);
    } else {
      onProgress?.(data.stage, data.message, deltaText, data);
    }
  });
  if (result == null) {
    const error = new Error(`Chat stream ended before a result (last stage: ${lastStage}).`);
    error.code = 'CHAT_STREAM_INCOMPLETE';
    error.lastStage = lastStage;
    error.eventCount = eventCount;
    error.status = 200;
    error.traceId = traceId;
    throw error;
  }
  return result;
}

/**
 * Queue an order for background processing.
 * @param {Array} items - Order items
 * @param {Object} hints - Order hints (summary, etc.)
 * @param {string} sessionId - Current session ID
 * @returns {Promise<Object>} { queue_id, position }
 */
export async function queueOrder(items, hints, sessionId) {
  const url = '/api/orders/queue';
  return await postMsgpack(url, {
    items,
    hints,
    session_id: sessionId
  });
}

/**
 * Check status of queued orders.
 * @param {Array<string>} queueIds - Queue IDs to check
 * @returns {Promise<Object>} Map of queue_id -> status
 */
export async function checkOrderStatus(queueIds, sessionId) {
  const url = '/api/orders/status';
  return await postMsgpack(url, {
    queue_ids: queueIds,
    session_id: sessionId
  });
}

/**
 * Cancel a queued order.
 * @param {string} queueId - Queue ID to cancel
 * @returns {Promise<Object>} Response
 */
export async function cancelOrder(queueId, sessionId) {
  const url = '/api/orders/cancel';
  return await postMsgpack(url, {
    queue_id: queueId,
    session_id: sessionId
  });
}

