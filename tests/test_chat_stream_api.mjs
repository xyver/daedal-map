import assert from 'node:assert/strict';
import test from 'node:test';

globalThis.window = { addEventListener() {}, location: { search: '', hostname: 'localhost' } };
globalThis.document = { readyState: 'loading', addEventListener() {} };
const { sendStreamingRequest } = await import('../static/modules/chat/api.js');
window.MessagePack = (await import('../static/vendor/msgpack/msgpack.min.js')).default;

function responseFor(events) {
  const frames = events.map((event) => {
    const payload = window.MessagePack.encode(event);
    const frame = new Uint8Array(payload.length + 4);
    new DataView(frame.buffer).setUint32(0, payload.length);
    frame.set(payload, 4);
    return frame;
  });
  const stream = new ReadableStream({
    start(controller) {
      for (const frame of frames) controller.enqueue(frame);
      controller.close();
    }
  });
  return { ok: true, status: 200, headers: new Headers({ 'content-type': 'application/msgpack' }), body: stream };
}

test('chat stream returns the complete result after progress', async () => {
  const originalFetch = globalThis.fetch;
  const stages = [];
  globalThis.fetch = async () => responseFor([
    { stage: 'analyzing', message: 'Checking available map data...' },
    { stage: 'complete', result: { type: 'chat', message: 'Africa sources' } }
  ]);
  try {
    const result = await sendStreamingRequest({ query: 'Africa' }, (stage) => stages.push(stage));
    assert.deepEqual(stages, ['analyzing']);
    assert.equal(result.message, 'Africa sources');
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('chat stream reports the last stage when it closes without a result', async () => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => responseFor([
    { stage: 'starting', message: 'Starting chat request...' },
    { stage: 'analyzing', message: 'Checking available map data...', extra: { trace_id: 'chat-test-1' } }
  ]);
  try {
    await assert.rejects(
      sendStreamingRequest({ query: 'Africa' }),
      (error) => error.code === 'CHAT_STREAM_INCOMPLETE'
        && error.lastStage === 'analyzing'
        && error.eventCount === 2
        && error.status === 200
        && error.traceId === 'chat-test-1'
    );
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('chat stream distinguishes an empty response from a failed later stage', async () => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => responseFor([]);
  try {
    await assert.rejects(
      sendStreamingRequest({ query: 'Africa' }),
      (error) => error.code === 'CHAT_STREAM_INCOMPLETE'
        && error.lastStage === 'initial'
        && error.eventCount === 0
    );
  } finally {
    globalThis.fetch = originalFetch;
  }
});
