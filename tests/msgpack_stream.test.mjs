import test from 'node:test';
import assert from 'node:assert/strict';
import { readMsgpackFrames } from '../static/modules/utils/msgpack-stream.js';

const encode = text => {
  const payload = new TextEncoder().encode(text);
  const frame = new Uint8Array(payload.length + 4);
  new DataView(frame.buffer).setUint32(0, payload.length);
  frame.set(payload, 4);
  return frame;
};
const stream = chunks => new ReadableStream({
  start(controller) { for (const chunk of chunks) controller.enqueue(chunk); controller.close(); },
});

test('stream frames survive arbitrary HTTP chunk boundaries', async () => {
  const bytes = new Uint8Array([...encode('analyzing'), ...encode('complete')]);
  const stages = [];
  await readMsgpackFrames(stream([...bytes].map(byte => Uint8Array.of(byte))),
    bytes => new TextDecoder().decode(bytes), stage => stages.push(stage));
  assert.deepEqual(stages, ['analyzing', 'complete']);
});

test('truncated stream frame fails instead of silently losing completion', async () => {
  const bytes = encode('complete');
  await assert.rejects(() => readMsgpackFrames(stream([bytes.slice(0, -1)]),
    bytes => new TextDecoder().decode(bytes), () => {}), /Incomplete MessagePack/);
});
