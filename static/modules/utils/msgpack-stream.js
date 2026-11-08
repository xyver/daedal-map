/** Read uint32-length-prefixed MessagePack frames from an HTTP body. */
export async function readMsgpackFrames(stream, decode, onFrame) {
  const reader = stream.getReader();
  let pending = new Uint8Array(0);
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      const next = new Uint8Array(pending.length + value.length);
      next.set(pending);
      next.set(value, pending.length);
      pending = next;
      while (pending.length >= 4) {
        const size = new DataView(pending.buffer, pending.byteOffset, 4).getUint32(0);
        if (size > 64 * 1024 * 1024) throw new Error('MessagePack stream frame is too large');
        if (pending.length < size + 4) break;
        onFrame(decode(pending.subarray(4, size + 4)));
        pending = pending.slice(size + 4);
      }
    }
    if (pending.length) throw new Error('Incomplete MessagePack stream frame');
  } finally {
    reader.releaseLock();
  }
}
