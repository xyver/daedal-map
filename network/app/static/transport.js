import './msgpack.min.js';

/* Internal MessagePack transport for Network's standalone pages. */
export const NetworkTransport = {
  encode(payload) { return MessagePack.encode(payload); },
  body(payload) {
    return { headers: { 'Content-Type': 'application/msgpack' }, body: this.encode(payload) };
  },
  async decode(response) {
    return MessagePack.decode(new Uint8Array(await response.arrayBuffer()));
  },
  async fetch(url, options = {}) {
    const response = await fetch(url, {
      ...options,
      headers: { Accept: 'application/msgpack', ...options.headers },
    });
    const payload = await this.decode(response);
    if (!response.ok) throw new Error(payload.detail || payload.message || response.statusText);
    return payload;
  },
};
