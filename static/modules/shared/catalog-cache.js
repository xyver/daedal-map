import { fetchMsgpack } from '../utils/fetch.js';
import { readSharedCache, writeSharedCache } from './shared-cache.js';

export const PUBLIC_PACK_CATALOG_CACHE_KEY = 'daedalmap-public-pack-catalog-v1';
export const PUBLIC_PACK_CATALOG_TTL_MS = 15 * 60 * 1000;
const PUBLIC_PACK_CATALOG_STALE_TTL_MS = 24 * 60 * 60 * 1000;
export const PUBLIC_PACK_CATALOG_API = '/api/catalog/packs';
let catalogRequestPromise = null;

function hasUsablePackArray(value) {
  return Array.isArray(value?.packs);
}

export async function readPublicPackCatalogCache() {
  const entry = await readSharedCache(PUBLIC_PACK_CATALOG_CACHE_KEY);
  const value = entry?.value ?? entry;
  if (!hasUsablePackArray(value)) return null;
  return value;
}

export async function writePublicPackCatalogCache(packs, etag = '') {
  const value = {
    savedAt: Date.now(),
    etag: String(etag || ''),
    packs: Array.isArray(packs) ? packs : []
  };
  await writeSharedCache(PUBLIC_PACK_CATALOG_CACHE_KEY, value, PUBLIC_PACK_CATALOG_STALE_TTL_MS);
  return value;
}

export async function loadPublicPackCatalog({
  forceRefresh = false,
  endpoint = PUBLIC_PACK_CATALOG_API
} = {}) {
  let cached = null;
  if (!forceRefresh) {
    cached = await readPublicPackCatalogCache();
    if (cached?.packs?.length && (Date.now() - Number(cached.savedAt || 0)) < PUBLIC_PACK_CATALOG_TTL_MS) {
      return {
        packs: cached.packs,
        cached: true,
        source: 'shared-cache'
      };
    }
  }

  if (catalogRequestPromise) return catalogRequestPromise;
  catalogRequestPromise = (async () => {
  const headers = {};
  if (cached?.etag) headers['If-None-Match'] = cached.etag;
  let etag = '';
  let payload;
  try {
    payload = await fetchMsgpack(endpoint, {
      headers,
      silent: true,
      onResponse: (response) => { etag = response.headers.get('etag') || ''; }
    });
  } catch (error) {
    if (error.status === 304 && cached?.packs?.length) {
      await writePublicPackCatalogCache(cached.packs, cached.etag);
      return { packs: cached.packs, cached: true, source: 'revalidated-cache' };
    }
    throw new Error(`Public pack catalog request failed: HTTP ${error.status || 'network'}`);
  }
  const packs = Array.isArray(payload?.packs) ? payload.packs : [];
  await writePublicPackCatalogCache(packs, etag);
  return {
    packs,
    cached: false,
    source: 'network'
  };
  })();
  try {
    return await catalogRequestPromise;
  } finally {
    catalogRequestPromise = null;
  }
}

