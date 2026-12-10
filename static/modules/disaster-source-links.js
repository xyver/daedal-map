const HAZEL = 'https://www.ngdc.noaa.gov/hazel/view/hazards';
const HAZEL_API = 'https://www.ngdc.noaa.gov/hazel/hazard-service/api/v1';
const HAZEL_HOSTS = ['www.ngdc.noaa.gov', 'www.ncei.noaa.gov'];
const HAZEL_RECORD_PATH = /^\/hazel\/view\/hazards\/(earthquake|tsunami|volcano)\/event-more-info\/(\d+)$/;
const HAZEL_COLLECTIONS = { earthquake: 'earthquakes', tsunami: 'tsunamis/events', volcano: 'volcanoes' };
const STORM_EVENTS = 'https://www.ncei.noaa.gov/access/storm-events-database';
const IBTRACS = 'https://www.ncei.noaa.gov/products/international-best-track-archive';

const CATALOGS = {
  earthquake: ['USGS Earthquake Catalog', 'https://earthquake.usgs.gov/earthquakes/search/'],
  tsunami: ['NOAA NCEI Tsunami Database', `${HAZEL}/tsunami/search`],
  volcano: ['Smithsonian Global Volcanism Program', 'https://volcano.si.edu/'],
  hurricane: ['IBTrACS', IBTRACS],
  tropical_storm: ['IBTrACS', IBTRACS],
  tornado: ['NOAA Storm Events Database', STORM_EVENTS],
  wildfire: ['Wildfire source', 'https://firms.modaps.eosdis.nasa.gov/map/'],
  flood: ['Dartmouth Flood Observatory', 'https://zenodo.org/records/19288171'],
  drought: ['US Drought Monitor', 'https://droughtmonitor.unl.edu/'],
  landslide: ['NASA Global Landslide Catalog', 'https://gpm.nasa.gov/landslides/'],
};

function secureUrl(value) {
  if (typeof value !== 'string' || !value.trim()) return null;
  try {
    const url = new URL(value);
    return url.protocol === 'https:' && !url.username && !url.password ? url : null;
  } catch {
    return null;
  }
}

function isDirectPage(url) {
  const { hostname, pathname, searchParams, hash } = url;
  return (
    (hostname === 'earthquake.usgs.gov' && /^\/earthquakes\/eventpage\/[\w-]+/.test(pathname))
    || (HAZEL_HOSTS.includes(hostname) && HAZEL_RECORD_PATH.test(pathname))
    || (['www.ncei.noaa.gov', 'www.ncdc.noaa.gov'].includes(hostname)
      && (/^\/access\/storm-events-database\/event-details\/\d+$/.test(pathname)
        || (pathname === '/stormevents/eventdetails.jsp' && /^\d+$/.test(searchParams.get('id') || ''))))
    || (hostname === 'www.nhc.noaa.gov' && (/^\/data\/tcr\/[^/]+\.pdf$/i.test(pathname)
      || /^\/archive\/\d{4}\/[A-Z0-9-]+\.shtml$/i.test(pathname)))
    || (hostname === 'volcano.si.edu' && pathname === '/volcano.cfm' && /^#erupt_\d+$/.test(hash))
  );
}

function hazelJsonLink(browserUrl, expectedType) {
  const url = secureUrl(browserUrl);
  if (!url || !HAZEL_HOSTS.includes(url.hostname)) return null;
  const match = url.pathname.match(HAZEL_RECORD_PATH);
  return match && match[1] === expectedType ? `${HAZEL_API}/${HAZEL_COLLECTIONS[match[1]]}/${match[2]}` : null;
}

function eventLink(eventType, data) {
  const source = String(data.source_id || '').toLowerCase();
  const eventId = String(data.event_id || data.storm_id || '').trim();
  const nativeId = String(data.source_event_id || '').trim();
  const numericId = /^\d+$/;

  if (eventType === 'earthquake') {
    const comcat = eventId.match(/^usgs_comcat:([a-z][\w-]*)$/i)?.[1]
      || (source === 'usgs_comcat' && /^[a-z][\w-]*$/i.test(nativeId) ? nativeId : null)
      || (!source && /^[a-z]{1,4}\d[\w-]*$/i.test(eventId) ? eventId : null);
    if (comcat) return `https://earthquake.usgs.gov/earthquakes/eventpage/${comcat}`;
    const noaaId = eventId.match(/^noaa_significant:(\d+)$/)?.[1]
      || (source === 'noaa_significant' && numericId.test(nativeId) ? nativeId : null)
      || String(data.noaa_significant_match_id || '');
    if (numericId.test(noaaId)) return `${HAZEL}/earthquake/event-more-info/${noaaId}`;
  }

  if (eventType === 'tsunami') {
    const id = (nativeId || eventId).match(/^(?:TS0*|noaa_ncei_hazel:)?(\d+)$/i)?.[1];
    if (id) return `${HAZEL}/tsunami/event-more-info/${Number(id)}`;
  }

  if (eventType === 'volcano') {
    const noaaId = eventId.match(/^noaa_volcanic_impact_episodes:(\d+)$/)?.[1]
      || (source === 'noaa_volcanic_impact_episodes' ? String(data.noaa_report_id || nativeId) : '');
    if (numericId.test(noaaId)) return `${HAZEL}/volcano/event-more-info/${noaaId}`;
    const volcano = String(data.volcano_number || data.vnum || '');
    const eruption = String(data.eruption_id || nativeId || eventId.match(/-VOLC-(\d+)$/i)?.[1] || '');
    if (numericId.test(volcano) && numericId.test(eruption)) {
      return `https://volcano.si.edu/volcano.cfm?vn=${volcano}&vtab=Eruptions#erupt_${eruption}`;
    }
  }

  if (eventType === 'hurricane' || eventType === 'tropical_storm') {
    const stormId = [data.ibtracs_event_id, data.storm_id, data.parent_event_id, nativeId, eventId]
      .map(value => String(value || '').trim()).find(value => /^\d{7}[NS]\d{5}$/i.test(value));
    if (stormId) return `https://ncics.org/ibtracs/index.php?name=v04r01-${stormId.toUpperCase()}`;
  }

  if (eventType === 'tornado' || eventType === 'flood') {
    const id = eventId.match(/^noaa_storm_events(?:_[a-z]+)?:(\d+)$/)?.[1]
      || (/^noaa_storm_events(?:_[a-z]+)?$/.test(source) && numericId.test(nativeId) ? nativeId : null);
    if (id) return `${STORM_EVENTS}/event-details/${id}`;
  }
  return null;
}

export function disasterSourceLinks(eventType, data) {
  let [defaultName, catalogUrl] = CATALOGS[eventType] || ['Unknown', null];
  const source = String(data.source_id || data.source || '').toLowerCase();
  if (eventType === 'earthquake' && source === 'noaa_significant') {
    defaultName = 'NOAA NCEI Significant Earthquake Database';
    catalogUrl = `${HAZEL}/earthquake/search`;
  }
  if (eventType === 'volcano' && /^\d+$/.test(String(data.volcano_number || data.vnum || ''))) {
    catalogUrl = `https://volcano.si.edu/volcano.cfm?vn=${data.volcano_number || data.vnum}`;
  }
  if (eventType === 'wildfire' && source.includes('mtbs')) {
    defaultName = 'Monitoring Trends in Burn Severity';
    catalogUrl = 'https://www.mtbs.gov/etd/advancedSearch';
  }
  if (eventType === 'drought' && !['USA', 'US'].includes(data.country || data.iso3)) {
    defaultName = 'Global Drought Monitor';
    catalogUrl = 'https://spei.csic.es/map/maps.html';
  }
  if (eventType === 'landslide' && source === 'desinventar') {
    defaultName = 'DesInventar';
    const country = String(data.country || data.iso3 || '');
    catalogUrl = /^[a-z]{2,3}$/i.test(country)
      ? `https://www.desinventar.net/DesInventar/profiletab.jsp?countrycode=${country.toLowerCase()}`
      : 'https://www.desinventar.net/';
  }
  const supplied = [data.source_page_url, data.source_url].map(secureUrl).filter(Boolean);
  const direct = supplied.find(isDirectPage);
  const eventUrl = secureUrl(data.source_event_url)?.href ?? direct?.href ?? eventLink(eventType, data);
  const productUrl = secureUrl(data.source_product_url)?.href;
  const earthquakeGenerator = eventType === 'tsunami' ? secureUrl(data.generator_earthquake_source_url) : null;
  const earthquakeGeneratorJsonUrl = hazelJsonLink(earthquakeGenerator?.href, 'earthquake');
  const noaaMatchId = String(data.noaa_significant_match_id || '').trim();
  const eventJsonUrl = hazelJsonLink(eventUrl, eventType)
    || (eventType === 'earthquake' && /^\d+$/.test(noaaMatchId) ? `${HAZEL_API}/earthquakes/${noaaMatchId}` : null);
  return {
    eventUrl,
    eventJsonUrl,
    catalogUrl: supplied[0]?.href ?? catalogUrl,
    productUrl: productUrl && productUrl !== eventUrl ? productUrl : null,
    earthquakeGeneratorUrl: earthquakeGeneratorJsonUrl ? earthquakeGenerator.href : null,
    earthquakeGeneratorJsonUrl,
    sourceName: data.source_name || data.source || data.data_source || defaultName,
  };
}
