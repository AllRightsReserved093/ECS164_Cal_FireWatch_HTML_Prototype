const http = require('http');
const path = require('path');
const fs = require('fs/promises');
const { URL } = require('url');

const HOST = '127.0.0.1';
const PORT = Number(process.env.PORT || 8787);
const ROOT = process.cwd();

const MAX_CACHE_ENTRIES = 120;
const PROVIDER_COOLDOWN_MS = {
  openMeteo: 65 * 60 * 1000,
  metNo: 20 * 60 * 1000
};
const OPEN_METEO_TZ = 'America/Los_Angeles';
// Los Angeles major fire outbreak-day sync time (local PT)
const LA_FIRE_SYNC_LOCAL_HOUR = '2025-01-07T15:00';
const AQI_CACHE_TTL_MS = 4 * 60 * 1000;
const FIRE_CACHE_TTL_MS = 90 * 1000;
const FIRE_CACHE_STALE_MS = 8 * 60 * 1000;
const AIRNOW_CONTOUR_QUERY_URL = 'https://services.arcgis.com/cJ9YHowT8TU7DUyn/arcgis/rest/services/AirNowLatestContoursCombined/FeatureServer/0/query';
const CA_PERIMETER_QUERY_URL = 'https://services1.arcgis.com/jUJYIo9tSA7EHvfZ/arcgis/rest/services/CA_Perimeters_NIFC_FIRIS_public_view/FeatureServer/0/query';
const CA_INCIDENT_QUERY_URL = 'https://services3.arcgis.com/T4QMspbfLg3qTGWY/arcgis/rest/services/WFIGS_Incident_Locations_Current/FeatureServer/0/query';
const CA_HISTORICAL_PERIMETER_QUERY_URL = 'https://services1.arcgis.com/jUJYIo9tSA7EHvfZ/arcgis/rest/services/California_Fire_Perimeters_Time_Enabled_View/FeatureServer/0/query';
const EMPTY_FC = Object.freeze({ type: 'FeatureCollection', features: [] });

const providerState = {
  openMeteo: { blockedUntil: 0 },
  metNo: { blockedUntil: 0 }
};

const windCache = new Map();
const aqiCache = new Map();
const fireCache = new Map();

function contentTypeFor(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  if (ext === '.html') return 'text/html; charset=utf-8';
  if (ext === '.js') return 'application/javascript; charset=utf-8';
  if (ext === '.css') return 'text/css; charset=utf-8';
  if (ext === '.json') return 'application/json; charset=utf-8';
  if (ext === '.svg') return 'image/svg+xml';
  if (ext === '.png') return 'image/png';
  if (ext === '.jpg' || ext === '.jpeg') return 'image/jpeg';
  return 'application/octet-stream';
}

function writeJson(res, statusCode, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store'
  });
  res.end(body);
}

function rateLimitError(message) {
  const err = new Error(message);
  err.code = 'RATE_LIMIT';
  return err;
}

function quantize(v, digits = 2) {
  return Number(v).toFixed(digits);
}

function makeCacheKey({ north, south, west, east, rows, cols }) {
  return [
    quantize(north), quantize(south), quantize(west), quantize(east), rows, cols
  ].join('|');
}

function makeWindCacheKey(query) {
  return `${query.mode}|${query.at}|${makeCacheKey(query)}`;
}

function makeAqiCacheKey(query) {
  const step = fireBucketStepForZoom(query.zoom);
  return [
    'airnow',
    bucketize(query.north, step),
    bucketize(query.south, step),
    bucketize(query.west, step),
    bucketize(query.east, step),
    Math.floor(query.zoom)
  ].join('|');
}

function setCache(key, value) {
  if (windCache.has(key)) windCache.delete(key);
  windCache.set(key, value);
  if (windCache.size > MAX_CACHE_ENTRIES) {
    const oldest = windCache.keys().next().value;
    windCache.delete(oldest);
  }
}

function setFireCache(key, value) {
  if (fireCache.has(key)) fireCache.delete(key);
  fireCache.set(key, value);
  if (fireCache.size > MAX_CACHE_ENTRIES) {
    const oldest = fireCache.keys().next().value;
    fireCache.delete(oldest);
  }
}

function setAqiCache(key, value) {
  if (aqiCache.has(key)) aqiCache.delete(key);
  aqiCache.set(key, value);
  if (aqiCache.size > MAX_CACHE_ENTRIES) {
    const oldest = aqiCache.keys().next().value;
    aqiCache.delete(oldest);
  }
}

function buildGrid({ north, south, west, east, rows, cols }) {
  const latitudes = [];
  const longitudes = [];
  for (let r = 0; r < rows; r += 1) {
    const y = rows === 1 ? 0 : (r / (rows - 1));
    const lat = north - y * (north - south);
    for (let c = 0; c < cols; c += 1) {
      const x = cols === 1 ? 0 : (c / (cols - 1));
      const lng = west + x * (east - west);
      latitudes.push(lat.toFixed(4));
      longitudes.push(lng.toFixed(4));
    }
  }
  return { north, south, west, east, rows, cols, latitudes, longitudes };
}

async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 9000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, { ...options, signal: controller.signal });
    const text = await response.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch (_) {
      data = null;
    }
    return { response, data, text };
  } finally {
    clearTimeout(timer);
  }
}

async function mapWithConcurrency(items, limit, worker) {
  const results = new Array(items.length);
  let cursor = 0;
  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (true) {
      const idx = cursor;
      cursor += 1;
      if (idx >= items.length) break;
      results[idx] = await worker(items[idx], idx);
    }
  });
  await Promise.all(workers);
  return results;
}

async function fetchFromOpenMeteo(grid) {
  const url = new URL('https://api.open-meteo.com/v1/forecast');
  url.searchParams.set('latitude', grid.latitudes.join(','));
  url.searchParams.set('longitude', grid.longitudes.join(','));
  url.searchParams.set('current', 'wind_speed_10m,wind_direction_10m');
  url.searchParams.set('wind_speed_unit', 'mph');
  url.searchParams.set('timezone', 'auto');

  const { response, data, text } = await fetchJsonWithTimeout(url.toString(), {}, 9000);
  if (response.status === 429) throw rateLimitError(`Open-Meteo 429: ${text || ''}`.trim());
  if (!response.ok) throw new Error(`Open-Meteo HTTP ${response.status}`);
  if (data?.error) {
    if (/limit exceeded/i.test(data.reason || '')) throw rateLimitError(`Open-Meteo limited: ${data.reason}`);
    throw new Error(`Open-Meteo error: ${data.reason || 'unknown'}`);
  }

  const rows = Array.isArray(data) ? data : [data];
  const expected = grid.rows * grid.cols;
  if (rows.length < expected) throw new Error(`Open-Meteo returned ${rows.length}/${expected} points`);
  return rows.slice(0, expected).map((r) => ({
    current: {
      time: r?.current?.time || new Date().toISOString(),
      wind_speed_10m: Number(r?.current?.wind_speed_10m) || 0,
      wind_direction_10m: Number(r?.current?.wind_direction_10m) || 0
    }
  }));
}

function parseLocalHourLike(v, fallback) {
  const raw = String(v || fallback || '').trim();
  const m = raw.match(/^(\d{4}-\d{2}-\d{2})[ T](\d{2})(?::(\d{2}))?/);
  if (!m) return fallback;
  return `${m[1]}T${m[2]}:${m[3] || '00'}`;
}

function getCurrentLaLocalHour() {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: OPEN_METEO_TZ,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    hourCycle: 'h23'
  }).formatToParts(new Date());

  const map = Object.fromEntries(parts.map((p) => [p.type, p.value]));
  return `${map.year}-${map.month}-${map.day}T${map.hour}:00`;
}

function resolveModeLocalHour(mode, requestedAt) {
  const fallback = mode === 'la2025' ? LA_FIRE_SYNC_LOCAL_HOUR : getCurrentLaLocalHour();
  return parseLocalHourLike(requestedAt, fallback);
}

function pickHourlyIndex(times, atLocalHour) {
  if (!Array.isArray(times) || !times.length) return -1;
  const exact = times.indexOf(atLocalHour);
  if (exact >= 0) return exact;
  const prefix = atLocalHour.slice(0, 13);
  const byHour = times.findIndex((t) => String(t).startsWith(prefix));
  if (byHour >= 0) return byHour;
  return Math.max(0, Math.min(times.length - 1, Math.floor(times.length / 2)));
}

async function fetchHistoricalWindRows(grid, atLocalHour) {
  const localDate = atLocalHour.slice(0, 10);
  const url = new URL('https://archive-api.open-meteo.com/v1/archive');
  url.searchParams.set('latitude', grid.latitudes.join(','));
  url.searchParams.set('longitude', grid.longitudes.join(','));
  url.searchParams.set('start_date', localDate);
  url.searchParams.set('end_date', localDate);
  url.searchParams.set('hourly', 'wind_speed_10m,wind_direction_10m');
  url.searchParams.set('wind_speed_unit', 'mph');
  url.searchParams.set('timezone', OPEN_METEO_TZ);

  const { response, data, text } = await fetchJsonWithTimeout(url.toString(), {}, 11000);
  if (response.status === 429) throw rateLimitError(`Open-Meteo archive 429: ${text || ''}`.trim());
  if (!response.ok) throw new Error(`Open-Meteo archive HTTP ${response.status}`);
  if (data?.error) throw new Error(`Open-Meteo archive error: ${data.reason || 'unknown'}`);

  const rows = Array.isArray(data) ? data : [data];
  const expected = grid.rows * grid.cols;
  if (rows.length < expected) throw new Error(`Open-Meteo archive returned ${rows.length}/${expected} points`);

  return rows.slice(0, expected).map((r) => {
    const times = r?.hourly?.time || [];
    const i = pickHourlyIndex(times, atLocalHour);
    const speed = Number(r?.hourly?.wind_speed_10m?.[i]);
    const direction = Number(r?.hourly?.wind_direction_10m?.[i]);
    return {
      current: {
        time: i >= 0 ? (times[i] || atLocalHour) : atLocalHour,
        wind_speed_10m: Number.isFinite(speed) ? speed : 0,
        wind_direction_10m: Number.isFinite(direction) ? direction : 0
      }
    };
  });
}

async function fetchFromMetNo(grid) {
  const points = [];
  for (let i = 0; i < grid.latitudes.length; i += 1) {
    points.push({ lat: grid.latitudes[i], lon: grid.longitudes[i] });
  }

  const ua = 'tempHTMLPrototype/1.0 (local-dev)';
  const rows = await mapWithConcurrency(points, 8, async (p) => {
    const url = `https://api.met.no/weatherapi/locationforecast/2.0/compact?lat=${p.lat}&lon=${p.lon}`;
    const { response, data, text } = await fetchJsonWithTimeout(url, {
      headers: {
        'User-Agent': ua,
        'Accept': 'application/json'
      }
    }, 9000);

    if (response.status === 429) throw rateLimitError(`MET Norway 429: ${text || ''}`.trim());
    if (!response.ok) throw new Error(`MET Norway HTTP ${response.status}`);

    const ts = data?.properties?.timeseries?.[0];
    const details = ts?.data?.instant?.details;
    const speedMs = Number(details?.wind_speed);
    const direction = Number(details?.wind_from_direction);
    if (!Number.isFinite(speedMs) || !Number.isFinite(direction)) {
      throw new Error('MET Norway missing wind fields');
    }

    return {
      current: {
        time: ts?.time || new Date().toISOString(),
        wind_speed_10m: speedMs * 2.23693629,
        wind_direction_10m: direction
      }
    };
  });

  return rows;
}

async function fetchWindRowsWithFallback(grid) {
  const now = Date.now();
  const providers = [
    { name: 'openMeteo', fn: fetchFromOpenMeteo },
    { name: 'metNo', fn: fetchFromMetNo }
  ];
  let lastError = null;

  for (const provider of providers) {
    const state = providerState[provider.name];
    if (state.blockedUntil > now) continue;

    try {
      const rows = await provider.fn(grid);
      providerState[provider.name].blockedUntil = 0;
      return { provider: provider.name, rows };
    } catch (err) {
      lastError = err;
      const message = err?.message || String(err);
      console.warn(`[wind] ${provider.name} failed: ${message}`);
      if (err?.code === 'RATE_LIMIT') {
        providerState[provider.name].blockedUntil = Date.now() + PROVIDER_COOLDOWN_MS[provider.name];
      }
    }
  }

  throw lastError || new Error('No wind provider available');
}

function parseWindQuery(searchParams) {
  const north = Number(searchParams.get('north'));
  const south = Number(searchParams.get('south'));
  const west = Number(searchParams.get('west'));
  const east = Number(searchParams.get('east'));
  const rows = Number(searchParams.get('rows'));
  const cols = Number(searchParams.get('cols'));
  const mode = String(searchParams.get('mode') || 'current').trim().toLowerCase();
  const at = resolveModeLocalHour(mode, searchParams.get('at'));

  if (![north, south, west, east, rows, cols].every(Number.isFinite)) {
    throw new Error('Invalid bounds/rows/cols');
  }
  if (rows < 2 || rows > 12 || cols < 2 || cols > 12) {
    throw new Error('rows/cols out of supported range');
  }
  if (!['current', 'la2025'].includes(mode)) {
    throw new Error('Unsupported wind mode');
  }

  return { north, south, west, east, rows, cols, mode, at };
}

function parseAqiQuery(searchParams) {
  const north = Number(searchParams.get('north'));
  const south = Number(searchParams.get('south'));
  const west = Number(searchParams.get('west'));
  const east = Number(searchParams.get('east'));
  const zoom = Number(searchParams.get('zoom') || 10);
  const mode = String(searchParams.get('mode') || 'current').trim().toLowerCase();
  const at = resolveModeLocalHour(mode, searchParams.get('at'));

  if (![north, south, west, east, zoom].every(Number.isFinite)) {
    throw new Error('Invalid bounds/zoom');
  }
  if (north <= south || east <= west) {
    throw new Error('Invalid bounding box extent');
  }
  if (zoom < 3 || zoom > 20) {
    throw new Error('zoom out of supported range');
  }
  if (!['current', 'la2025'].includes(mode)) {
    throw new Error('Unsupported AQI mode');
  }

  return { north, south, west, east, zoom, mode, at };
}

async function fetchAirNowContoursGeoJson(bounds, zoom) {
  const query = new URLSearchParams({
    where: 'gridcode IS NOT NULL',
    outFields: 'gridcode,Timestamp,Unixtime',
    returnGeometry: 'true',
    geometryType: 'esriGeometryEnvelope',
    geometry: makeEnvelopeParam(bounds),
    inSR: '4326',
    spatialRel: 'esriSpatialRelIntersects',
    outSR: '4326',
    maxAllowableOffset: String(maxAllowableOffsetForZoom(zoom)),
    resultRecordCount: '5000',
    f: 'geojson'
  });
  return fetchArcGisGeoJson(`${AIRNOW_CONTOUR_QUERY_URL}?${query.toString()}`, 12000);
}

function parseCaFireQuery(searchParams) {
  const north = Number(searchParams.get('north'));
  const south = Number(searchParams.get('south'));
  const west = Number(searchParams.get('west'));
  const east = Number(searchParams.get('east'));
  const zoom = Number(searchParams.get('zoom') || 10);
  const mode = String(searchParams.get('mode') || 'current').trim().toLowerCase();

  if (![north, south, west, east, zoom].every(Number.isFinite)) {
    throw new Error('Invalid bounds/zoom');
  }
  if (north <= south || east <= west) {
    throw new Error('Invalid bounding box extent');
  }
  if (zoom < 3 || zoom > 20) {
    throw new Error('zoom out of supported range');
  }
  if (!['current', 'la2025'].includes(mode)) {
    throw new Error('Unsupported fire mode');
  }

  return { north, south, west, east, zoom, mode };
}

function fireBucketStepForZoom(zoom) {
  if (zoom >= 13) return 0.04;
  if (zoom >= 11) return 0.07;
  if (zoom >= 9) return 0.12;
  return 0.2;
}

function bucketize(value, step) {
  return (Math.round(value / step) * step).toFixed(4);
}

function makeFireCacheKey({ north, south, west, east, zoom }) {
  const step = fireBucketStepForZoom(zoom);
  return [
    bucketize(north, step),
    bucketize(south, step),
    bucketize(west, step),
    bucketize(east, step),
    Math.floor(zoom)
  ].join('|');
}

function makeFireCacheKeyWithMode(query) {
  return `${query.mode}|${makeFireCacheKey(query)}`;
}

function maxAllowableOffsetForZoom(zoom) {
  const clamped = Math.max(4, Math.min(zoom, 20));
  const degPerPixel = 360 / (256 * (2 ** clamped));
  return Number((degPerPixel * 2.4).toFixed(8));
}

function makeEnvelopeParam({ west, south, east, north }) {
  return `${west},${south},${east},${north}`;
}

async function fetchArcGisGeoJson(url, timeoutMs = 12000) {
  const { response, data, text } = await fetchJsonWithTimeout(url, {}, timeoutMs);
  if (!response.ok) {
    throw new Error(`ArcGIS HTTP ${response.status}: ${text?.slice(0, 140) || 'unknown'}`);
  }
  if (!data || data.type !== 'FeatureCollection' || !Array.isArray(data.features)) {
    throw new Error('ArcGIS response is not valid GeoJSON');
  }
  return data;
}

async function fetchCaPerimetersGeoJson(bounds, zoom) {
  const query = new URLSearchParams({
    where: "source IN ('FIRIS','NIFC')",
    outFields: 'incident_name,incident_number,source,area_acres,displayStatus,poly_DateCurrent,description,mission',
    returnGeometry: 'true',
    geometryType: 'esriGeometryEnvelope',
    geometry: makeEnvelopeParam(bounds),
    inSR: '4326',
    spatialRel: 'esriSpatialRelIntersects',
    outSR: '4326',
    maxAllowableOffset: String(maxAllowableOffsetForZoom(zoom)),
    orderByFields: 'poly_DateCurrent DESC',
    resultRecordCount: '1200',
    f: 'geojson'
  });
  return fetchArcGisGeoJson(`${CA_PERIMETER_QUERY_URL}?${query.toString()}`, 15000);
}

async function fetchCaIncidentPointsGeoJson(bounds) {
  const query = new URLSearchParams({
    where: "POOState='US-CA' AND ActiveFireCandidate=1",
    outFields: 'IncidentName,IncidentSize,PercentContained,FireDiscoveryDateTime,FireCause,POOCounty,UniqueFireIdentifier,ModifiedOnDateTime_dt',
    returnGeometry: 'true',
    geometryType: 'esriGeometryEnvelope',
    geometry: makeEnvelopeParam(bounds),
    inSR: '4326',
    spatialRel: 'esriSpatialRelIntersects',
    outSR: '4326',
    orderByFields: 'ModifiedOnDateTime_dt DESC',
    resultRecordCount: '300',
    f: 'geojson'
  });
  return fetchArcGisGeoJson(`${CA_INCIDENT_QUERY_URL}?${query.toString()}`, 12000);
}

async function fetchLa2025HistoricalPerimetersGeoJson(bounds, zoom) {
  // Los Angeles major wildfire period (Jan 2025), fixed scenario for CA historical replay.
  const laMajorFireNames = "('PALISADES','EATON','HUGHES','HURST','KENNETH','LIDIA')";
  const query = new URLSearchParams({
    where: `YEAR_=2025 AND UPPER(FIRE_NAME) IN ${laMajorFireNames}`,
    outFields: 'FIRE_NAME,ALARM_DATE,CONT_DATE,GIS_ACRES,UNIT_ID,INC_NUM,YEAR_,STATE,AGENCY',
    returnGeometry: 'true',
    geometryType: 'esriGeometryEnvelope',
    geometry: makeEnvelopeParam(bounds),
    inSR: '4326',
    spatialRel: 'esriSpatialRelIntersects',
    outSR: '4326',
    maxAllowableOffset: String(maxAllowableOffsetForZoom(zoom)),
    orderByFields: 'GIS_ACRES DESC',
    resultRecordCount: '1200',
    f: 'geojson'
  });
  return fetchArcGisGeoJson(`${CA_HISTORICAL_PERIMETER_QUERY_URL}?${query.toString()}`, 15000);
}

async function handleWindApi(req, res, reqUrl) {
  let query;
  try {
    query = parseWindQuery(reqUrl.searchParams);
  } catch (err) {
    return writeJson(res, 400, { error: err.message });
  }

  const key = makeWindCacheKey(query);
  const cached = windCache.get(key);
  if (cached) {
    return writeJson(res, 200, { ...cached, cached: true });
  }

  try {
    const grid = buildGrid(query);
    const windResult = query.mode === 'la2025'
      ? { provider: 'openMeteoArchiveLA2025', rows: await fetchHistoricalWindRows(grid, query.at) }
      : await fetchWindRowsWithFallback(grid);
    const { provider, rows } = windResult;
    const payload = {
      provider,
      cached: false,
      generatedAt: new Date().toISOString(),
      mode: query.mode,
      at: query.at,
      grid: {
        north: query.north, south: query.south, west: query.west, east: query.east,
        rows: query.rows, cols: query.cols
      },
      rows
    };
    setCache(key, payload);
    return writeJson(res, 200, payload);
  } catch (err) {
    const message = err?.message || 'Unable to fetch wind data';
    const status = err?.code === 'RATE_LIMIT' ? 429 : 503;
    return writeJson(res, status, { error: message });
  }
}

async function handleAqiApi(req, res, reqUrl) {
  let query;
  try {
    query = parseAqiQuery(reqUrl.searchParams);
  } catch (err) {
    return writeJson(res, 400, { error: err.message });
  }

  const key = makeAqiCacheKey(query);
  const cached = aqiCache.get(key);
  if (cached && cached.expiresAt > Date.now()) {
    return writeJson(res, 200, { ...cached.payload, cached: true });
  }

  try {
    const bounds = {
      north: query.north,
      south: query.south,
      west: query.west,
      east: query.east
    };
    const contours = await fetchAirNowContoursGeoJson(bounds, query.zoom);
    const warnings = [];
    if (query.mode === 'la2025') {
      warnings.push('AirNow contour layer is latest available data; historical playback is not supported by this source');
    }
    const payload = {
      provider: 'AirNowLatestContoursCombined',
      cached: false,
      generatedAt: new Date().toISOString(),
      mode: query.mode,
      atRequested: query.at,
      query: {
        north: query.north, south: query.south, west: query.west, east: query.east,
        zoom: query.zoom
      },
      warnings,
      contours
    };
    setAqiCache(key, { payload, expiresAt: Date.now() + AQI_CACHE_TTL_MS });
    return writeJson(res, 200, payload);
  } catch (err) {
    const message = err?.message || 'Unable to fetch AQI data';
    const status = err?.code === 'RATE_LIMIT' ? 429 : 503;
    return writeJson(res, status, { error: message });
  }
}

async function handleCaFireApi(req, res, reqUrl) {
  let query;
  try {
    query = parseCaFireQuery(reqUrl.searchParams);
  } catch (err) {
    return writeJson(res, 400, { error: err.message });
  }

  const key = makeFireCacheKeyWithMode(query);
  const now = Date.now();
  const cached = fireCache.get(key);

  if (cached && cached.expiresAt > now) {
    return writeJson(res, 200, { ...cached.payload, cached: true, stale: false });
  }

  const bounds = {
    north: query.north,
    south: query.south,
    west: query.west,
    east: query.east
  };

  const [perimetersResult, incidentsResult] = await Promise.allSettled(
    query.mode === 'la2025'
      ? [fetchLa2025HistoricalPerimetersGeoJson(bounds, query.zoom), Promise.resolve(EMPTY_FC)]
      : [fetchCaPerimetersGeoJson(bounds, query.zoom), fetchCaIncidentPointsGeoJson(bounds)]
  );

  const warnings = [];
  const perimeters = perimetersResult.status === 'fulfilled'
    ? perimetersResult.value
    : EMPTY_FC;
  const incidents = incidentsResult.status === 'fulfilled'
    ? incidentsResult.value
    : EMPTY_FC;

  if (perimetersResult.status !== 'fulfilled') {
    warnings.push(`perimeters: ${perimetersResult.reason?.message || 'failed'}`);
  }
  if (incidentsResult.status !== 'fulfilled') {
    warnings.push(`incidents: ${incidentsResult.reason?.message || 'failed'}`);
  }

  if (perimetersResult.status !== 'fulfilled' && incidentsResult.status !== 'fulfilled') {
    if (cached && cached.staleUntil > now) {
      return writeJson(res, 200, {
        ...cached.payload,
        cached: true,
        stale: true,
        warnings: [...(cached.payload.warnings || []), 'using stale fire cache']
      });
    }
    return writeJson(res, 503, {
      error: 'Unable to fetch CA wildfire layers',
      warnings
    });
  }

  const payload = {
    provider: query.mode === 'la2025' ? 'CA_HISTORICAL_LA2025' : 'CA_FIRIS_NIFC+WFIGS',
    mode: query.mode,
    generatedAt: new Date().toISOString(),
    cached: false,
    stale: false,
    query: {
      north: query.north,
      south: query.south,
      west: query.west,
      east: query.east,
      zoom: query.zoom
    },
    warnings,
    perimeters,
    incidents
  };

  setFireCache(key, {
    payload,
    expiresAt: now + FIRE_CACHE_TTL_MS,
    staleUntil: now + FIRE_CACHE_STALE_MS
  });

  return writeJson(res, 200, payload);
}

async function serveStatic(req, res, reqUrl) {
  const requested = reqUrl.pathname === '/' ? '/index.html' : reqUrl.pathname;
  const normalized = path.normalize(decodeURIComponent(requested)).replace(/^(\.\.(\/|\\|$))+/, '');
  const fullPath = path.join(ROOT, normalized);
  if (!fullPath.startsWith(ROOT)) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  try {
    const data = await fs.readFile(fullPath);
    res.writeHead(200, { 'Content-Type': contentTypeFor(fullPath) });
    res.end(data);
  } catch (_) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Not Found');
  }
}

const server = http.createServer(async (req, res) => {
  try {
    const reqUrl = new URL(req.url, `http://${req.headers.host || `${HOST}:${PORT}`}`);
    if (reqUrl.pathname === '/api/wind-field' && req.method === 'GET') {
      return await handleWindApi(req, res, reqUrl);
    }
    if (reqUrl.pathname === '/api/air-quality' && req.method === 'GET') {
      return await handleAqiApi(req, res, reqUrl);
    }
    if (reqUrl.pathname === '/api/ca-fire' && req.method === 'GET') {
      return await handleCaFireApi(req, res, reqUrl);
    }
    return await serveStatic(req, res, reqUrl);
  } catch (err) {
    res.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: err?.message || 'Internal server error' }));
  }
});

server.listen(PORT, HOST, () => {
  console.log(`[server] running at http://${HOST}:${PORT}`);
});
