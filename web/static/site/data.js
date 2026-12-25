// The live answer of the server, shaped for drawing. One reading is one mark on the floor.
export const WORLDS = ['Sun', 'Earth', 'Weather', 'Quantum', 'Markets', 'Blockchain', 'People'];
export const site = {readings: [], moments: [], days: 1, byDay: [[]], coverage: [], pairs: [], live: {}, sources: {}, findings: [], study: {}, benchmark: {}, chance: null, physics: null, forecast: null};

export const num = (x, digits = 0) => x.toLocaleString('en-GB', {minimumFractionDigits: digits, maximumFractionDigits: digits});
export const many = (n, one, more = one + 's') => `${num(n)} ${n === 1 ? one : more}`;
export const esc = text => String(text).replace(/[&<>"']/g, c => `&#${c.charCodeAt()};`);
export const clock = minutes => `${String(Math.floor(minutes / 60)).padStart(2, '0')}:${String(Math.floor(minutes % 60)).padStart(2, '0')}`;
export const dateOf = (seconds, year) => new Date(seconds * 1000).toLocaleDateString('en-GB', {day: 'numeric', month: 'long', timeZone: 'UTC', ...(year && {year: 'numeric'})});
export const dayDate = day => dateOf(site.start + day * 86400);
export const today = () => site.days - 1;
// minutes of the current day that have passed
export const nowMinutes = () => (site.at - site.start) / 60 - today() * 1440;
export const months = (start, days) => Array.from({length: days}, (_, day) => [day, new Date((start + day * 86400) * 1000)])
  .filter(([, date]) => date.getUTCDate() === 1).map(([day, date]) => [day, date.toLocaleDateString('en-GB', {month: 'long', timeZone: 'UTC'})]);
export const isHole = (day, world) => site.coverage[day]?.[world] != null && site.coverage[day][world] < .3;
export const holesOf = world => site.coverage.filter((_, day) => isHole(day, world)).length;

const hourly = name => v => v == null ? `sharp move of ${name}` : `${name} ${v < 0 ? 'fell' : 'rose'} ${num(Math.abs(v), 1)}% in an hour`;
const SAY = {
  'blockchain.any_anomalous': () => 'unusual rhythm of blocks',
  'crypto.btcusdt.price.ret3600': hourly('Bitcoin'), 'crypto.ethusdt.price.ret3600': hourly('Ether'),
  'earthquake.count': () => 'burst of earthquakes',
  'earthquake.max_magnitude': (v, place) => `magnitude ${v == null ? '4.5+' : num(v, 1)} earthquake${place ? `, ${place}` : ''}`,
  'news.new_items_count': () => 'burst of news',
  'quantum_rng.randomness_score': () => 'unusual quantum noise',
  'solar_activity.f107_flux': () => 'jump in solar radio waves', 'solar_activity.proton_flux_10mev': () => 'stream of solar protons',
  'solar_activity.xray_peak_long_flux': () => 'X-ray flare on the Sun',
  'solar_wind.bt': () => 'jump in the solar wind’s magnetic field', 'solar_wind.bz_gsm': () => 'solar wind’s magnetic field turned',
  'solar_wind.bz_south': () => 'solar wind’s magnetic field turned south', 'solar_wind.density': () => 'jump in solar wind density',
  'solar_wind.speed': () => 'jump in solar wind speed', 'space_weather.kp_index': () => 'Earth’s magnetic field disturbed',
  'volcanic_activity.new_eruptions_fresh': () => 'report of a new eruption', 'volcanic_activity.new_unrest_fresh': () => 'report of a restless volcano',
  'weather.pressure_hpa': () => 'sudden change of air pressure', 'weather.temperature_celsius': () => 'sudden change of temperature',
  'wikipedia_edits.edits_per_sec': v => v != null && v < 2 ? 'lull in Wikipedia edits' : 'burst of Wikipedia edits'};
export const describe = (key, value, place) => (SAY[key] || (() => 'unusual reading'))(value, place);
export const saying = (event, keys = site.keys) => describe(keys[event[2]], event[3], event[4]);
export const capital = text => text[0].toUpperCase() + text.slice(1);

/* ---------- glitches: three worlds within 15 minutes, by the rule of the study code ---------- */
export const WINDOW = 15;
// Each moment is told at its fullest: `events` are the readings of the window with most worlds.
export function moments(list) {
  const count = Array(7).fill(0), found = [];
  let from = 0, kinds = 0, now = null;
  list.forEach((event, i) => {
    while (from < i && event[0] - list[from][0] >= WINDOW) if (!--count[list[from++][1]]) kinds--;
    if (kinds < 3) now = null;
    if (!count[event[1]]++) kinds++;
    if (kinds < 3) return;
    if (!now) found.push(now = {at: event[0], kinds: 0});
    if (kinds > now.kinds) Object.assign(now, {kinds, from: list[from][0], events: list.slice(from, i + 1), worlds: count.flatMap((n, w) => n ? [w] : [])});
  });
  return found;
}

/* ---------- loading ---------- */
async function get(url) {
  const answer = await fetch(url);
  if (!answer.ok) throw new Error(`${url}: ${answer.status}`);
  return answer.json();
}
// Returns true when something on the page may have changed.
export async function load() {
  const fresh = await get('/snapshots/site.json').catch(() => get('/api/site'));
  if (fresh.at <= site.at) return false;
  Object.assign(site, fresh);
  site.byDay = Array.from({length: site.days}, () => []);
  for (const e of site.readings) site.byDay[Math.floor(e[0] / 1440)]?.push([e[0] % 1440, ...e.slice(1)]);
  site.moments = moments(site.readings);
  return true;
}
export const isLate = () => Date.now() / 1000 - site.at > 1200;

// Reports that may not exist yet: their part of the page stays hidden without them.
export const loadReport = name => get(`/snapshots/${name}.json`).catch(() => null);

// The closed summer, 1 June to 23 September 2026. Only these days may be compared
// with chance: the running study publishes no test before its end.
let summer;
export const loadSummer = () => summer ||= get(new URL('summer.json', import.meta.url)).then(s => ({...s, moments: moments(s.readings)})).catch(error => { summer = null; throw error; });
