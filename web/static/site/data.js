// The live answer of the server, shaped for drawing. One reading is one dot.
export const WORLDS = ['Sun', 'Earth', 'Weather', 'Quantum', 'Markets', 'Blockchain', 'People'];
export const site = {readings: [], days: 1, byDay: [[]], coverage: [], pairs: [], live: {}, sources: {}, findings: [], study: {}, benchmark: {}, chance: null, physics: null, forecast: null};

export const num = (x, digits = 0) => x.toLocaleString('en-GB', {minimumFractionDigits: digits, maximumFractionDigits: digits});
export const many = (n, one, more = one + 's') => `${num(n)} ${n === 1 ? one : more}`;
export const esc = text => String(text).replace(/[&<>"']/g, c => `&#${c.charCodeAt()};`);
export const clock = minutes => `${String(Math.floor(minutes / 60)).padStart(2, '0')}:${String(Math.floor(minutes % 60)).padStart(2, '0')}`;
export const dateOf = (seconds, year) => new Date(seconds * 1000).toLocaleDateString('en-GB', {day: 'numeric', month: 'long', timeZone: 'UTC', ...(year && {year: 'numeric'})});
export const dayDate = day => dateOf(site.start + day * 86400);
export const dayName = day => new Date((site.start + day * 86400) * 1000).toISOString().slice(0, 10);
export const dayFrom = name => Math.round((Date.parse(name) / 1000 - site.start) / 86400);
export const today = () => site.days - 1;
// minutes of the current day that have passed
export const nowMinutes = () => (site.at - site.start) / 60 - today() * 1440;
export const months = (start, days) => Array.from({length: days}, (_, day) => [day, new Date((start + day * 86400) * 1000)])
  .filter(([, date]) => date.getUTCDate() === 1).map(([day, date]) => [day, date.toLocaleDateString('en-GB', {month: 'long', timeZone: 'UTC'})]);
export const isHole = (day, world) => site.coverage[day]?.[world] != null && site.coverage[day][world] < .3;
export const holesOf = world => site.coverage.filter((_, day) => isHole(day, world)).length;
export const totalOf = world => site.readings.filter(e => e[1] === world).length;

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
export const keyOf = event => site.keys[event[2]];
export const saying = event => (SAY[keyOf(event)] || (() => 'unusual reading'))(event[3], event[4]);
export const capital = text => text[0].toUpperCase() + text.slice(1);

/* ---------- coincidences: three worlds within 15 minutes ---------- */
export const WINDOW = 15;
// 1 for each reading that took part in such a moment
export function marked(list) {
  const marks = new Uint8Array(list.length), count = Array(7).fill(0);
  let from = 0, kinds = 0;
  list.forEach((event, i) => {
    if (!count[event[1]]++) kinds++;
    while (event[0] - list[from][0] >= WINDOW) if (!--count[list[from++][1]]) kinds--;
    if (kinds > 2) for (let k = i; k >= from && !marks[k]; k--) marks[k] = 1;
  });
  return marks;
}
// how many such moments, by the rule of count_episodes() in the study code
export function episodes(list) {
  const count = Array(7).fill(0);
  let from = 0, kinds = 0, inside = false, found = 0;
  list.forEach((event, i) => {
    while (from < i && event[0] - list[from][0] >= WINDOW) if (!--count[list[from++][1]]) kinds--;
    if (kinds < 3) inside = false;
    if (!count[event[1]]++) kinds++;
    if (kinds > 2 && !inside) { found++; inside = true; }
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
  site.triple = marked(site.readings);
  return true;
}
export const isLate = () => Date.now() / 1000 - site.at > 1200;

// The closed summer, 1 June to 23 September 2026. The visitor may shuffle these
// days. The running study publishes no test before its end, so its days stay out.
let summer;
export const loadSummer = () => summer ||= get('/static/site/summer.json').catch(error => { summer = null; throw error; });
