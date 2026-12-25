// The drawings. Each one gives every dot a place; words are drawn in swarm.js.
import {WORLDS, site, num, many, clock, dayDate, dayName, today, nowMinutes, months, isHole, totalOf, saying, marked, episodes, loadSummer} from './data.js';
import {box, show, small} from './swarm.js';

const names = () => small() ? ['Sun', 'Earth', 'Weather', 'Quant.', 'Markets', 'Blocks', 'People'] : WORLDS;
function label(g, text, x, y, align = 'left', px = 15) { g.font = `600 ${px}px Onest, sans-serif`; g.textAlign = align; g.fillText(text, x, y); }
// seven horizontal lanes with the names of the worlds on the left, or above on a phone
function lanes() {
  const b = box(), left = small() ? 0 : 112, h = (b.h - 20) / 7;
  return {b, h, x: b.x + left, w: b.w - left, drop: small() ? 7 : 0, mid: world => b.y + h * (world + .5),
    names(g, note = () => '') { names().forEach((name, i) => label(g, name + note(i), b.x, b.y + h * (i + .5) + (small() ? 12 - h / 2 : 5), 'left', small() ? 13 : 16)); }};
}
function monthNames(g, start, days, x, w, y) {
  let free = -99;
  for (const [day, name] of months(start, days)) { const at = x + w * day / days; if (at > free) { label(g, name, at, y, 'left', small() ? 13 : 15); free = at + g.measureText(name).width + 10; } }
}

export function calendar(quick) {
  const b = box(), left = small() ? 0 : 56, x = b.x + left, w = b.w - left, top = b.y + 8, h = b.h - 34, {readings, triple, days} = site;
  const dot = Math.max(3, Math.min(8, w / days * .62));
  show(put => readings.forEach((e, i) => put(i, x + w * (Math.floor(e[0] / 1440) + .5) / days, top + h * (e[0] % 1440) / 1440, triple[i] ? dot * 1.6 : dot, triple[i])), {quick,
    pick(i) { const e = readings[i]; if (!e) return; const day = Math.floor(e[0] / 1440); return {say: `${dayDate(day)}, ${clock(e[0] % 1440)}. ${WORLDS[e[1]]}: ${saying(e)}`, open: dayName(day)}; },
    over(g) { monthNames(g, site.start, days, x, w, b.y + b.h + 8); if (left) for (const hour of [0, 6, 12, 18]) label(g, `${hour}:00`, x - 14, top + h * hour / 24 + 6, 'right'); }});
}

export function columns(quick) {
  const b = box(), col = b.w / 7, h = b.h - 48, totals = WORLDS.map((_, i) => totalOf(i)), max = Math.max(1, ...totals), used = Array(7).fill(0);
  const across = Math.max(5, Math.floor(Math.sqrt(max * col * .72 / h))), step = Math.min(col * .72 / across, h / Math.ceil(max / across));
  show(put => site.readings.forEach((e, i) => { const n = used[e[1]]++; put(i, b.x + col * (e[1] + .5) + (n % across - (across - 1) / 2) * step, b.y + 22 + h - (Math.floor(n / across) + .5) * step, step * .76); }), {quick,
    pick(i) { const e = site.readings[i]; return e && {say: `${WORLDS[e[1]]}: ${many(totals[e[1]], 'reading')}`, open: `world-${e[1]}`}; },
    over(g) { totals.forEach((n, i) => { const x = b.x + col * (i + .5); label(g, names()[i], x, b.y + b.h + 2, 'center', small() ? 12 : 16); label(g, num(n), x, b.y + 14 + h - Math.ceil(n / across) * step, 'center', small() ? 14 : 20); }); }});
}

export function dayLanes(day, quick) {
  const l = lanes(), events = site.byDay[day], end = day === today() ? nowMinutes() : 1440, hot = marked(events), big = Math.min(17, l.h * .4);
  const first = events.length ? site.readings.findIndex(e => e[0] >= day * 1440) : 0, spare = [];
  site.readings.forEach((_, i) => { if (i < first || i >= first + events.length) spare.push(i); });
  const each = Math.max(1, Math.floor(spare.length / 7));
  show(put => {
    events.forEach((e, k) => put(first + k, l.x + l.w * e[0] / 1440, l.mid(e[1]) + l.drop, big, hot[k]));
    // the other days line up as the seven threads of this one
    spare.forEach((i, k) => { const world = Math.min(6, Math.floor(k / each)); if (isHole(day, world) && k % 9) return; put(i, l.x + l.w * end / 1440 * (k - world * each) / each, l.mid(world) + l.drop, 2.2, 2); });
  }, {quick,
    pick(i) { const e = events[i - first]; return e && {say: `${clock(e[0])}. ${WORLDS[e[1]]}: ${saying(e)}`}; },
    over(g) {
      l.names(g, world => small() && isHole(day, world) ? ', little data' : '');
      const hours = small() ? [0, 12, 24] : [0, 3, 6, 9, 12, 15, 18, 21, 24];
      for (const hour of hours) label(g, hour, l.x + l.w * hour / 24, l.b.y + l.b.h + 8, hour === 0 ? 'left' : hour === 24 ? 'right' : 'center', 14);
    }});
}

export function gaps(quick) {
  const l = lanes(), w = l.w / site.days, cells = [];
  for (let world = 0; world < 7; world++) for (let day = 0; day < site.days; day++) if (!isHole(day, world)) cells.push([day, world]);
  const n = site.readings.length, rows = Math.max(1, Math.ceil(n / cells.length)), step = Math.min(l.h * (small() ? .5 : .66) / rows, w * 1.5);
  show(put => { for (let i = 0; i < n; i++) { const [day, world] = cells[i % cells.length], row = Math.floor(i / cells.length); put(i, l.x + w * (day + .5), l.mid(world) + l.drop + (row - (rows - 1) / 2) * step, Math.min(w * .74, step * .82)); } }, {quick,
    over(g) { l.names(g); monthNames(g, site.start, site.days, l.x, l.w, l.b.y + l.b.h + 8); }});
}

export function pairs(quick) {
  const b = box(), side = Math.min(b.h - 8, b.w), cell = side / 7, left = b.x + (b.w - side) / 2, owner = [];
  const most = Math.max(1, ...site.pairs.map(p => Math.max(p[2], p[3]))), k = cell * .44 / Math.sqrt(most);
  const center = p => [left + cell * (p[0] + .5), b.y + cell * (p[1] + .5)];
  show(put => { let i = 0; site.pairs.forEach((p, q) => { const [cx, cy] = center(p); for (let n = 0; n < p[2]; n++) { const r = Math.sqrt(n + .5) * k; owner[i] = q; put(i++, cx + Math.cos(n * 2.39996) * r, cy + Math.sin(n * 2.39996) * r, Math.max(2.2, k * 1.45)); } }); }, {quick,
    pick(i) { const p = site.pairs[owner[i]]; return p && {say: `${WORLDS[p[0]]} and ${WORLDS[p[1]]}: matched ${many(p[2], 'time')}, chance gives ${num(p[3], 1)}`}; },
    over(g) {
      g.lineWidth = 2; g.strokeStyle = '#d8ff3e';
      for (const p of site.pairs) { g.beginPath(); g.arc(...center(p), Math.max(3, Math.sqrt(p[3]) * k), 0, 7); g.stroke(); }
      names().forEach((name, i) => label(g, name, left + cell * (i + .5), b.y + cell * (i + .5) + 5, 'center', small() ? 11.5 : Math.min(17, cell * .21)));
    }});
}

/* ---------- the shuffle, with the closed summer only ---------- */
export const trial = {ready: false, real: 0, after: null, runs: []};
let blocks, summer, shift;
const still = () => blocks.map(() => Array(7).fill(0)), chance = () => blocks.map(([, days]) => Array.from({length: 7}, () => Math.floor(Math.random() * days)));
// move each world by whole days inside its month: hours stay, the link between worlds breaks
const moved = by => summer.readings.map(([minute, world], i) => {
  const m = blocks.findLastIndex(([from]) => minute >= from * 1440), [from, days] = blocks[m];
  return [from * 1440 + (minute - from * 1440 + by[m][world] * 1440) % (days * 1440), world, i];
}).sort((a, b) => a[0] - b[0]);
export async function prepareTrial() {
  if (trial.ready) return;
  summer = await loadSummer();
  const starts = [...new Set([0, ...months(summer.start, summer.days).map(([day]) => day)])];
  blocks = starts.map((from, i) => [from, (starts[i + 1] ?? summer.days) - from]);
  shift = still(); trial.real = episodes(moved(shift)); trial.ready = true;
}
export function shuffle(times) {
  for (let i = 0; i < times; i++) { shift = chance(); trial.after = episodes(moved(shift)); trial.runs.push(trial.after); }
}
export function restore() { shift = still(); trial.after = null; }
export function trialView(quick) {
  const l = lanes(), list = moved(shift), hot = marked(list), total = summer.days * 1440, dot = Math.max(2.6, Math.min(5.5, l.w / summer.days * .55));
  show(put => list.forEach((e, k) => put(e[2], l.x + l.w * e[0] / total, l.mid(e[1]) + l.drop + (e[0] % 1440 / 1440 - .5) * l.h * (small() ? .5 : .7), hot[k] ? dot * 1.6 : dot, hot[k])), {quick,
    over(g) { l.names(g); monthNames(g, summer.start, summer.days, l.x, l.w, l.b.y + l.b.h + 8); }});
}
trial.count = () => summer?.readings.length ?? 0;
