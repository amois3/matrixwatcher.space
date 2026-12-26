// Six pictures of the same cat. Each function takes its canvas and returns a scene.
import {site, clock, saying, capital, WORLDS} from './data.js';
import {INK, GREEN, EYES, clamp, mix, scene, sprite, bandY, walk, sit, eyes, bristle} from './cat.js';

export const calm = matchMedia('(prefers-reduced-motion:reduce)').matches;
const small = w => w < 800;
const pointer = {x: innerWidth / 2, y: innerHeight / 2, moved: -1e9}, touch = matchMedia('(hover:none)').matches;
for (const kind of ['pointermove', 'pointerdown']) addEventListener(kind, e => { pointer.x = e.clientX; pointer.y = e.clientY; pointer.moved = performance.now(); }, {passive: true});
// The eyes of one cat. Give the places of her eyes on the canvas and get their looks:
// every direction counts, and a pointer close by moves them as clearly as a far one.
function watcher(canvas) {
  const looks = [[0, 0], [0, 0]];
  return (places, dt) => {
    const box = canvas.getBoundingClientRect(), now = performance.now(), alone = touch && now - pointer.moved > 4000, ease = dt ? 1 - Math.exp(-dt * 16) : 1;
    return places.map(([x, y], i) => {
      const dx = pointer.x - box.left - x, dy = pointer.y - box.top - y, d = Math.hypot(dx, dy) || 1, pull = d / (d + 80);
      // nobody touches the screen: she looks around by herself
      const goal = alone ? [Math.sin(now / 1900) * .7, Math.sin(now / 2700) * .4] : [dx / d * pull, dy / d * pull];
      looks[i] = looks[i].map((v, k) => v + (goal[k] - v) * ease); return looks[i];
    });
  };
}
const spot = ([x, y], left, floor, s, shift = 0) => [left + x * s + shift, floor - (190 - y) * s];
// eyes open 0..1 with a blink every few seconds
const blink = time => { const t = time % 5.3; return t < .22 ? Math.abs(t / .11 - 1) : 1; };
const name = (g, text, x, y, align, px) => { g.font = `600 ${px}px Golos, sans-serif`; g.textAlign = align; g.fillText(text, x, y); };

/* ---------- she walks through the days; three worlds together make her walk twice ---------- */
export function walking(canvas, tell) {
  const cat = sprite(), kick = Array(7).fill(0), look = watcher(canvas);
  const cause = Array(7).fill(null); // the reading that has knocked each slice
  let at = 0, next = 0, ghosts = [], twice = null, last = null, hush = 0, rest = 0, sits = false;
  const end = () => (site.at - site.start) / 60, day = () => Math.floor(at / 1440);
  const jump = minute => { at = clamp(minute, 0, end()); next = site.readings.findIndex(e => e[0] > at); if (next < 0) next = site.readings.length; twice = null; sits = false; hush = 0; };
  const knock = (world, force) => { kick[world] = force * (world % 2 && world > 1 ? -1 : 1); };
  function advance(dt) {
    if (twice) {
      twice.wait -= dt; if (twice.wait > 0) return;
      at += dt * 40;
      if (at >= twice.moment.at) { last = twice.moment; twice = null; hush = 3.2; jumpKeep(last.at); }
      return;
    }
    at += dt * 40;
    while (next < site.readings.length && site.readings[next][0] <= at) {
      const e = site.readings[next++]; cause[e[1]] = e; knock(e[1], Math.min(1.3, Math.abs(kick[e[1]]) + .8));
      const moment = site.moments.find(m => m.at === e[0]);
      if (moment && moment !== last) { moment.events.forEach(e => { cause[e[1]] = e; }); moment.worlds.forEach(w => knock(w, 1.5)); twice = {moment, wait: .55}; ghosts.push({at, alpha: .8}); at = Math.max(moment.at - 100, Math.floor(moment.at / 1440) * 1440); return; }
    }
    if (at >= end()) { at = end(); sits = true; rest = 0; }
  }
  const jumpKeep = minute => { at = minute; next = site.readings.findIndex(e => e[0] > at); if (next < 0) next = site.readings.length; };
  const self = scene(canvas, (g, w, h, dt, time) => {
    const tiny = small(w), floor = Math.round(h * (tiny ? .665 : .85)), room = (floor - self.under - 10) / 182, s = Math.max(.5, Math.min(room, tiny ? w / 350 : Math.min(h * .00245, w / 640))), wide = 340 * s;
    if (!site.at) { cat.pose(s, self.dpr, q => walk(q, .1)); g.fillStyle = INK; g.fillRect(0, floor, w, 3); cat.slices(g, w * .3, floor); return; }
    if (dt) { if (sits) { rest += dt; while (next < site.readings.length) { const e = site.readings[next++]; cause[e[1]] = e; knock(e[1], 1); } } else advance(dt); }
    hush = Math.max(0, hush - dt);
    for (let i = 0; i < 7; i++) kick[i] *= Math.exp(-dt * (twice ? .5 : 1.5));
    const xAt = minute => mix(-wide * .5, w - wide * .5, minute % 1440 / 1440), x = xAt(at), stride = m => xAt(m) / s / 81, shift = kick.map(k => k * s * 44);
    // the day lies on the floor: every reading waits at its hour, in the lane of its world
    g.fillStyle = INK; g.fillRect(0, floor, w, 3);
    const lane = tiny ? (h < 700 ? 4 : 6) : Math.min(13, (h - floor) * .075), from = day() * 1440;
    for (const e of site.readings) { if (e[0] < from) continue; if (e[0] >= from + 1440) break; g.globalAlpha = e[0] <= at ? 1 : .28; g.fillRect((e[0] - from) / 1440 * w - 2, floor + 9 + lane * e[1], tiny ? 3 : 5, lane - 2); }
    g.globalAlpha = 1;
    let place = x;
    if (sits) {
      const big = s * (tiny ? 1 : 1.12), edge = clamp(w * .036, 18, 60); // her tail ends where the text does
      const seat = place = clamp(x, -70 * s, w - edge - 296 * big), looks = look(EYES.sit.map(e => spot(e, seat, floor, big, shift[1])), dt);
      cat.pose(big, self.dpr, q => sit(q, time, looks, blink(time)));
      cat.slices(g, seat, floor, shift);
    } else {
      const pose = minute => { const [eye] = look([spot(EYES.walk, xAt(minute), floor, s, minute === at ? shift[2] : 0)], minute === at ? dt : 0); cat.pose(s, self.dpr, q => walk(q, stride(minute), eye, blink(time))); };
      ghosts = ghosts.filter(o => (o.alpha -= dt * (twice ? .1 : .5)) > .03);
      for (const o of ghosts) { pose(o.at); cat.slices(g, xAt(o.at), floor, null, o.alpha * .8); }
      pose(at);
      cat.slices(g, x, floor, shift);
    }
    g.fillStyle = INK;
    if (!tiny) for (let i = 0; i < 6; i++) if (cause[i] && Math.abs(kick[i]) > .2) { // what has just knocked this slice
      const y = bandY(floor, s, i), why = capital(saying(cause[i])); if (y < self.under - 40) continue;
      g.font = '500 16px Golos, sans-serif'; const long = Math.max(g.measureText(why).width, 90), right = place + wide * 1.05 + long < w - 12, left = place + (sits ? 100 * s : 0);
      const edge = right ? Math.max(12, Math.min(w - long - 12, place + wide * 1.03 + Math.max(0, shift[i]))) : Math.max(long + 12, left - 10 + Math.min(0, shift[i]));
      g.globalAlpha = Math.min(1, Math.abs(kick[i]) * 1.6); if (s < 1.25) { name(g, why, edge, y + 5, right ? 'left' : 'right', 16); continue; } // no room for two lines
      name(g, WORLDS[i], edge, y - 3, right ? 'left' : 'right', 19); g.font = '500 16px Golos, sans-serif'; g.fillText(why, edge, y + 16);
    }
    g.globalAlpha = 1;
    const top = kick.reduce((best, k, i) => Math.abs(k) > Math.abs(kick[best]) ? i : best, 0);
    tell({at, sits, moment: twice?.moment || (hush ? last : null), kick, slipped: Math.abs(kick[top]) > .12 ? cause[top] : null});
  });
  return Object.assign(self, {jump, under: 0, // the text above her ends here
    toGlitch() { // the latest first, then one earlier each time
      const list = site.moments; if (!list.length) return self.now();
      const i = last || twice ? list.indexOf(twice?.moment || last) - 1 : list.length - 1, m = list[(i + list.length) % list.length];
      last = null; ghosts = []; jump(Math.max(m.at - 70, Math.floor(m.at / 1440) * 1440));
      if (calm) { at = m.at; last = m; hush = 1e9; m.events.forEach(e => { cause[e[1]] = e; }); m.worlds.forEach(w => knock(w, 1.2)); self.draw(0); }
    },
    now() { ghosts = []; jump(end()); sits = true; last = null; self.draw(0); },
    seek(share) { ghosts = []; const d = sits ? Math.floor(end() / 1440) : day(); jump(d * 1440 + clamp(share, 0, .999) * 1440); last = null; self.draw(0); },
  });
}

/* ---------- one glitch: a slice slides right by the minute its world became unusual ---------- */
export function slipping(canvas) {
  const cat = sprite(), shift = Array(7).fill(0), look = watcher(canvas); let moment = null;
  const self = scene(canvas, (g, w, h, dt, time) => {
    if (!moment) return;
    const tiny = small(innerWidth), scale = tiny ? 34 : 44, s = Math.min((h - scale) / 216, w * .62 / 320), floor = h - scale, left = 34 * s, room = w - left - 322 * s;
    moment.events.toReversed().forEach(e => { goal[e[1]] = clamp((e[0] - moment.from) / 15, 0, 1); });
    for (let i = 0; i < 7; i++) shift[i] += ((moment.worlds.includes(i) ? 24 * s + goal[i] * (room - 24 * s) : 0) - shift[i]) * (calm || !dt ? 1 : 1 - Math.exp(-dt * 5));
    g.fillStyle = INK; g.fillRect(0, floor, w, 3);
    const [eye] = look([spot(EYES.walk, left, floor, s)], dt); cat.pose(s, self.dpr, q => walk(q, .1, eye, blink(time)));
    cat.slices(g, left, floor, null, .16); cat.slices(g, left, floor, shift, WORLDS.map((_, i) => moment.worlds.includes(i) ? 1 : 0));
    const zero = left + 24 * s + 300 * s, span = room - 24 * s;
    for (const w7 of moment.worlds) { const y = bandY(floor, s, w7), x = zero + span * goal[w7], half = 230 / 14 * s; g.globalAlpha = .35; if (y + half < floor) g.fillRect(x - 1, y + half, 2, floor - y - half); g.globalAlpha = 1; g.fillRect(x - 3, y - half + 1, 6, Math.min(half * 2 - 2, floor - y + half - 1)); }
    for (const minute of span < 260 ? [0, 15] : [0, 5, 10, 15]) { const x = zero + span * minute / 15; g.fillRect(x - 1, floor, 2, 9); name(g, clock((moment.from + minute) % 1440), Math.min(x, w - 26), floor + (tiny ? 25 : 31), 'center', tiny ? 13 : 17); }
  });
  const goal = Array(7).fill(0);
  return Object.assign(self, {show(m) { moment = m; goal.fill(0); if (calm) self.draw(0); }});
}

/* ---------- a small cat of the test; her slices show which worlds took part more than usual ---------- */
export function guess(canvas, shares) {
  const cat = sprite(), look = watcher(canvas), late = Math.random() * 5; let asleep = false;
  const self = scene(canvas, (g, w, h, dt, time) => { const s = w / 400, [eye] = look([spot(EYES.walk, 26 * s, 202 * s, s)], dt); cat.pose(s, self.dpr, q => walk(q, .1, eye, asleep ? 0 : blink(time + late))); cat.slices(g, 26 * s, 202 * s, shares.map(v => clamp(v * 90, -26, 30) * s)); });
  return Object.assign(self, {sleep() { asleep = true; self.draw(0); }});
}

/* ---------- the box nobody may open yet ---------- */
export function boxed(canvas, label) {
  const look = watcher(canvas); let shake = 0;
  const self = scene(canvas, (g, w, h, dt, time) => {
    shake = Math.max(0, shake - dt * 1.6); const side = Math.min(w * .9, h * 1.06), x = (w - side) / 2 + Math.sin(time * 60) * shake * 5, y = h * .3, deep = Math.min(h * .68, side * .64), lift = side * (.105 + .02 * Math.sin(time * .9) + shake * .06);
    // the lid, slightly raised on one side; she looks out of the dark gap
    g.fillStyle = GREEN; g.beginPath(); g.moveTo(x - side * .03, y - lift - side * .13); g.lineTo(x + side * 1.03, y - side * .1); g.lineTo(x + side * 1.03, y); g.lineTo(x - side * .03, y - lift - side * .03); g.fill();
    g.fillRect(x, y + side * .025, side, deep);
    const ex = x + side * .27, ey = y - side * .028; eyes(g, ex, ey, side * .052, side * .034, look([[ex - side * .052, ey], [ex + side * .052, ey]], dt), blink(time * 1.2));
    g.fillStyle = INK; const [head, big] = label(); g.textAlign = 'left';
    g.font = `700 ${side * .047}px Unbounded, sans-serif`; g.fillText(head, x + side * .06, y + side * .15);
    let px = side * .23; g.font = `700 ${px}px Unbounded, sans-serif`; px *= Math.min(1, side * .87 / g.measureText(big).width); g.font = `700 ${px}px Unbounded, sans-serif`; g.fillText(big, x + side * .05, y + side * .2 + px * .82);
    for (let i = 0; i < 7; i++) g.fillRect(x + side * (.06 + i * .036), y + deep - side * .075, side * (.01 + (i * 5 % 3) * .008), side * .055); // the seven worlds as a parcel mark
  });
  return Object.assign(self, {knock() { shake = 1; if (calm) self.draw(0); }});
}

/* ---------- the forecast: the higher the expected Kp, the higher her fur ---------- */
export function bristling(canvas) {
  const cat = sprite(), look = watcher(canvas); let alarm = 0;
  const self = scene(canvas, (g, w, h, dt, time) => {
    const f = site.forecast, goal = f ? clamp((Math.max(f.peak, f.kp || 0) - 1) / 6, 0, 1) : 0, s = Math.min((h - 10) / 225, w / 320), floor = h - 6;
    alarm += (goal - alarm) * (calm || !dt ? 1 : 1 - Math.exp(-dt * 2));
    const left = (w - 330 * s) / 2, [eye] = look([spot(EYES.bristle, left, floor, s)], dt);
    cat.pose(s, self.dpr, q => bristle(q, calm ? 0 : time, alarm, eye, blink(time))); g.fillStyle = INK; g.fillRect(0, floor, w, 3); cat.slices(g, left, floor);
  });
  return self;
}

/* ---------- she sits in front of you; the open world is the slice pulled out ---------- */
export function seated(canvas) {
  const cat = sprite(), shift = Array(7).fill(0), look = watcher(canvas); let chosen = -1;
  const self = scene(canvas, (g, w, h, dt, time) => {
    const s = Math.min((h - 24) / 218, w / 330), floor = h - 14, x = w / 2 - 176 * s;
    for (let i = 0; i < 7; i++) shift[i] += ((i === chosen ? Math.min(74 * s, w * .2) : 0) - shift[i]) * (calm || !dt ? 1 : 1 - Math.exp(-dt * 9));
    const looks = look(EYES.sit.map(e => spot(e, x, floor, s, shift[1])), dt);
    cat.pose(s, self.dpr, q => sit(q, calm ? 1 : time, looks, blink(time)));
    g.fillStyle = INK; g.fillRect(0, floor, w, 3); cat.slices(g, x, floor, shift);
  });
  return Object.assign(self, {pick(world) { chosen = world; if (calm) self.draw(0); }});
}

/* ---------- on the pages to read she keeps the visitor company; a tap knocks her slices ---------- */
export function pet(canvas, pose) {
  const cat = sprite(), kick = Array(7).fill(0), look = watcher(canvas), sitting = pose === 'sit';
  const self = scene(canvas, (g, w, h, dt, time) => {
    const s = Math.min((h - 4) / (sitting ? 200 : 188), w / 345), left = w - 325 * s, t = calm ? 1 : time;
    for (let i = 0; i < 7; i++) kick[i] *= Math.exp(-dt * 1.8);
    const looks = look((sitting ? EYES.sit : [EYES[pose]]).map(e => spot(e, left, h, s)), dt), open = blink(time);
    cat.pose(s, self.dpr, q => sitting ? sit(q, t, looks, open) : pose === 'walk' ? walk(q, .1, looks[0], open) : bristle(q, t, .6, looks[0], open));
    cat.slices(g, left, h, kick.map(k => k * 60 * s));
  });
  if (!calm) canvas.addEventListener('click', () => kick.forEach((_, i) => { kick[i] = Math.random() * 2 - 1; }));
  return self;
}

/* ---------- the small face in the header watches the pointer like every other cat ---------- */
export function logo(svg) {
  const [whites, pupils] = ['circle', 'ellipse'].map(shape => [...svg.querySelectorAll(shape)]), look = watcher(svg);
  const [clip, defs] = ['clipPath', 'defs'].map(tag => document.createElementNS(svg.namespaceURI, tag)), at = (eye, key) => +eye.getAttribute(key);
  const eyes = whites.map(eye => ({x: at(eye, 'cx'), y: at(eye, 'cy'), r: at(eye, 'r')}));
  clip.id = 'brand-eyes'; clip.append(...whites.map(eye => eye.cloneNode())); defs.append(clip); svg.prepend(defs);
  pupils[0].parentNode.setAttribute('clip-path', 'url(#brand-eyes)');
  let seen = true; new IntersectionObserver(([entry]) => { seen = entry.isIntersecting; }).observe(svg);
  return {draw(dt) {
    if (!seen) return; const s = svg.clientWidth / 64;
    look(eyes.map(eye => [eye.x * s, eye.y * s]), dt).forEach(([dx, dy], i) => {
      const {x, y, r} = eyes[i]; pupils[i].setAttribute('cx', (x + dx * r * .62).toFixed(2)); pupils[i].setAttribute('cy', (y + dy * r * .5).toFixed(2));
    });
  }};
}
