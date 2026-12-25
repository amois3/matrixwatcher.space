// One swarm of dots for the whole site. A view only tells the dots where to stand.
const canvas = document.getElementById('swarm'), g = canvas.getContext('2d');
const CAP = 16000, calm = matchMedia('(prefers-reduced-motion:reduce)').matches, LONG = calm ? 0 : 1.15;
const array = () => new Float32Array(CAP);
const x = array(), y = array(), size = array(), fromX = array(), fromY = array(), fromSize = array();
const toX = array(), toY = array(), toSize = array(), bend = array(), late = array(), tone = new Uint8Array(CAP);
const mix = []; // a stable random order, so that neighbours in a word are strangers in time
let used = 0, W = 0, H = 0, dpr = 1, time = 9, over = null, pick = null, mouse = null, push = 0, awake = false, last = 0, seed = 11;
const random = () => (seed = seed * 16807 % 2147483647) / 2147483647;

export const small = () => innerWidth < 700;
export const swarm = {near: -1, onhover: null, get pick() { return pick; }, at: i => [x[i], y[i]], random};

export function setCount(n) {
  n = Math.min(n, CAP);
  if (mix.length > n) mix.splice(0, mix.length, ...mix.filter(i => i < n));
  for (let i = mix.length; i < n; i++) { const k = Math.floor(random() * (i + 1)); mix.push(i); [mix[i], mix[k]] = [mix[k], mix[i]]; }
}
export function reshuffle() {
  for (let i = mix.length - 1; i > 0; i--) { const k = Math.floor(random() * (i + 1)); [mix[i], mix[k]] = [mix[k], mix[i]]; }
}
export function box() {
  const stage = document.getElementById('stage').getBoundingClientRect(), side = small() ? 16 : innerWidth * .06;
  return {x: side, y: stage.top + 10, w: innerWidth - side * 2, h: Math.max(90, stage.height - (small() ? 30 : 38))};
}
export function fit() {
  W = innerWidth; H = innerHeight; dpr = Math.min(devicePixelRatio || 1, 2);
  canvas.width = W * dpr; canvas.height = H * dpr; wake();
}
// place(put) calls put(dot, x, y, size, tone); tone 0 is white, 1 lime, 2 faint.
// options.pick makes dots answer to a touch, options.over draws labels.
export function show(place, options = {}) {
  over = options.over || null; pick = options.pick || null;
  fromX.set(x); fromY.set(y); fromSize.set(size); toSize.fill(0);
  let top = 0;
  place((i, X, Y, S, t = 0) => { if (i >= CAP) return; toX[i] = X; toY[i] = Y; toSize[i] = S; tone[i] = t; if (i >= top) top = i + 1; });
  used = Math.max(used, top);
  for (let i = 0; i < used; i++) {
    if (!toSize[i]) { toX[i] = x[i]; toY[i] = y[i]; } // no place in this view: shrink away
    else if (!fromSize[i]) { // new here: fly in from outside
      fromX[i] = options.quick ? toX[i] : W / 2 + (random() - .5) * W * 1.3;
      fromY[i] = options.quick ? toY[i] : random() < .5 ? -20 : H + 20;
    }
    bend[i] = options.quick ? 0 : (random() - .5) * .5;
    late[i] = options.quick ? 0 : random() * .5;
  }
  time = 0; wake();
}
// Spread n dots evenly over the painted area of a mask.
function fill(area, n, paint) {
  const mask = document.createElement('canvas'), w = mask.width = Math.ceil(area.w), h = mask.height = Math.ceil(area.h);
  const m = mask.getContext('2d', {willReadFrequently: true});
  m.lineCap = m.lineJoin = 'round'; paint(m, w, h);
  const pixels = m.getImageData(0, 0, w, h).data;
  let ink = 0, spots = [];
  for (let i = 3; i < pixels.length; i += 4) ink += pixels[i] > 127;
  let gap = Math.max(1, Math.sqrt(ink / n) * 1.04);
  for (let tries = 0; tries < 60; tries++) {
    spots = [];
    for (let Y = gap / 2, row = 0; Y < h; Y += gap * .93, row++)
      for (let X = row % 2 ? gap : gap / 2; X < w; X += gap)
        if (pixels[((Y | 0) * w + (X | 0)) * 4 + 3] > 127) spots.push([area.x + X, area.y + Y]);
    if (spots.length >= n) break;
    gap *= .985;
  }
  for (let extra = spots.length - n; extra > 0; extra--) spots.splice(Math.floor(random() * spots.length), 1); // at random, so no seam shows
  return {size: Math.min(gap * .74, 16), at: k => spots[Math.floor(k * spots.length / n)] || [area.x + w / 2, area.y + h / 2]};
}
const FONT = px => `900 ${px}px Onest, "Segoe UI", sans-serif`;
export function word(text, quick) {
  const lines = text.split('\n'), spots = fill(box(), mix.length, (m, w, h) => {
    m.font = FONT(200);
    const widest = Math.max(...lines.map(line => m.measureText(line).width)), px = Math.min(w / widest * 200, h / lines.length / .8);
    m.font = FONT(px); m.textAlign = 'center';
    lines.forEach((line, i) => m.fillText(line, w / 2, h / 2 + (i - (lines.length - 1) / 2) * px * .84 + px * .355));
  });
  show(put => mix.forEach((i, k) => put(i, ...spots.at(k), spots.size)), {quick});
}
// A drawing on a 150 x 100 field. toneOf(dot) = 1 rises from the bottom like a level.
export function picture(paint, toneOf, quick) {
  const b = box(), w = Math.min(b.w, b.h * 1.5), spots = fill({x: b.x + (b.w - w) / 2, y: b.y, w, h: b.h}, mix.length, (m, mw, mh) => {
    const unit = Math.min(mw / 150, mh / 100);
    m.translate((mw - 150 * unit) / 2, (mh - 100 * unit) / 2); m.scale(unit, unit); paint(m);
  });
  const order = [...mix].sort((a, c) => toneOf(a) - toneOf(c));
  show(put => order.forEach((i, k) => put(i, ...spots.at(k), spots.size, toneOf(i))), {quick});
}

function draw(dt) {
  time += dt; push += ((mouse && !pick ? 1 : 0) - push) * Math.min(1, dt * 8);
  g.setTransform(dpr, 0, 0, dpr, 0, 0); g.clearRect(0, 0, W, H);
  const px = mouse?.[0] ?? -999, py = mouse?.[1] ?? -999, tones = [new Path2D(), new Path2D(), new Path2D()];
  let best = 18; swarm.near = -1;
  for (let i = 0; i < used; i++) {
    const t = LONG ? Math.min(1, Math.max(0, (time - late[i]) / LONG)) : 1, e = t < .5 ? 4 * t * t * t : 1 - (2 - 2 * t) ** 3 / 2;
    const arc = Math.sin(e * Math.PI) * bend[i], dx = toX[i] - fromX[i], dy = toY[i] - fromY[i];
    x[i] = fromX[i] + dx * e - dy * arc; y[i] = fromY[i] + dy * e + dx * arc; size[i] = fromSize[i] + (toSize[i] - fromSize[i]) * e;
    if (size[i] < .3) continue;
    let X = x[i], Y = y[i]; const mx = X - px, my = Y - py, far = Math.hypot(mx, my);
    if (mouse && far < best && toSize[i]) { best = far; swarm.near = i; }
    if (push > .01 && far < 110) { const k = (1 - far / 110) ** 2 * 58 * push / (far || 1); X += mx * k; Y += my * k; }
    const path = tones[tone[i]]; path.moveTo(X + size[i] / 2, Y); path.arc(X, Y, size[i] / 2, 0, 6.2832);
  }
  g.fillStyle = '#ffffff70'; g.fill(tones[2]); g.fillStyle = '#fff'; g.fill(tones[0]); g.fillStyle = '#d8ff3e'; g.fill(tones[1]);
  if (over) { g.globalAlpha = calm ? 1 : Math.min(1, Math.max(0, time * 1.6 - .5)); g.fillStyle = g.strokeStyle = '#fff'; over(g); g.globalAlpha = 1; }
  swarm.onhover?.();
}
// Draw only while something moves; a settled picture costs nothing.
const busy = () => time < LONG + .7 || (mouse && !pick) || push > .02;
function wake() { if (awake) return; awake = true; last = performance.now(); requestAnimationFrame(loop); }
function loop(now) { draw(Math.min(.05, (now - last) / 1000)); last = now; if (busy()) requestAnimationFrame(loop); else awake = false; }

const aim = event => { mouse = event.target.closest?.('header,#panel>*,dialog') ? null : [event.clientX, event.clientY]; wake(); };
const leave = () => { mouse = null; wake(); };
addEventListener('pointermove', aim); addEventListener('pointerdown', aim);
for (const name of ['pointerleave', 'pointercancel']) document.documentElement.addEventListener(name, leave);
addEventListener('pointerup', event => { if (event.pointerType !== 'mouse' && !pick) leave(); });
fit();
