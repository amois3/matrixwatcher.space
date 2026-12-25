// The cat: three poses on one field, 400 x 230 units with the floor at 190.
// She is always shown through `slices`: seven bands, one per world.
export const INK = '#04140b', GREEN = '#2fd67b', EYE = '#f7ffb0';
export const clamp = (x, a, b) => Math.max(a, Math.min(b, x)), mix = (a, b, t) => a + (b - a) * t;
const FIELD = {x: 30, y: 15, w: 400, h: 230}, BAND = FIELD.h / 7;
// where the eyes are on the field
export const EYES = {walk: [276, 60], bristle: [266, 76], sit: [[154.5, 47], [185.5, 47]]};
const smooth = t => t * t * (3 - 2 * t);

const dot = (q, x, y, rx, ry = rx, turn = 0) => { q.beginPath(); q.ellipse(x, y, Math.max(0, rx), Math.max(0, ry), turn, 0, 7); q.fill(); };
// a tapering limb through several points
function limb(q, points, widths) {
  points.slice(1).forEach((b, i) => {
    const a = points[i], r = widths[i] / 2, s = widths[i + 1] / 2, d = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1;
    const nx = (a[1] - b[1]) / d, ny = (b[0] - a[0]) / d;
    dot(q, ...a, r); dot(q, ...b, s);
    q.beginPath(); q.moveTo(a[0] + nx * r, a[1] + ny * r); q.lineTo(b[0] + nx * s, b[1] + ny * s);
    q.lineTo(b[0] - nx * s, b[1] - ny * s); q.lineTo(a[0] - nx * r, a[1] - ny * r); q.fill();
  });
}
function joint(a, b, first, second, side) {
  const dx = b[0] - a[0], dy = b[1] - a[1], d = Math.min(Math.hypot(dx, dy), first + second - .5);
  const turn = Math.atan2(dy, dx) + side * Math.acos(clamp((first * first + d * d - second * second) / (2 * first * d), -1, 1));
  return [a[0] + Math.cos(turn) * first, a[1] + Math.sin(turn) * first];
}
function step(phase) { // the paw stands for 62% of a step, then swings
  const p = ((phase % 1) + 1) % 1;
  if (p < .62) return [mix(25, -25, p / .62), 0, 0];
  const t = (p - .62) / .38, up = Math.sin(t * Math.PI);
  return [mix(-25, 25, smooth(t)), -up * 13, up];
}
// One eye. look is [x, y], each -1..1; the pupil travels inside the eye and never leaves it.
function eye(q, x, y, rx, ry, look, open, turn = 0) {
  if (open < .12) { q.strokeStyle = EYE; q.lineWidth = ry * .28; q.lineCap = 'round'; q.beginPath(); q.moveTo(x - rx * .8, y); q.quadraticCurveTo(x, y + ry * .4, x + rx * .8, y); q.stroke(); return; }
  q.save(); q.fillStyle = EYE; q.beginPath(); q.ellipse(x, y, rx, ry * open, turn, 0, 7); q.fill(); q.clip();
  q.fillStyle = INK; dot(q, x + look[0] * rx * .62, y + look[1] * ry * .5, rx * .25, ry * .66); q.restore();
}

export function walk(q, phase, look = [.4, 0], open = 1) {
  const y = Math.sin(phase * 12.566) * 1.6, sway = Math.sin(phase * 6.283) * 9, nod = Math.sin(phase * 12.566 + 1) * 1.8;
  const hind = p => { const [dx, dy, up] = step(p), paw = [92 + dx, 187 + dy], hock = [paw[0] - 11 - up * 5, paw[1] - 27 + up * 4], hip = [94, 100 + y];
    limb(q, [hip, joint(hip, hock, 40, 36, -1), hock, paw, [paw[0] + 9, paw[1] - 1]], [46, 27, 11, 10, 8]); };
  const fore = p => { const [dx, dy, up] = step(p), paw = [214 + dx, 187 + dy], wrist = [paw[0] - 3 - up * 9, paw[1] - 17 + up * 3], top = [212, 102 + y];
    limb(q, [top, joint(top, wrist, 34, 40, 1), wrist, paw, [paw[0] + 8, paw[1] - 1]], [34, 19, 11, 10, 8]); };
  q.fillStyle = q.strokeStyle = INK; q.lineCap = 'round';
  hind(phase + .5); fore(phase + .75);
  q.lineWidth = 12; q.beginPath(); q.moveTo(78, 84 + y); q.bezierCurveTo(38, 74 + y, 42, 30 + sway * .3, 14 + sway * .6, 22 + sway); q.stroke();
  q.lineWidth = 9; q.beginPath(); q.moveTo(20 + sway * .6, 26 + sway); q.quadraticCurveTo(6 + sway * .5, 10 + sway, sway, 16 + sway); q.stroke();
  q.beginPath(); q.moveTo(72, 90 + y); q.bezierCurveTo(80, 66 + y, 112, 72 + y, 140, 77 + y); q.bezierCurveTo(168, 81 + y, 184, 62 + y, 208, 66 + y);
  q.bezierCurveTo(222, 66 + y, 236, 58 + nod, 248, 50 + nod); q.lineTo(272, 84 + nod); q.bezierCurveTo(254, 92 + y, 240, 116 + y, 222, 124 + y);
  q.bezierCurveTo(186, 132 + y, 140, 128 + y, 112, 122 + y); q.bezierCurveTo(84, 124 + y, 66, 112 + y, 72, 90 + y); q.fill();
  dot(q, 266, 62 + nod, 25, 21, .12); dot(q, 284, 70 + nod, 14, 11, .15);
  q.beginPath(); q.moveTo(245, 52 + nod); q.lineTo(247, 24 + nod); q.quadraticCurveTo(262, 32 + nod, 266, 46 + nod); q.fill();
  q.beginPath(); q.moveTo(264, 46 + nod); q.lineTo(274, 22 + nod); q.quadraticCurveTo(284, 34 + nod, 284, 52 + nod); q.fill();
  hind(phase); fore(phase + .25);
  eye(q, ...EYES.walk, 8, 6.6, look, open, .12);
}

// sitting, face to face with the visitor
export function sit(q, time, looks = [[0, 0], [0, 0]], open = 1, paper = GREEN) {
  const tail = Math.sin(time * 1.6) * 9, breath = Math.sin(time * 2) * .8;
  q.fillStyle = q.strokeStyle = INK; q.lineCap = 'round';
  q.lineWidth = 14; q.beginPath(); q.moveTo(214, 181); q.bezierCurveTo(262, 192, 290, 172, 284, 138 + tail * .4); q.bezierCurveTo(281, 120, 268 + tail, 116, 262 + tail, 104); q.stroke();
  q.beginPath(); q.moveTo(142, 62 + breath); q.bezierCurveTo(136, 96, 96, 124, 104, 176); q.quadraticCurveTo(107, 190, 124, 190); q.lineTo(216, 190); q.quadraticCurveTo(233, 190, 236, 176); q.bezierCurveTo(244, 124, 204, 96, 198, 62 + breath); q.fill();
  dot(q, 170, 48 + breath, 38, 31);
  for (const side of [-1, 1]) { const x = v => 170 + side * v; q.beginPath(); q.moveTo(x(37), 44 + breath); q.quadraticCurveTo(x(42), 14 + breath, x(35), -8 + breath); q.quadraticCurveTo(x(17), 2 + breath, x(8), 22 + breath); q.fill(); }
  q.strokeStyle = paper; q.lineWidth = 2.4; q.beginPath(); q.moveTo(170, 142); q.lineTo(170, 186); q.moveTo(142, 178); q.quadraticCurveTo(140, 184, 140, 188); q.moveTo(198, 178); q.quadraticCurveTo(200, 184, 200, 188); q.stroke();
  eyes(q, 170, EYES.sit[0][1], 15.5, 9.8, looks, open);
}
// a pair of eyes; each one gets its own look, so a near pointer makes them meet
export function eyes(q, x, y, apart, r, looks, open) {
  eye(q, x - apart, y, r, r * .92, looks[0], open, -.16); eye(q, x + apart, y, r, r * .92, looks[1], open, .16);
}

// frightened: the more alarm (0..1), the higher the back and the fur
export function bristle(q, time, alarm, look = [.4, 0], open = 1) {
  const top = mix(66, 6, alarm), fur = mix(1, 21, alarm), shake = alarm * Math.sin(time * 38) * 1.1;
  const along = (p, t) => [0, 1].map(k => (1 - t) ** 3 * p[0][k] + 3 * (1 - t) ** 2 * t * p[1][k] + 3 * (1 - t) * t * t * p[2][k] + t ** 3 * p[3][k]);
  const hair = (path, n, size) => { for (let i = 0; i <= n; i++) {
    const t = i / n, a = along(path, Math.max(0, t - .02)), b = along(path, Math.min(1, t + .02)), d = Math.hypot(b[0] - a[0], b[1] - a[1]) || 1, ux = (b[0] - a[0]) / d, uy = (b[1] - a[1]) / d, [x, y] = along(path, t);
    const long = size * (.65 + .35 * Math.sin(i * 7.3)) * Math.min(1, 6 * t + .3, 6 * (1 - t) + .3), w = 5;
    q.beginPath(); q.moveTo(x - ux * w - uy * 3, y - uy * w + ux * 3); q.lineTo(x + uy * long - ux * long * .35, y - ux * long - uy * long * .35); q.lineTo(x + ux * w - uy * 3, y + uy * w + ux * 3); q.fill(); } };
  q.save(); q.translate(shake, 0); q.fillStyle = q.strokeStyle = INK; q.lineCap = 'round';
  const lean = mix(0, 14, alarm);
  limb(q, [[104, 104], [98, 146], [90 + lean, 186], [101 + lean, 187]], [44, 20, 11, 9]); limb(q, [[118, 108], [116, 148], [110 + lean, 186], [121 + lean, 187]], [40, 19, 11, 9]);
  limb(q, [[204, 104], [207, 146], [204 - lean, 186], [214 - lean, 187]], [32, 17, 11, 9]); limb(q, [[216, 104], [224, 146], [224 - lean, 186], [235 - lean, 187]], [32, 17, 11, 9]);
  const back = [[84, 104], [96, top], [186, top - 6], [228, 84]];
  q.beginPath(); q.moveTo(...back[0]); q.bezierCurveTo(...back[1], ...back[2], ...back[3]); q.quadraticCurveTo(238, 116, 212, 124); q.bezierCurveTo(184, mix(130, 98, alarm), 140, mix(130, 98, alarm), 112, 126); q.quadraticCurveTo(80, 128, 84, 104); q.fill();
  hair(back, 26, fur);
  const tail = [[90, 98], [mix(40, 62, alarm), 84], [mix(48, 66, alarm), 40], [mix(22, 60, alarm), mix(34, -6, alarm)]];
  q.lineWidth = mix(12, 17, alarm); q.beginPath(); q.moveTo(...tail[0]); q.bezierCurveTo(...tail[1], ...tail[2], ...tail[3]); q.stroke();
  hair(tail, 14, fur * .95); hair([...tail].reverse(), 14, fur * .95);
  limb(q, [[214, 92], [246, 82]], [48, 34]); dot(q, 256, 78, 25, 21, .1); dot(q, 274, 86, 14, 11, .15);
  const ear = mix(0, 14, alarm);
  q.beginPath(); q.moveTo(235, 68); q.lineTo(236 - ear, 40 + ear * .7); q.quadraticCurveTo(250, 48, 256, 62); q.fill(); q.beginPath(); q.moveTo(254, 62); q.lineTo(264 - ear, 38 + ear * .7); q.quadraticCurveTo(274, 50, 274, 68); q.fill();
  eye(q, ...EYES.bristle, 8, 6.6, look, open, .1); q.restore();
}

// One canvas that remembers its size. `frame(g, w, h, dt, time)` draws in CSS pixels.
export function scene(canvas, frame) {
  const g = canvas.getContext('2d'), self = {w: 0, h: 0, dpr: 1, seen: false, time: 0,
    fit() { const box = canvas.getBoundingClientRect(); self.w = box.width; self.h = box.height; self.dpr = Math.min(devicePixelRatio || 1, 2); canvas.width = Math.round(self.w * self.dpr); canvas.height = Math.round(self.h * self.dpr); self.draw(0); },
    draw(dt) { if (!self.w) return; self.time += dt; g.setTransform(self.dpr, 0, 0, self.dpr, 0, 0); g.globalAlpha = 1; g.clearRect(0, 0, self.w, self.h); frame(g, self.w, self.h, dt, self.time); }};
  return self;
}
// Draws one pose once and returns a painter of its seven bands.
export function sprite() {
  const canvas = document.createElement('canvas'), q = canvas.getContext('2d'); let k = 1, scale = 1;
  return {
    pose(size, dpr, draw) {
      scale = size; k = size * dpr; const w = Math.ceil(FIELD.w * k), h = Math.ceil(FIELD.h * k);
      if (canvas.width !== w || canvas.height !== h) { canvas.width = w; canvas.height = h; }
      q.setTransform(1, 0, 0, 1, 0, 0); q.clearRect(0, 0, w, h); q.setTransform(k, 0, 0, k, FIELD.x * k, FIELD.y * k); draw(q);
    },
    // x and floor in CSS pixels; shift moves a band sideways, alpha may differ per band
    slices(g, x, floor, shift, alpha = 1) {
      const dpr = k / scale, top = Math.round((floor - (190 + FIELD.y) * scale) * dpr) / dpr;
      for (let i = 0; i < 7; i++) {
        const a = Math.round(i * BAND * k), b = Math.min(canvas.height, Math.round((i + 1) * BAND * k));
        g.globalAlpha = Array.isArray(alpha) ? alpha[i] : alpha;
        g.drawImage(canvas, 0, a, canvas.width, b - a, Math.round((x - FIELD.x * scale + (shift?.[i] || 0)) * dpr) / dpr, top + a / dpr, canvas.width / dpr, (b - a) / dpr);
      }
      g.globalAlpha = 1;
    },
  };
}
export const bandY = (floor, scale, i) => floor - (190 + FIELD.y) * scale + (i + .5) * BAND * scale;
