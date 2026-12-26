import {WORLDS, site, num, many, esc, clock, dateOf, dayDate, today, nowMinutes, holesOf, saying, capital, moments, load, isLate, loadSummer, loadReport, describe, months} from './data.js';
import {calm, walking, slipping, guess, boxed, bristling, seated, logo} from './scenes.js';
import {push} from './push.js';
import {analytics} from './analytics.js';

const $ = id => document.getElementById(id), put = (id, text) => { if ($(id).textContent !== text) $(id).textContent = text; };
const list = words => words.length < 2 ? words.join('') : `${words.slice(0, -1).join(', ')} and ${words.at(-1)}`;
const the = world => ['the Sun', 'the Earth', 'the weather', 'quantum noise', 'the markets', 'the blockchain', 'people'][world];
const COUNT = ['Zero', 'One', 'Two', 'Three', 'Four', 'Five', 'Six', 'Seven', 'Eight'];

/* ---------- the headline is cut into the same seven slices as the cat ---------- */
const cuts = Array.from({length: 7}, (_, i) => { const s = document.createElement('span'); s.dataset.text = 'Déjà vu?'; s.style.clipPath = `inset(${i ? i * 100 / 7 : -20}% -60% ${i < 6 ? 100 - (i + 1) * 100 / 7 - 1 : -20}% -60%)`; return s; });
$('cut').append(...cuts); $('cut').classList.add('is-cut');

let told = '';
const hero = walking($('walk'), ({at, sits, moment, kick, slipped}) => {
  const em = parseFloat(getComputedStyle($('cut')).fontSize);
  cuts.forEach((s, i) => { s.style.transform = Math.abs(kick[i]) > .01 ? `translateX(${(kick[i] * em * .13).toFixed(1)}px)` : ''; });
  const [big, more] = moment ? ['She walked past twice', `${dayDate(Math.floor(moment.at / 1440))}, ${clock(moment.at % 1440)} UTC. ${capital(list(moment.worlds.map(the)))} slipped within 15 minutes. Glitch or chance?`]
    : sits ? isLate() ? [`${clock(at % 1440)} UTC`, `Last update on ${dayDate(today())}. New readings are late.`] : ['She is watching', `${clock(nowMinutes())} UTC, right now. ${site.byDay[today()].length ? `${many(site.byDay[today()].length, 'unusual signal')} since midnight.` : 'Nothing unusual since midnight.'}`]
    : [clock(at % 1440), `${dayDate(Math.floor(at / 1440))}, UTC. ${slipped ? `${capital(the(slipped[1]))} slipped: ${saying(slipped)}.` : 'All seven worlds are calm.'}`];
  if (told === big + more) return; told = big + more; $('now').children[0].textContent = big; $('now').children[1].textContent = more;
});
$('glitch').onclick = () => hero.toGlitch(); $('live').onclick = () => hero.now();
let drag = false; const scrub = e => hero.seek(e.offsetX / $('walk').clientWidth);
$('walk').onpointerdown = e => { if (e.offsetY > $('walk').clientHeight * .6) { drag = true; $('walk').setPointerCapture(e.pointerId); scrub(e); } };
$('walk').onpointermove = e => { if (drag) scrub(e); }; $('walk').onpointerup = $('walk').onpointercancel = () => { drag = false; };

/* ---------- glitches ---------- */
const slip = slipping($('slip')); let shown = 0, summer = null, rare = -1;
function tellMoment(m, start, keys) {
  slip.show(m);
  put('momentWhen', `${dateOf(start + m.from * 60)}, ${clock(m.from % 1440)} UTC`);
  const alike = summer?.moments.filter(x => x.kinds >= m.kinds).length;
  put('momentRare', `${COUNT[m.kinds]} worlds at once. ${!summer ? '' : alike ? `In the summer of 2026 that happened every ${num(summer.days / alike, alike > 20 ? 1 : 0)} days on average.` : 'In the summer of 2026 that never happened.'} Nobody has explained this one, and it may well be chance.`.replace('  ', ' '));
  $('clues').innerHTML = WORLDS.map((name, w) => { const own = m.events.filter(e => e[1] === w), e = own[0];
    return e ? `<li><b>${name}<time>${clock(e[0] % 1440)}</time></b><span>${esc(capital(saying(e, keys)))}${own.length > 1 ? `, and ${own.length - 1} more` : ''}</span></li>` : `<li class="calm"><b>${name}</b><span>Nothing unusual</span></li>`; }).join('');
}
function showMoment(i) {
  if (!site.moments.length) { $('older').disabled = $('newer').disabled = true; return put('momentWhen', 'No glitch has been recorded yet'); }
  shown = Math.max(0, Math.min(site.moments.length - 1, i)); $('older').disabled = shown === 0; $('newer').disabled = shown === site.moments.length - 1;
  tellMoment(site.moments[shown], site.start, site.keys);
}
$('older').onclick = () => showMoment(rare >= 0 ? (rare = -1, shown) : shown - 1); $('newer').onclick = () => { rare = -1; showMoment(shown + 1); };
$('rarest').onclick = () => {
  const all = [...(summer?.moments || []).map(m => [m, summer.start, summer.keys]), ...site.moments.map(m => [m, site.start, site.keys])], most = all.filter(([m]) => m.kinds > 3).reverse();
  if (!most.length) return; rare = (rare + 1) % most.length; $('older').disabled = false; tellMoment(...most[rare]);
};

/* ---------- the test: one real summer among eight shuffled ones ---------- */
let blocks, cats = [], right = 0, tries = 0;
function shuffled() { // each world moves by whole days inside its month: hours stay, links break
  const by = blocks.map(([, days]) => WORLDS.map(() => Math.floor(Math.random() * days)));
  return summer.readings.map(e => { const m = blocks.findLastIndex(([from]) => e[0] >= from * 1440), [from, days] = blocks[m]; return [from * 1440 + (e[0] - from * 1440 + by[m][e[1]] * 1440) % (days * 1440), e[1]]; }).sort((a, b) => a[0] - b[0]);
}
const shareOf = found => WORLDS.map((_, w) => found.filter(m => m.worlds.includes(w)).length / Math.max(1, found.length));
function deal() {
  const real = Math.floor(Math.random() * 9), found = Array.from({length: 9}, (_, i) => i === real ? summer.moments : moments(shuffled())), shares = found.map(shareOf);
  const usual = WORLDS.map((_, w) => shares.reduce((sum, s) => sum + s[w], 0) / 9);
  const buttons = found.map((f, i) => { const b = document.createElement('button'), c = document.createElement('canvas'), n = document.createElement('b');
    b.type = 'button'; b.ariaLabel = `Cat ${i + 1}: three worlds met ${f.length} times`; n.textContent = f.length; b.append(c, n); b.onclick = () => choose(i); return b; });
  $('cats').replaceChildren(...buttons);
  cats = buttons.map((b, i) => guess(b.firstChild, shares[i].map((v, w) => v - usual[w]))); cats.forEach(c => c.fit()); // redrawn while #real is on screen
  $('again').hidden = true; put('verdict', 'Pick the one you believe.');
  function choose(i) {
    tries++; if (i === real) right++;
    buttons.forEach((b, k) => { b.disabled = true; b.classList.toggle('fake', k !== real); b.classList.toggle('picked', k === i); }); cats.forEach((c, k) => { if (k !== real) c.sleep(); });
    const n = found[real].length, more = found.filter((f, k) => k !== real && f.length >= n).length;
    put('verdict', `${i === real ? 'Yes, that is the real summer.' : `No, that one was shuffled. The real summer had ${n}.`} ${more ? `${more === 1 ? 'One shuffled cat' : `${COUNT[more]} shuffled cats`} did just as well or better, with no connection at all.` : 'This time no shuffled cat reached it.'} You have found her ${right} out of ${tries}. Blind luck finds her once in nine.`);
    $('again').hidden = false;
  }
}
$('again').onclick = deal;

/* ---------- the box ---------- */
const collecting = () => !site.study.status || ['collecting_no_interim_test', 'stale', 'unavailable'].includes(site.study.status);
const opens = () => new Date((site.study.end || 1800662400) * 1000), left = () => Math.max(0, Math.ceil((opens() - Date.now()) / 864e5));
const crate = boxed($('crate'), () => ['DO NOT OPEN UNTIL', opens().toLocaleDateString('en-GB', {day: 'numeric', month: 'short', timeZone: 'UTC'}).toUpperCase()]);
$('crate').onclick = () => { crate.knock(); if (collecting() && left()) put('boxText', `Not yet. ${many(left(), 'day')} to go. If we looked early, we could fool ourselves, so we don’t look either.`); };
function tellBox() {
  const done = !collecting(), little = done && site.study.status.startsWith('insufficient');
  put('boxTitle', done ? 'The box is open' : 'The answer is in the box');
  put('boxText', little ? 'The 120 days are over, but the sources were silent too often for a fair answer. We say so instead of guessing.' : done ? 'The 120 days are over and the report is ready. People have to check it before anyone calls it an answer.'
    : `Do worlds slip together more often than chance allows? A 120-day experiment with rules fixed in advance decides. ${site.study.days ? `${num(site.study.days)} days are inside.` : ''} Nobody has looked, not even us. She may come out as a real link, or as pure chance.`.replace('  ', ' '));
}
const ASKS = [
  ['research', 'notify', 'notifySaid', 'Tell me when it opens', 'You will hear from us when it opens.', 'when it opens'],
  ['observations', 'tell', 'tellSaid', 'Tell me next time', 'You will hear from us when three worlds slip together again.', 'when it happens again']];
function tellNotify(said = '', where = '') {
  const make = (text, run, quiet, at) => { const b = document.createElement('button'); b.type = 'button'; b.textContent = text; b.className = quiet ? 'line' : ''; b.onclick = async () => { b.disabled = true; let word; try { word = await run(); } catch (e) { word = `That did not work. ${e.message}`; } tellNotify(word, at); }; return b; };
  for (const [topic, row, line, ask, yes, when] of ASKS) {
    const state = push.state(topic);
    $(row).replaceChildren(...(state === 'off' ? [make(ask, () => push.on(topic), false, row)] : state === 'on' ? [make('Send a test', () => push.test(), false, row), make('Turn off', () => push.off(topic), true, row)] : []));
    put(line, where === row && said || {on: yes, off: '', blocked: 'Notifications from this site are blocked in your browser.', iphone: `To hear ${when}, add this site to your Home Screen with the Share button.`, impossible: ''}[state]);
  }
}

/* ---------- predictions ---------- */
const fur = bristling($('fur')), percent = p => p < .001 ? '<0.1%' : p > .999 ? '>99.9%' : `${num(p * 100, p < .01 ? 1 : 0)}%`;
function tellStorm() {
  const f = site.forecast;
  put('stormBig', f ? percent(f.storm) : 'No idea');
  put('stormText', f ? `${f.kp >= 5 ? 'A magnetic storm is under way, and this is the chance that it goes on in the next 6 hours.' : 'This is the chance of a magnetic storm in the next 6 hours.'} The harder the Sun shakes Earth’s magnetic field, the more her fur stands up. The field is at Kp ${f.kp == null ? 'unknown' : num(f.kp, 1)} now, we expect a peak of ${num(f.peak, 1)}, and a storm starts at 5.` : 'The forecast is out of date right now, so we don’t show it. It usually comes back within minutes.');
  put('stormScore', f?.scored ? `${num(f.scored)} forecasts have already met reality. The peak was off by ${num(f.error, 2)} Kp on average.` : '');
}
async function tellCalls() {
  const p = await loadReport('predictions'); if (!Array.isArray(p?.open)) return;
  const row = c => `<li><span>${esc(c.text)}</span><b>${percent(c.chance)}</b><span>${c.void ? 'Not scored, data missing' : c.outcome == null ? `Known by ${clock(c.until / 60 % 1440)} UTC` : c.outcome ? 'Came true' : 'We missed'}</span></li>`;
  const kinds = {storm: 'Magnetic storms', aftershock: 'Aftershocks', btc: 'Bitcoin'}, scores = Object.entries(p.score || {}).filter(([kind, s]) => kinds[kind] && s?.checked);
  const state = c => ({waiting: `Opens on ${dateOf(c.starts)}`, open: `${num(c.came_true || 0)} of ${num(c.seen || 0)} came true, chance gives ${num(c.expected || 0, 1)}`, cleared: 'Cleared, it was chance', needs_replication: 'Still odd, needs a repeat'})[c.status] || '';
  const part = (title, note, rows) => rows.length ? `<h3>${title}</h3>${note ? `<p class="lead">${note}</p>` : ''}<ul>${rows.join('')}</ul>` : '';
  $('calls').innerHTML = (p.unchanged === false ? '<p class="lead">Warning: the chain of fingerprints is broken, so do not trust this list until we explain why.</p>' : '')
    + part('Said before it happens', 'Each prediction carries the fingerprint of the one before it, so nobody can quietly change it later.', p.open.map(row))
    + part('How it turned out', '', (p.closed || []).slice(0, 8).map(row))
    + part('Better than a plain rule?', 'Most calls are the calm option, so a high score alone proves nothing.', scores.map(([kind, s]) => `<li><span>${kinds[kind]}</span><b>${num(s.hits)} of ${num(s.checked)}</b><span>${s.naive_hits == null ? '' : `Plain rule: ${num(s.naive_hits)}`}</span></li>`))
    + part('Suspects', 'Links that looked odd in the summer of 2026. A suspect is not guilty. Each one gets a public trial.', (p.cases || []).map(c => `<li class="case"><span>${esc(c.title)}</span><b>${state(c)}</b></li>`));
  $('calls').hidden = !$('calls').innerHTML;
}
async function tellOddest() {
  const m = await loadReport('moments'), e = m?.most_unusual_today?.[0]; $('oddest').hidden = !e; if (!e) return;
  put('oddest', `The oddest signal of the last 24 hours: ${describe(e.parameter, e.value, e.place)}. It is the most unusual of its kind in ${many(Math.floor(e.most_unusual_in_days), 'day')}.`);
}
function tellFindings() {
  $('found').hidden = !site.findings.length;
  $('findings').innerHTML = site.findings.map(f => `<h3>${esc(f.title)}</h3><p>Someone else has repeated it independently. Read <a href="${esc(f.report_url)}">our report</a> and <a href="${esc(f.replication_url)}">the independent repeat</a>.</p>`).join('');
}

/* ---------- seven worlds ---------- */
const sitting = seated($('seated')), late = 'running late', quakes = () => site.byDay[today()].filter(e => site.keys[e[2]] === 'earthquake.max_magnitude').length;
const ABOUT = [
  [() => site.live.wind == null ? late : `wind ${num(site.live.wind)} km/s`, 'Solar wind, flares and the shaking of Earth’s magnetic field, measured by NOAA. They count as one world, because physics ties them together.'],
  [() => quakes() ? `${many(quakes(), 'quake')} today` : 'no big quake today', 'Every earthquake from magnitude 4.5, recorded by the US Geological Survey, and restless volcanoes.'],
  [() => 'New York', 'Sudden jumps of temperature and air pressure in New York, from the Open-Meteo model.'],
  [() => 'listening', 'A device that listens to the randomness of light. If the noise ever turns predictable, this slice moves.'],
  [() => site.live.btc == null ? late : `Bitcoin $${num(site.live.btc)}`, 'Bitcoin and Ether on Binance, when the price moves within an hour far more sharply than usual.'],
  [() => 'a block every 12 s', 'The heartbeat of Ethereum. This slice moves when the rhythm of blocks breaks.'],
  [() => site.live.edits == null ? late : `${num(site.live.edits, 1)} edits a second`, 'Wikipedia edits and four news feeds, when they suddenly become unusually many or few.']];
function buildWorlds() {
  $('list').replaceChildren(...WORLDS.map((name, i) => { const d = document.createElement('details'); d.name = 'world';
    d.innerHTML = `<summary>${name}<span></span></summary><p>${ABOUT[i][1]} <i></i></p>`; d.ontoggle = () => { if (d.open) sitting.pick(i); else if (![...$('list').children].some(x => x.open)) sitting.pick(-1); };
    d.onpointerenter = e => { if (e.pointerType === 'mouse') sitting.pick(i); }; return d; }));
  $('list').onpointerleave = () => sitting.pick([...$('list').children].findIndex(x => x.open));
}
function tellWorlds() {
  [...$('list').children].forEach((d, i) => { d.querySelector('span').textContent = ABOUT[i][0](); const holes = holesOf(i); d.querySelector('i').textContent = holes ? `She was blind here on ${many(holes, 'day')} of ${num(site.days)}: too little data.` : ''; });
}
function tellTrust() {
  const p = site.physics;
  put('trustBig', !p ? '' : p.detected ? `×${num(p.ratio, Math.abs(p.ratio - Math.round(p.ratio)) > .15 ? 1 : 0)}` : 'Not now');
  put('trustText', !p ? 'This check is being refreshed. Please come back a little later.' : p.detected ? `We gave her a link that physicists already know: solar wind shakes Earth’s magnetic field. She caught it. The two moved together ${num(p.observed)} times where chance gives ${num(p.null_mean)}. So if she stays calm about the other worlds, it means something.`
    : 'We gave her a link that physicists already know: solar wind shakes Earth’s magnetic field. At the moment she does not see it, so be careful with her other answers.');
}

/* ---------- run ---------- */
buildWorlds();
const scenes = [hero, slip, crate, fur, sitting], canvases = ['walk', 'slip', 'crate', 'fur', 'seated'].map($);
const seen = new IntersectionObserver(entries => { for (const e of entries) { const s = scenes[canvases.indexOf(e.target)]; s.seen = e.isIntersecting; if (s.seen) s.draw(0); } }, {rootMargin: '80px'});
canvases.forEach(c => seen.observe(c));
let testSeen = false; new IntersectionObserver(([e]) => { testSeen = e.isIntersecting; }).observe($('cats'));
const face = logo(document.querySelector('.brand svg'));
const draw = dt => { face.draw(dt); for (const s of scenes) if (s.seen) s.draw(dt); if (testSeen) for (const c of cats) c.draw(dt); };
const refit = () => { hero.under = document.querySelector('.hero .lead').getBoundingClientRect().bottom - $('top').getBoundingClientRect().top; scenes.forEach(s => s.fit()); cats.forEach(c => c.fit()); };
let timer; addEventListener('resize', () => { clearTimeout(timer); timer = setTimeout(refit, 120); });
// Parts above a linked place still grow while loading: go there again unless the visitor has moved.
let moved = false; for (const kind of ['wheel', 'touchstart', 'pointerdown', 'keydown']) addEventListener(kind, () => { moved = true; }, {once: true, passive: true});
let before = 0;
if (!calm) requestAnimationFrame(function loop(t) { const dt = Math.min(.05, (t - before) / 1000); before = t; if (!document.hidden) draw(dt); requestAnimationFrame(loop); });
else addEventListener('pointermove', () => draw(0), {passive: true}); // without animation only the eyes answer
function tellAll() { tellFindings(); tellBox(); tellStorm(); tellWorlds(); tellTrust(); }
async function start() {
  refit(); document.fonts?.ready.then(refit);
  try { await load(); } catch { $('now').children[0].textContent = 'She is asleep'; $('now').children[1].textContent = 'The readings did not arrive. We try again in a minute.'; return false; }
  tellAll(); showMoment(site.moments.length - 1); hero.toGlitch(); refit(); tellCalls(); tellOddest(); push.refresh().catch(() => {}).then(() => tellNotify());
  try { summer = await loadSummer(); const starts = [...new Set([0, ...months(summer.start, summer.days).map(([day]) => day)])]; blocks = starts.map((from, i) => [from, (starts[i + 1] ?? summer.days) - from]); deal(); showMoment(shown); if (!moved) $(location.hash.slice(1))?.scrollIntoView({behavior: 'instant'}); }
  catch { put('verdict', 'The summer did not load. Please try again later.'); }
  $('consent').hidden = !analytics.shouldAsk; return true;
}
for (const id of ['yes', 'no']) $(id).onclick = () => { analytics.decide(id); $('consent').hidden = true; };
let ready = start();
if ('serviceWorker' in navigator) navigator.serviceWorker.register('/sw.js').catch(() => {});
setInterval(async () => { if (document.hidden) return; if (!await ready) { ready = start(); return; } const last = shown === site.moments.length - 1 && rare < 0, n = site.moments.length; try { if (await load()) { tellAll(); tellCalls(); tellOddest(); if (last && site.moments.length !== n) showMoment(site.moments.length - 1); } } catch { /* the page keeps the last answer and says when it is late */ } }, 60000);
