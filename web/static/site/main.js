import {site, num, load, isLate, dayDate, dayName, dayFrom, today, clock, nowMinutes} from './data.js';
import {swarm, setCount, reshuffle, word, picture, fit, small} from './swarm.js';
import {dayLanes, trial} from './views.js';
import {Q, HOME, match, dayText, daySheet} from './answers.js';
import {analytics} from './analytics.js';

const $ = id => document.getElementById(id), value = x => typeof x === 'function' ? x() : x;
let key = '', day = 0, note = '', asked = '', ready = false, visit = 0, steps = 0;

function openSheet(title, content) {
  const heading = document.createElement('h2'); heading.textContent = title;
  $('sheetBody').replaceChildren(heading);
  if (typeof content === 'string') $('sheetBody').insertAdjacentHTML('beforeend', content); else $('sheetBody').append(...content);
  $('sheet').showModal(); $('sheet').scrollTop = 0;
}
function button(text, act, quiet) {
  const b = document.createElement('button');
  b.type = 'button'; b.textContent = text; b.className = quiet ? 'quiet' : ''; b.onclick = act;
  return b;
}
async function act(run) { // a button of the answer: do it, then say what changed
  const from = visit; let said = '';
  document.body.classList.add('busy');
  try { said = await run() || ''; } catch (error) { said = `That did not work. ${error.message}`; }
  document.body.classList.remove('busy');
  if (from !== visit) return;
  note = said; render(Q[key].draw ? 'quick' : 'words', true);
}
function actsOf(a) {
  const list = (value(a.acts) || []).map(([text, run, quiet]) => button(text, () => act(run), quiet));
  if (a.day) {
    const earlier = button('Earlier', () => go(dayName(day - 1)), true), later = button('Later', () => go(dayName(day + 1)), true);
    earlier.disabled = day <= 0; later.disabled = day >= today();
    list.push(earlier, ...(site.byDay[day].length ? [button('In order', () => openSheet(dayDate(day), daySheet(day)))] : []), later);
  }
  const sheet = value(a.sheet);
  if (sheet) list.push(button(sheet[0], () => openSheet(sheet[1], value(sheet[2]))));
  return list;
}
const questionOf = a => a.day ? day === today() ? a.q : `What about ${dayDate(day)}?` : key === 'noidea' && asked || a.q;

// how: 'new' flies the dots in, 'quick' moves them in place, 'words' leaves the picture
function render(how, keepFocus) {
  const a = Q[key], q = questionOf(a), index = [...$('acts').children].indexOf(document.activeElement), acts = actsOf(a);
  document.title = key === HOME ? 'Matrix Watcher: are the worlds connected?' : `${q} Matrix Watcher`;
  $('question').textContent = q;
  $('text').textContent = note || (a.day ? dayText(day) : value(a.text)).replace(/ +/g, ' ').trim();
  $('count').textContent = isLate() ? `Last update ${dayDate(today())}, ${clock(nowMinutes())} UTC` : a.summer ? `${num(trial.count())} dots of summer, each one real` : `${num(site.readings.length)} dots, each a real reading`;
  document.body.classList.toggle('late', isLate());
  $('acts').replaceChildren(...acts);
  if (keepFocus && index >= 0) (acts[index] || acts[0])?.focus();
  $('next').replaceChildren(...a.next.slice(0, small() && acts.length > 1 ? 2 : 3).map(name => button(Q[name].q, () => go(name))));
  $('consent').hidden = !(steps > 1 && analytics.shouldAsk && key !== 'track');
  $('tip').hidden = true;
  if (how === 'words' && !a.word) return;
  const quick = how !== 'new';
  if (a.fresh && !quick) reshuffle();
  if (a.day) dayLanes(day, quick); else if (a.draw) a.draw(quick); else if (a.picture) picture(a.picture, a.tone, quick);
  else {
    const [wide, tall] = value(a.word), text = small() && tall || wide;
    if (how !== 'words' || $('spoken').dataset.word !== text) word(text, quick);
    $('spoken').dataset.word = text; $('spoken').textContent = `Answer: ${wide}`;
  }
}
function go(name) { if (location.hash === `#${name}`) route(); else location.hash = name; }
async function route() {
  const name = decodeURIComponent(location.hash.slice(1)), now = ++visit;
  steps++; note = '';
  if (/^\d{4}-\d\d-\d\d$/.test(name) && dayFrom(name) >= 0 && dayFrom(name) <= today()) { key = 'today'; day = dayFrom(name); }
  else { key = Object.hasOwn(Q, name) ? name : HOME; if (key === 'today') day = today(); }
  if ($('sheet').open) $('sheet').close();
  $('spoken').textContent = ''; $('spoken').dataset.word = '';
  const a = Q[key];
  if (a.before) try { await a.before(); } catch { if (a.draw) { if (now !== visit) return; key = 'connected'; note = 'This answer did not load. Please try again in a moment.'; } }
  if (now !== visit) return;
  const moved = steps > 1 && (document.activeElement === document.body || $('panel').contains(document.activeElement) || !document.activeElement);
  render('new');
  if (moved) $('question').focus({preventScroll: true});
}

$('close').onclick = () => $('sheet').close();
$('sheet').onclick = event => { if (event.target === $('sheet')) $('sheet').close(); };
$('all').onclick = () => openSheet('What you can ask', Object.entries(Q).filter(([, a]) => !a.hidden).map(([name, a]) => { const b = button(a.q, () => { $('sheet').close(); go(name); }); b.className = 'q'; return b; }));
$('ask').onsubmit = event => {
  event.preventDefault();
  const said = $('own').value.trim();
  if (!said || !ready) return $('own').focus();
  asked = said.length < 90 ? said : `${said.slice(0, 88)}…`;
  $('own').value = ''; $('own').blur(); go(match(said));
};
for (const [id, choice] of [['yes', 'yes'], ['no', 'no']]) $(id).onclick = () => { analytics.decide(choice); $('consent').hidden = true; refit(); };

// what a dot says when touched
const touched = () => swarm.pick && swarm.near >= 0 ? swarm.pick(swarm.near) : null;
swarm.onhover = () => {
  const tip = $('tip'), said = touched();
  document.body.style.cursor = said?.open ? 'pointer' : '';
  tip.hidden = !said; if (!said) return;
  if (tip.textContent !== said.say) tip.textContent = said.say;
  const [x, y] = swarm.at(swarm.near), w = tip.offsetWidth, h = tip.offsetHeight;
  tip.style.transform = `translate(${Math.max(8, Math.min(innerWidth - w - 8, x - w / 2))}px,${y - h - 14 < 8 ? y + 16 : y - h - 14}px)`;
};
let lastTouched = null;
addEventListener('click', event => {
  if (event.target.closest('header,#panel>*,dialog,button')) return;
  const said = touched(); if (!said?.open) return;
  if (matchMedia('(hover:none)').matches && lastTouched !== said.say) { lastTouched = said.say; return; } // first tap tells, second opens
  go(said.open);
});

const refit = () => { fit(); if (ready) render('quick', true); };
let timer; addEventListener('resize', () => { clearTimeout(timer); timer = setTimeout(refit, 150); });
addEventListener('hashchange', () => { if (ready) route(); });

async function start() {
  $('retry').hidden = true;
  try { await load(); await document.fonts?.load('900 100px Onest', 'NOT SO FAR 0123456789×').catch(() => {}); }
  catch { $('text').textContent = 'The readings did not arrive. The site may be restarting.'; $('retry').hidden = false; return; }
  setCount(site.readings.length); ready = true; route();
}
async function refresh() {
  if (document.hidden || !ready) return;
  const wasToday = day === today(), before = site.start;
  try { if (!await load()) return; } catch { $('count').textContent = isLate() ? 'New readings are not arriving' : $('count').textContent; return; }
  setCount(site.readings.length);
  if (key === 'today') day = wasToday ? today() : Math.max(0, day - Math.round((site.start - before) / 86400));
  if (!Q[key].summer && !note) render('quick', true);
}
$('retry').onclick = start;
setInterval(refresh, 60000);
document.addEventListener('visibilitychange', refresh);
if ('serviceWorker' in navigator) navigator.serviceWorker.register('/sw.js').catch(() => {});
start();
