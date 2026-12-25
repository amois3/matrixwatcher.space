// Every question the site can answer. Numbers come from the live data; when one
// is missing, the answer says so instead of showing an old number.
//   q      the question          word    [dots spell this, shape for a phone]
//   text   the spoken answer     draw    a drawing instead of a word
//   acts   buttons [text, action, quiet]   sheet  [button, title, html]
//   next   follow-up questions   keys    word beginnings for typed questions
import {WORLDS, site, num, many, esc, clock, dateOf, dayDate, today, nowMinutes, holesOf, totalOf, saying, capital, keyOf, marked} from './data.js';
import {calendar, columns, gaps, pairs, trial, trialView, prepareTrial, shuffle, restore} from './views.js';
import {push} from './push.js';
import {analytics} from './analytics.js';

const signal = p => p != null && p < .05;
const SOURCES = [['solar_wind', 'Solar wind', 'NOAA'], ['space_weather', 'Earth’s magnetic field', 'NOAA'], ['solar_activity', 'Solar flares and radiation', 'NOAA'], ['earthquake', 'Earthquakes from magnitude 4.5', 'USGS'], ['volcanic_activity', 'Volcanoes', 'Smithsonian Institution and USGS, weekly'], ['weather', 'Weather in New York', 'Open-Meteo, a model'], ['quantum_rng', 'Quantum noise', 'LFDR in Germany or ANU in Australia'], ['crypto', 'Bitcoin and Ether', 'Binance'], ['blockchain', 'Rhythm of blocks', 'public nodes'], ['wikipedia_edits', 'Wikipedia edits', 'Wikimedia'], ['news', 'News', 'four RSS feeds'], ['earth_tides', 'Earth tides', 'our own calculation, background only'], ['fireball', 'Fireballs', 'NASA CNEOS, background only'], ['ripe_atlas', 'Internet delays', 'RIPE Atlas, background only'], ['weather_grid', 'Weather in six cities', 'Open-Meteo, background only'], ['remote_stations', 'Six airports', 'METAR, background only']];
const ago = s => s < 90 ? `${num(s)} s ago` : s < 5400 ? `${Math.round(s / 60)} min ago` : s < 172800 ? `${Math.round(s / 3600)} h ago` : `${Math.round(s / 86400)} days ago`;
const sourceState = ([seconds, status] = []) => seconds == null ? 'no data' : status === 'stale' ? `silent, last ${ago(seconds)}` : ago(seconds);
const OPEN = '<p><a href="https://huggingface.co/datasets/amois3/matrix-watcher-multidomain">All the data, CC BY 4.0</a></p><p><a href="https://github.com/amois3/matrixwatcher.space">Source code</a></p><p><a href="https://moisejevs.com">moisejevs.com</a></p>';

/* ---------- one day ---------- */
export function dayText(day) {
  const events = site.byDay[day], worlds = new Set(events.map(e => e[1])).size;
  const count = events.length ? `${dayDate(day)}: ${many(events.length, 'unusual reading')} in ${many(worlds, 'world')}.` : `${dayDate(day)}: nothing unusual${day === today() ? ' so far' : ''}.`;
  const met = marked(events).some(Boolean) ? 'Lime dots show where three worlds met.' : events.length ? 'Three worlds never met at once.' : '';
  return `${count} ${met} ${day === today() ? `Shown up to ${clock(nowMinutes())} UTC.` : 'Time is UTC.'}`;
}
export function daySheet(day) {
  const rows = [];
  for (const e of site.byDay[day]) { // a long run of the same alarm is one line
    const same = rows.findLast(row => row.e[2] === e[2] && e[0] - row.end < 90 && keyOf(e) !== 'earthquake.max_magnitude');
    if (same) { same.more++; same.end = e[0]; } else rows.push({e, more: 0, end: e[0]});
  }
  return `<ul>${rows.map(({e, more}) => `<li><b>${esc(capital(saying(e)))}${more ? `, then ${more} more in a row` : ''}</b><time>${clock(e[0])}</time><small>${WORLDS[e[1]]}</small></li>`).join('')}</ul>`;
}

/* ---------- the shuffle ---------- */
function trialText() {
  const {runs, real, after} = trial;
  if (!runs.length) return `The real summer of 2026: three worlds met ${real} times, shown in lime. Shift each world by a random number of days and any link between them breaks. How many meetings will be left?`;
  const mean = runs.reduce((a, b) => a + b) / runs.length, more = runs.filter(n => n >= real).length;
  return `${after === null ? `The real summer: ${real}.` : `After the shuffle: ${after}. In real life: ${real}.`} ${runs.length < 20 ? `Try again, that was only ${many(runs.length, 'shuffle')}.`
    : `In ${num(runs.length)} shuffles chance gave ${num(mean, 1)} on average, and ${num(more)} of them reached the real number. ${more / runs.length > .05 ? 'It looks like chance.' : 'In your sample real life stands out.'}`}`;
}

/* ---------- pictures of the seven worlds, on a 150 x 100 field ---------- */
const PICTURES = [
  m => { m.beginPath(); m.arc(75, 50, 24, 0, 7); m.fill(); m.lineWidth = 7; for (let i = 0; i < 12; i++) { const a = i * Math.PI / 6; m.beginPath(); m.moveTo(75 + Math.cos(a) * 33, 50 + Math.sin(a) * 33); m.lineTo(75 + Math.cos(a) * 45, 50 + Math.sin(a) * 45); m.stroke(); } },
  m => { m.lineWidth = 7; m.stroke(new Path2D('M4 52h32l7-14 8 26 9-58 12 90 11-68 9 36 7-12h47')); },
  m => { m.fill(new Path2D('M46 62a19 19 0 0 1 2-38 28 28 0 0 1 52-3 21 21 0 0 1 8 41z')); m.lineWidth = 6; for (let i = 0; i < 4; i++) m.stroke(new Path2D(`M${54 + i * 15} 72l-7 20`)); },
  m => { m.lineWidth = 5; for (let i = 0; i < 3; i++) { m.beginPath(); m.ellipse(75, 50, 45, 16, i * Math.PI / 3, 0, 7); m.stroke(); } m.beginPath(); m.arc(75, 50, 9, 0, 7); m.fill(); },
  m => { for (const [x, y, h] of [[14, 50, 34], [36, 38, 36], [58, 46, 26], [80, 26, 34], [102, 32, 22], [124, 10, 34]]) { m.fillRect(x, y, 14, h); m.fillRect(x + 5, y - 9, 4, h + 20); } },
  m => { for (const x of [8, 58, 108]) { m.fillRect(x, 32, 36, 36); m.clearRect(x + 11, 43, 14, 14); } m.fillRect(44, 47, 14, 6); m.fillRect(94, 47, 14, 6); },
  m => { for (const [x, y, z] of [[36, 34, .8], [114, 34, .8], [75, 26, 1.1]]) { m.clearRect(x - 24 * z, y, 48 * z, 90); m.beginPath(); m.arc(x, y, 14 * z, 0, 7); m.fill(); m.beginPath(); m.arc(x, y + 44 * z, 23 * z, Math.PI, 0); m.lineTo(x + 23 * z, 96); m.lineTo(x - 23 * z, 96); m.fill(); } }];
const late = 'The latest reading is running late.';
const quakes = () => site.byDay[today()].filter(e => keyOf(e) === 'earthquake.max_magnitude').length;
const WORLD = [
  ['What is the Sun doing?', () => { const {wind, kp} = site.live; return `${wind == null ? late : `The solar wind blows at ${num(wind)} km/s right now.`} ${kp == null ? '' : `Earth’s magnetic field is ${kp >= 5 ? 'in a storm' : kp >= 4 ? 'unsettled' : 'calm'}: Kp ${num(kp, 1)}.`} NOAA measures the wind, the flares and the field.`; }, 'sun solar flare aurora wind'],
  ['What is the Earth doing?', () => `${quakes() ? `${capital(many(quakes(), 'earthquake'))} of magnitude 4.5 or more so far today.` : 'No earthquake of magnitude 4.5 or more so far today.'} The US Geological Survey records them, and the Smithsonian Institution follows the volcanoes.`, 'earth quake seism volcan ground'],
  ['What is the weather doing?', () => 'This world follows sudden changes of weather in New York, using the Open-Meteo model. Six more cities and six airports help us read the background.', 'weather rain temperat pressure climate atmos'],
  ['What is quantum noise doing?', () => 'A device listens to the randomness of light. If the noise ever becomes predictable, a dot lights up here.', 'quantum random noise photon light'],
  ['What are the markets doing?', () => { const {btc, eth} = site.live; return `${btc == null || eth == null ? late : `Bitcoin costs $${num(btc)}, Ether $${num(eth)}.`} A dot appears when the price moves within an hour far more sharply than usual for the week.`; }, 'market price crypto bitcoin btc ether trad money'],
  ['What is the blockchain doing?', () => 'Ethereum adds a new block every 12 seconds. A dot appears when the rhythm of blocks breaks.', 'blockchain block ethereum chain'],
  ['What are people doing?', () => { const {edits} = site.live; return `${edits == null ? late : `People edit Wikipedia ${num(edits, 1)} times a second.`} A dot appears when edits or news suddenly become unusually many or few.`; }, 'people human wikipedia news'],
];

/* ---------- the study ---------- */
const collecting = () => !site.study.status || ['collecting_no_interim_test', 'stale', 'unavailable'].includes(site.study.status);
const shortDate = seconds => new Date(seconds * 1000).toLocaleDateString('en-GB', {day: 'numeric', month: 'short', timeZone: 'UTC'}).toUpperCase();
function studyWord() {
  if (!collecting()) return site.study.status.startsWith('insufficient') ? ['TOO LITTLE DATA', 'TOO\nLITTLE\nDATA'] : ['IN REVIEW', 'IN\nREVIEW'];
  if (site.at >= site.study.end) return ['COUNTING'];
  const date = shortDate(site.study.end); return [date, date.replace(' ', '\n')];
}
function studyText() {
  if (!collecting()) return site.study.status.startsWith('insufficient') ? 'The 120 days are over, but the sources were silent too often for a fair test. We say that openly instead of guessing.'
    : 'The 120 days are over and the report is ready. People have to check it first, and even a strong result stays a guess until someone repeats it independently.';
  if (site.at >= site.study.end) return 'The 120 days are over. The report is being prepared.';
  return `${site.study.days ? `${site.study.days} of 120 days are done.` : 'The study lasts 120 days.'} We look at no interim result on purpose, so that we don’t fool ourselves. After ${dateOf(site.study.end, true)} an independent check still has to follow.`;
}

/* ---------- the storm forecast ---------- */
function stormWord() {
  const f = site.forecast; if (!f) return ['NO FORECAST', 'NO FORE\nCAST'];
  return f.kp >= 5 ? ['YES, NOW', 'YES,\nNOW'] : f.storm < .1 ? ['UNLIKELY', 'UN\nLIKELY'] : f.storm < .35 ? ['MAYBE'] : f.storm < .65 ? ['POSSIBLE', 'POSSI\nBLE'] : ['LIKELY'];
}
const percent = p => p < .001 ? 'under 0.1%' : p > .999 ? 'over 99.9%' : `${num(p * 100, p < .01 ? 1 : 0)}%`;
function stormText() {
  const f = site.forecast; if (!f) return 'The forecast is out of date right now, so we don’t show it. It usually comes back within minutes.';
  return `For the next 1 to 6 hours a storm has a chance of ${percent(f.storm)}, a noticeable disturbance ${percent(f.active)}. ${f.kp == null ? '' : `Kp is ${num(f.kp, 1)} now and `}${f.kp == null ? 'The' : 'the'} expected peak is ${num(f.peak, 1)}. A storm starts at 5.`;
}
function stormSheet() {
  const f = site.forecast, b = site.benchmark, open = !b.status || !b.status.startsWith('final');
  return `${f?.scored ? `<p>${num(f.scored)} forecasts have already been compared with what happened. On average the expected peak was ${num(f.error, 2)} Kp away from the real one.</p>` : '<p>There are no checked forecasts to show right now.</p>'}`
    + (open ? `<p>We don’t know yet whether it beats the official NOAA forecast. The two are being compared for 90 days${b.end ? `, until ${dateOf(b.end, true)}` : ''}.</p>` : '<p>The 90-day comparison with the official NOAA forecast is complete. The result is on the <a href="/research/">research page</a>.</p>')
    + '<p>This is an experiment. For decisions that matter, use the <a href="https://www.swpc.noaa.gov/">NOAA Space Weather Prediction Center</a>.</p>';
}

/* ---------- notifications ---------- */
const notifyText = () => ({
  on: `They are on in this browser. You hear from us when a study report is ready or a finding is confirmed${push.coincidences ? ', and also each time three worlds meet within 30 seconds' : ''}.`,
  off: 'Your browser sends one message when a study report is ready or a finding is confirmed. Nothing else, and no email address needed.',
  blocked: 'This browser blocks our notifications. You can allow them in its settings for this site.',
  iphone: 'On an iPhone or iPad, first add this site to the Home Screen with the Share button, then open it from there and ask again.',
  impossible: 'This browser can’t receive notifications. Another browser may.'}[push.state]);
const notifyActs = () => push.state === 'off' ? [['Turn on notifications', () => push.on()]] : push.state === 'on' ? [['Send a test', () => push.test()],
  [push.coincidences ? 'Without coincidences' : 'Coincidences too', () => push.on(!push.coincidences), true], ['Turn off', () => push.off(), true]] : [];

/* ---------- the questions ---------- */
export const HOME = 'connected';
export const Q = {
  connected: {q: 'Are the worlds connected?', word: () => site.findings.length === 1 ? ['ONE LINK', 'ONE\nLINK'] : site.findings.length ? [`${site.findings.length} LINKS`, `${site.findings.length}\nLINKS`] : ['NOT SO FAR', 'NOT\nSO FAR'],
    text: () => site.findings.length ? `${site.findings[0].title}. This finding has been repeated independently. Read the report and check it yourself.` : 'We watch seven worlds that should know nothing about each other, from the Sun to Bitcoin. No link between them has been proven.',
    sheet: () => site.findings.length && ['Read the report', 'Published findings', () => site.findings.map(f => `<h3>${esc(f.title)}</h3><p><a href="${esc(f.report_url)}">Our report</a></p><p><a href="${esc(f.replication_url)}">The independent repeat</a></p>`).join('')],
    next: ['times', 'worlds', 'today'], keys: 'connect link relat prove proof depend truth'},
  worlds: {q: 'Which worlds?', draw: columns, text: () => `The Sun, the Earth, weather, quantum noise, markets, the blockchain and people. Each dot is one unusual reading since ${dateOf(site.start)}. Tap a column.`, next: ['choice', 'sources', 'times'], keys: 'which world seven watch list'},
  times: {q: 'How often did they meet?', word: () => site.chance ? [num(site.chance.observed)] : ['COUNTING'],
    text: () => site.chance ? `That many times since ${dateOf(site.chance.since)}, three worlds behaved unusually within 15 minutes.` : 'The count is being refreshed. Please come back a little later.', next: ['chance', 'when', 'pairs'], keys: 'how-many often number count times coincid meet'},
  chance: {q: 'And by pure chance?', fresh: true, word: () => site.chance ? [num(site.chance.expected)] : ['COUNTING'],
    text: () => { const c = site.chance; if (!c) return 'The count is being refreshed. Please come back a little later.';
      const same = Math.round(c.expected) === c.observed, start = `${same ? `Also ${num(c.observed)}. ` : ''}Shuffle the days at random and you get ${num(c.expected, 1)} on average`;
      return signal(c.p) ? `${start}, while real life gave ${num(c.observed)}. That is an exploratory count, not a discovery. The study with rules fixed in advance decides.` : `${start}. ${same ? 'The dots changed places, the number stayed.' : `Real life gave ${num(c.observed)}, and a gap like that is normal for chance.`}`; },
    next: ['try', 'how', 'certain'], keys: 'chance luck random probab accident'},
  try: {q: 'Can I test it myself?', before: prepareTrial, draw: trialView, text: trialText, summer: true,
    acts: () => [['Shuffle', () => shuffle(1)], ['100 times', () => shuffle(100), true], ['Undo', restore, true]], next: ['how', 'trust', 'pairs'], keys: 'test myself shuffl try experiment play game check'},
  when: {q: 'When did it happen?', draw: calendar, text: () => `Days run from left to right, hours from top to bottom (UTC). Lime dots are moments when three worlds met. Tap any dot to open its day.`, next: ['today', 'unknown', 'certain'], keys: 'when-did when-happen history calendar past chart timeline'},
  today: {q: 'What about today?', day: true, next: ['when', 'storm', 'connected'], keys: 'today now current latest happening day'},
  pairs: {q: 'Which pairs did you check?', draw: pairs,
    text: () => { if (!site.pairs.length) return 'The table of pairs is being refreshed. Please come back a little later.'; const strong = site.pairs.filter(p => signal(p[4]));
      return `All ${site.pairs.length}. A cell holds one dot for each match. The lime circle shows what chance alone would fill. ${strong.length ? `${many(strong.length, 'pair')} stood out in this exploratory count: ${strong.map(p => `${WORLDS[p[0]]} and ${WORLDS[p[1]]}`).join(', ')}. It still needs a test on new data.` : `No pair stands out once we correct for making ${site.pairs.length} comparisons.`}`; },
    next: ['trust', 'try', 'worlds'], keys: 'pair two between matrix compar correl moon affect influenc caus'},
  trust: {q: 'Would you notice a link?', word: () => !site.physics ? ['COUNTING'] : site.physics.detected ? [`×${num(site.physics.ratio, Math.abs(site.physics.ratio - Math.round(site.physics.ratio)) > .15 ? 1 : 0)}`] : ['NOT NOW', 'NOT\nNOW'],
    text: () => { const p = site.physics; if (!p) return 'This check is being refreshed. Please come back a little later.'; return p.detected ? `Yes. Solar wind disturbs Earth’s magnetic field, as physicists have long known. Our check sees it too: ${num(p.observed)} matches where chance gives ${num(p.null_mean)}.` : 'We test the method on a link that physicists know well: solar wind disturbs Earth’s magnetic field. At the moment the check does not see it, so be careful with its other answers.'; },
    next: ['storm', 'unknown', 'how'], keys: 'trust notice believe reliab accura valid works sure'},
  storm: {q: 'Is a magnetic storm coming?', word: stormWord, text: stormText, sheet: ['How good is it?', 'How often the forecast is wrong', stormSheet], next: ['world-0', 'trust', 'today'], keys: 'storm magnet forecast predict aurora kp geomag northern'},
  certain: {q: 'When will you know?', word: studyWord, text: studyText, next: ['notify', 'how', 'simulation'], keys: 'when-will know result finish end deadline final certain'},
  notify: {q: 'Tell me when you know', word: () => ({on: ['WE WILL', 'WE\nWILL'], off: ['WITH PLEASURE', 'WITH\nPLEASURE'], blocked: ['BLOCKED'], iphone: ['ALMOST'], impossible: ['NOT HERE', 'NOT\nHERE']}[push.state]), text: notifyText, before: () => push.refresh(), acts: notifyActs, next: ['certain', 'today', 'connected'], keys: 'tell notif alert remind subscri email'},
  unknown: {q: 'What don’t you know?', draw: gaps,
    text: () => { if (!site.coverage.some(row => row.some(v => v != null))) return 'We are measuring right now which days had too little data. The gaps will show up here.';
      const most = WORLDS.map((name, i) => [holesOf(i), name]).sort((a, b) => b[0] - a[0])[0];
      return `${most[0] ? `Empty spots are days with too little data. ${most[1]} has the most: ${many(most[0], 'day')}.` : 'No day had too little data.'} We don’t paint over gaps, and we don’t count them as calm days.`; },
    next: ['sources', 'world-3', 'trust'], keys: 'unknown missing gap hole error fail empty'},
  sources: {q: 'Where is the data from?', word: () => [String(SOURCES.length)], text: 'From sixteen open sources, and you can check every one of them. Eleven make dots, five more help us read the background.',
    sheet: ['Show them all', 'Sixteen sources', () => `<p>Time since the last reading, as of ${clock(nowMinutes())} UTC.</p><ul>${SOURCES.map(([id, name, from]) => `<li><b>${name}</b><span>${sourceState(site.sources[id])}</span><small>${from}</small></li>`).join('')}</ul><p><a href="/data-sources/">More about the sources</a></p>${OPEN}`], next: ['unknown', 'who', 'worlds'], keys: 'where source data sensor api download origin'},
  how: {q: 'How do you count?', word: ['15 MINUTES', '15\nMIN'], text: 'If three worlds behave unusually within that time, it’s a coincidence. Then we shift the days of each world at random and see how many coincidences appear with no link at all.',
    sheet: ['In detail', 'How we count', '<h3>An unusual reading</h3><p>Each source is compared with its own recent past. A dot appears when a reading leaves its usual range by a lot. Earthquakes and storms have a fixed threshold.</p><h3>A coincidence</h3><p>Three different worlds within 15 minutes. Solar wind, flares and the magnetic field count as one world, because physics ties them together.</p><h3>Chance</h3><p>The days of each world are shifted at random within the month. The time of day and the bursts inside a day stay as they were, while any link between worlds breaks. What is left is the number of coincidences that appear on their own.</p><h3>Honesty</h3><p>The rules of the 120-day study were written down in advance and do not change. Even a good result stays a guess until someone repeats it independently.</p><p><a href="/methodology/">The full method</a></p>'],
    next: ['try', 'trust', 'unknown'], keys: 'how method rule statist formula calculat measure'},
  simulation: {q: 'Do we live in a simulation?', word: ['WE DON’T KNOW', 'WE\nDON’T\nKNOW'], text: 'And this data won’t prove it. Even a real link between the worlds would only mean that it deserves a closer look.', next: ['connected', 'why', 'certain'], keys: 'simulat matrix reality god live life'},
  why: {q: 'Why do this at all?', word: ['TO CHECK', 'TO\nCHECK'], text: 'People notice coincidences and believe them. We decided to count them honestly, with open data and rules written down in advance.', next: ['who', 'how', 'connected'], keys: 'why purpose reason goal sense point'},
  choice: {q: 'Why these seven?', word: ['STRANGERS', 'STRAN\nGERS'], text: 'Millions of kilometres or a completely different nature lie between them. If such worlds spoke together more often than chance allows, it would be hard to explain.', next: ['pairs', 'world-3', 'why'], keys: 'why-these choos choice chose select'},
  who: {q: 'Who makes this?', word: ['ALEKSEJS', 'ALEK\nSEJS'], text: 'Aleksejs Moisejevs. The code and the data are open, so anyone can count everything again.', sheet: ['Code and data', 'An open project', OPEN], next: ['why', 'sources', 'track'], keys: 'who author creator team contact aleksejs github code owner'},
  track: {q: 'Do you track me?', word: () => analytics.choice === 'yes' ? ['A LITTLE', 'A\nLITTLE'] : ['NOT UNASKED', 'NOT\nUNASKED'],
    text: () => analytics.choice === 'yes' ? 'You allowed Google Analytics to count your visits. You can stop it here.' : 'Google Analytics counts visits here only if you allow it. Your choice stays in this browser.',
    acts: () => analytics.choice === 'yes' ? [['Stop counting', () => analytics.decide('no')]] : [['Allow counting', () => analytics.decide('yes'), true]], next: ['who', 'sources', 'connected'], keys: 'track cookie privacy analytic gdpr'},
  noidea: {q: 'Good question', hidden: true, word: ['NO IDEA', 'NO\nIDEA'], text: 'Our data can’t answer that one. Here is what it can tell you.', next: ['connected', 'today', 'why'], keys: ''},
};
WORLD.forEach(([q, text, keys], i) => {
  Q[`world-${i}`] = {q, picture: PICTURES[i], tone: dot => site.readings[dot]?.[1] === i ? 1 : 0, keys, next: [`world-${(i + 1) % 7}`, 'worlds', 'pairs'], text() {
    const own = totalOf(i), holes = holesOf(i);
    return `${text()} ${own ? `The lime part is this world’s share: ${num(own)} of ${num(site.readings.length)}.` : 'No dot of this world has lit up yet.'} ${holes > 4 ? `On ${num(holes)} days there was too little data.` : ''}`; }};
});

// The question whose words fit best. "how-many" needs both words.
export function match(said) {
  const words = said.toLowerCase().replace(/[’']/g, '').split(/[^a-z0-9]+/).filter(Boolean), has = part => words.some(word => word.startsWith(part));
  const score = a => a.keys.split(' ').filter(Boolean).reduce((sum, key) => sum + (key.split('-').every(has) ? key.length : 0), 0);
  if (WORLD.filter(([, , keys]) => keys.split(' ').some(has)).length > 1) return 'pairs'; // two worlds in one question
  const [points, name] = Object.entries(Q).map(([name, a]) => [score(a), name]).sort((a, b) => b[0] - a[0])[0];
  return points > 2 || name === 'storm' && points ? name : 'noidea';
}
