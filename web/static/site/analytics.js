// Google Analytics loads only after the visitor agrees; the choice is remembered.
const KEY = 'mw-analytics', ID = 'G-XMPB6CKQVR';
let choice = null, loaded = false;
try { choice = localStorage.getItem(KEY); } catch { /* private mode: ask again next time */ }

function start() {
  window[`ga-disable-${ID}`] = false;
  if (loaded) return;
  loaded = true;
  window.dataLayer = window.dataLayer || [];
  window.gtag = function () { window.dataLayer.push(arguments); };
  window.gtag('js', new Date()); window.gtag('config', ID);
  const tag = document.createElement('script');
  tag.async = true; tag.src = `https://www.googletagmanager.com/gtag/js?id=${ID}`;
  document.head.append(tag);
}
export const analytics = {
  get choice() { return choice; },
  get shouldAsk() { return !choice && navigator.doNotTrack !== '1' && !navigator.globalPrivacyControl; },
  decide(value) {
    choice = value;
    try { localStorage.setItem(KEY, value); } catch { /* remembered for this visit only */ }
    if (value === 'yes') start(); else window[`ga-disable-${ID}`] = true;
    return '';
  },
};
if (choice === 'yes') start();
