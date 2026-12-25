// Browser notifications: one subscription per browser, off until the visitor turns it on.
const api = async (path, method, body) => {
  const answer = await fetch(path, {method, headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  const reply = await answer.json().catch(() => ({}));
  if (!answer.ok) throw new Error(typeof reply.detail === 'string' ? reply.detail : 'The server did not accept the request.');
  return reply;
};
const ROUTE = '/api/push/subscriptions', bytes = key => Uint8Array.from(atob(key.replace(/-/g, '+').replace(/_/g, '/').padEnd(Math.ceil(key.length / 4) * 4, '=')), c => c.charCodeAt(0));
const possible = 'serviceWorker' in navigator && 'PushManager' in window && 'Notification' in window;
const iphone = /iPhone|iPad/.test(navigator.userAgent) || navigator.platform === 'MacIntel' && navigator.maxTouchPoints > 1;
let subscription = null, topics = [];

export const push = {
  get state() { return !possible ? iphone ? 'iphone' : 'impossible' : Notification.permission === 'denied' ? 'blocked' : subscription ? 'on' : 'off'; },
  get coincidences() { return topics.includes('observations'); },
  async refresh() {
    if (!possible) return;
    const found = await (await navigator.serviceWorker.getRegistration())?.pushManager.getSubscription();
    const saved = found && await api(`${ROUTE}/status`, 'POST', {endpoint: found.endpoint});
    subscription = saved?.subscribed ? found : null; topics = saved?.topics || [];
  },
  async on(coincidences = false) {
    if (await Notification.requestPermission() !== 'granted') return Notification.permission === 'denied' ? '' : 'Your browser asked for permission and did not get it. You can try again.';
    const config = await (await fetch('/api/push/config', {cache: 'no-store'})).json();
    if (!config.public_key) throw new Error('Notifications are switched off on the server for now.');
    const worker = await navigator.serviceWorker.ready;
    const made = await worker.pushManager.getSubscription() || await worker.pushManager.subscribe({userVisibleOnly: true, applicationServerKey: bytes(config.public_key)});
    const wanted = coincidences ? ['research', 'observations'] : ['research'];
    await api(ROUTE, 'POST', {subscription: made.toJSON(), topics: wanted});
    subscription = made; topics = wanted; return '';
  },
  async off() {
    const old = subscription;
    await api(ROUTE, 'DELETE', {endpoint: old.endpoint});
    subscription = null; topics = []; await old.unsubscribe(); return '';
  },
  async test() {
    await api('/api/push/test', 'POST', {endpoint: subscription.endpoint});
    return 'Sent. It should appear on your screen in a few seconds.';
  },
};
