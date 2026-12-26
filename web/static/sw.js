// Service worker: an offline copy of the page, and notifications.
//
// Everything is network-first, so a new version of the site shows at once. The
// saved copy is used only without a connection. Readings (/snapshots/, /api/)
// never pass through here: an old number must not look like a current one.
// The server puts the version of the files into this address, so every update of
// the site is a new worker with a new saved copy.
const SITE = '/static/site/';
const CACHE = `matrix-watcher ${SITE}`;
const PAGE = ['/', ...['site.css', 'unbounded.woff2', 'golos.woff2', 'main.js', 'pages.js', 'data.js', 'scenes.js', 'cat.js',
  'push.js', 'analytics.js', 'summer.json', 'icon.svg', 'icon-192.png', 'badge-96.png'].map(name => SITE + name)];

self.addEventListener('install', event => {
  event.waitUntil(caches.open(CACHE).then(cache => cache.addAll(PAGE)).catch(() => {}));
  self.skipWaiting();
});

self.addEventListener('activate', event => {
  event.waitUntil((async () => {
    for (const name of await caches.keys()) if (name !== CACHE) await caches.delete(name);
    await self.clients.claim();
  })());
});

self.addEventListener('fetch', event => {
  const request = event.request, url = new URL(request.url);
  if (request.method !== 'GET' || url.origin !== self.location.origin) return;
  const page = request.mode === 'navigate', part = PAGE.includes(url.pathname);
  if (!page && !part) return;
  event.respondWith((async () => {
    try {
      const answer = await fetch(request);
      if (answer.status === 200 && part) {
        const copy = answer.clone();
        event.waitUntil(caches.open(CACHE).then(cache => cache.put(url.pathname, copy)).catch(() => {}));
      }
      return answer;
    } catch (error) {
      const saved = await caches.match(part ? url.pathname : '/');
      if (saved) return saved;
      throw error;
    }
  })());
});

self.addEventListener('push', event => {
  let message = {};
  try { message = event.data ? event.data.json() : {}; } catch (_) {}
  const title = String(message.title || 'Matrix Watcher update');
  const body = String(message.body || 'Open the site to review the latest observation.');
  const path = typeof message.url === 'string' && message.url.startsWith('/') &&
    !message.url.startsWith('//') ? message.url : '/';
  event.waitUntil(self.registration.showNotification(title, {
    body, icon: `${SITE}icon-192.png`, badge: `${SITE}badge-96.png`,
    tag: String(message.tag || 'matrix-watcher-update'), renotify: true,
    data: { url: path }
  }));
});

self.addEventListener('notificationclick', event => {
  event.notification.close();
  const path = event.notification.data?.url || '/';
  const url = new URL(path, self.location.origin).href;
  event.waitUntil((async () => {
    const windows = await clients.matchAll({ type: 'window', includeUncontrolled: true });
    for (const windowClient of windows) {
      if (windowClient.url.startsWith(self.location.origin) && 'focus' in windowClient) {
        await windowClient.navigate(url);
        return windowClient.focus();
      }
    }
    return clients.openWindow(url);
  })());
});

self.addEventListener('pushsubscriptionchange', event => {
  event.waitUntil((async () => {
    try {
      // A manual unsubscribe also changes the browser subscription. Rejoin
      // only when the old endpoint is still opted in on the server.
      if (!event.oldSubscription) return;
      const statusResponse = await fetch('/api/push/subscriptions/status', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ endpoint: event.oldSubscription.endpoint })
      });
      if (!statusResponse.ok) return;
      const status = await statusResponse.json();
      if (!status.subscribed || !Array.isArray(status.topics)) return;
      const response = await fetch('/api/push/config', { cache: 'no-store' });
      const config = await response.json();
      if (!config.public_key) return;
      const padded = config.public_key.replace(/-/g, '+').replace(/_/g, '/')
        .padEnd(Math.ceil(config.public_key.length / 4) * 4, '=');
      const key = Uint8Array.from(atob(padded), character => character.charCodeAt(0));
      const subscription = await self.registration.pushManager.subscribe({
        userVisibleOnly: true, applicationServerKey: key
      });
      const saved = await fetch('/api/push/subscriptions', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ subscription: subscription.toJSON(), topics: status.topics })
      });
      if (saved.ok) {
        await fetch('/api/push/subscriptions', {
          method: 'DELETE', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ endpoint: event.oldSubscription.endpoint })
        });
      }
    } catch (_) {
      // The page retries registration when it is opened again.
    }
  })());
});
