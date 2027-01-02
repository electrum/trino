// coi-serviceworker.js -- Enables Cross-Origin Isolation (COOP/COEP) on static hosts
// that do not support custom HTTP response headers (such as GitHub Pages).
// Automatically bypassed on hosts that already send COOP/COEP headers (Netlify,
// Cloudflare Pages, and local server.mjs).

'use strict';

if (typeof window === 'undefined') {
  self.addEventListener('install', () => self.skipWaiting());
  self.addEventListener('activate', (event) => event.waitUntil(self.clients.claim()));

  self.addEventListener('fetch', (event) => {
    const req = event.request;
    if (req.cache === 'only-if-cached' && req.mode !== 'same-origin') {
      return;
    }
    event.respondWith(
      fetch(req)
        .then((response) => {
          if (response.status === 0) {
            return response;
          }
          const newHeaders = new Headers(response.headers);
          newHeaders.set('Cross-Origin-Embedder-Policy', 'require-corp');
          newHeaders.set('Cross-Origin-Opener-Policy', 'same-origin');
          newHeaders.set('Cross-Origin-Resource-Policy', 'same-origin');
          return new Response(response.body, {
            status: response.status,
            statusText: response.statusText,
            headers: newHeaders,
          });
        })
        .catch((err) => {
          console.error('[coi-serviceworker] fetch error:', err);
          throw err;
        })
    );
  });
} else if (window.crossOriginIsolated) {
  try {
    sessionStorage.removeItem('trino_coi_reloaded');
  } catch (_) {}
} else if ('serviceWorker' in navigator && window.isSecureContext) {
  (async () => {
    const flag = 'trino_coi_reloaded';
    const reloadOnce = () => {
      if (!window.crossOriginIsolated && !sessionStorage.getItem(flag)) {
        sessionStorage.setItem(flag, '1');
        window.location.reload();
      }
    };
    try {
      const reg = await navigator.serviceWorker.register('./coi-serviceworker.js');
      if (reg.active && !navigator.serviceWorker.controller) {
        reloadOnce();
        return;
      }
      reg.addEventListener('updatefound', () => {
        const sw = reg.installing;
        if (!sw) return;
        sw.addEventListener('statechange', () => {
          if (sw.state === 'activated') {
            reloadOnce();
          }
        });
      });
      await navigator.serviceWorker.ready;
      reloadOnce();
    } catch (err) {
      console.warn('[coi-serviceworker] registration failed:', err);
    }
  })();
}
