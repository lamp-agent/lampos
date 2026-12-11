const cachePrefix = "lampos-pwa-shell-";
const shellCache = cachePrefix + "v1";
const offlinePage = "/offline.html";
const publicAssets = new Set([offlinePage, "/manifest.json", "/icon.svg", "/icon-192.png", "/icon-512.png"]);

self.addEventListener("install", event => {
  // Only deployment assets fetched anonymously ever enter the shell cache.
  const requests = Array.from(publicAssets, path => new Request(new URL(path, self.location.origin), {
    credentials: "omit", redirect: "error", referrerPolicy: "no-referrer", cache: "reload",
  }));
  event.waitUntil(caches.open(shellCache).then(cache => cache.addAll(requests)));
});

self.addEventListener("activate", event => {
  event.waitUntil((async () => {
    for (const key of await caches.keys()) {
      if (key.startsWith(cachePrefix) && key !== shellCache) await caches.delete(key);
    }
    await self.clients.claim();
  })());
});

self.addEventListener("fetch", event => {
  const request = event.request;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin || request.method !== "GET" || url.search || url.hash ||
      request.headers.has("Authorization") || request.cache === "no-store") return;

  if (request.mode === "navigate" && (url.pathname === "/" || url.pathname === "/eval")) {
    event.respondWith(fetch(request).catch(async () =>
      (await caches.match(offlinePage, { cacheName: shellCache })) || Response.error()));
  } else if (publicAssets.has(url.pathname)) {
    event.respondWith(caches.match(url.pathname, { cacheName: shellCache }).then(hit => hit || fetch(request)));
  }
});
