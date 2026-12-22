// ZazzBot Media Console - Service Worker
const CACHE_NAME = 'zmc-cache-v1';
const OFFLINE_ASSETS = [
    '/',
    '/static/zmc.ico'
];

// Install: Cache the basic UI shell
self.addEventListener('install', (event) => {
    event.waitUntil(
        caches.open(CACHE_NAME).then((cache) => {
            return cache.addAll(OFFLINE_ASSETS);
        })
    );
    self.skipWaiting();
});

// Activate: Clean up old caches if necessary
self.addEventListener('activate', (event) => {
    event.waitUntil(self.clients.claim());
});

// Fetch: Try the network first, fall back to cache for static assets
self.addEventListener('fetch', (event) => {
    // Only intercept GET requests
    if (event.request.method !== 'GET') return;

    // Skip WebSocket and stream endpoints
    const url = new URL(event.request.url);
    if (url.pathname === '/ws' || url.pathname === '/stream.aac') return;

    event.respondWith(
        fetch(event.request).catch(() => {
            return caches.match(event.request);
        })
    );
});