const CACHE_PREFIX = "orchestral-dioxus-";
// Replaced by scripts/build_web.sh with the fingerprinted JavaScript bundle.
// This makes every release a distinct worker so installed PWAs cannot remain
// indefinitely on an old WASM application shell.
const BUILD_ID = "__ORCHESTRAL_BUILD_ID__";
const CACHE_NAME = `${CACHE_PREFIX}${BUILD_ID}`;
const SHELL_FILES = [
    "./",
    "./index.html",
    "./manifest.webmanifest",
    "./icons/favicon.svg",
    "./icons/icon-192.svg",
    "./icons/icon-512.svg",
    "./icons/maskable-icon.svg",
    "./icons/apple-touch-icon.svg",
    "./icons/icon-192.png",
    "./icons/icon-512.png",
    "./icons/maskable-icon.png",
    "./icons/apple-touch-icon.png",
];

const offlineDocument = new URL("./index.html", self.location.href).href;

function isSensitive(request, url) {
    if (request.headers.has("Authorization")) return true;
    const value = `${url.pathname}${url.search}`.toLowerCase();
    return /(?:^|\/)api(?:\/|$)/.test(url.pathname.toLowerCase())
        || /(?:^|\/)(?:stream|transcript|token)(?:\/|$|[?&])/.test(value)
        || /[?&](?:access_?token|token|secret|transcript)=/.test(value);
}

self.addEventListener("install", (event) => {
    event.waitUntil((async () => {
        const cache = await caches.open(CACHE_NAME);
        await cache.addAll(SHELL_FILES);
        await self.skipWaiting();
    })());
});

self.addEventListener("activate", (event) => {
    event.waitUntil((async () => {
        const names = await caches.keys();
        const upgrading = names.some((name) =>
            name.startsWith(CACHE_PREFIX) && name !== CACHE_NAME
        );
        await Promise.all(names
            .filter((name) => name.startsWith(CACHE_PREFIX) && name !== CACHE_NAME)
            .map((name) => caches.delete(name)));

        // Defense in depth: an older worker must never leave authenticated or
        // transcript-like requests behind in a shell cache.
        const cache = await caches.open(CACHE_NAME);
        const keys = await cache.keys();
        await Promise.all(keys.map((request) => {
            const url = new URL(request.url);
            return isSensitive(request, url) ? cache.delete(request) : Promise.resolve(false);
        }));
        await self.clients.claim();

        // Let the app preserve drafts and finish in-flight actions before the
        // user applies an update. Backgrounding is not permission to navigate.
        if (upgrading) {
            const windows = await self.clients.matchAll({
                type: "window",
                includeUncontrolled: true,
            });
            for (const client of windows) {
                client.postMessage({ type: "ORCHESTRAL_UPDATE_READY" });
            }
        }
    })());
});

self.addEventListener("fetch", (event) => {
    const { request } = event;
    if (request.method !== "GET") return;
    const url = new URL(request.url);
    if (url.origin !== self.location.origin) return;

    if (isSensitive(request, url)) {
        // API clients and Host responses already require no-store. Let the
        // browser own live response bodies: proxying endless SSE through an
        // active worker can keep the next installed worker from activating.
        return;
    }

    if (request.mode === "navigate") {
        event.respondWith((async () => {
            try {
                return await fetch(request, { cache: "no-store" });
            } catch {
                return (await caches.match(offlineDocument))
                    ?? new Response("Orchestral is offline", {
                        status: 503,
                        headers: { "Content-Type": "text/plain; charset=utf-8" },
                    });
            }
        })());
        return;
    }

    const cacheableAsset = ["/assets/", "/wasm/", "/icons/"].some((prefix) =>
        url.pathname.includes(prefix)
    ) || url.pathname.endsWith(".webmanifest");
    if (!cacheableAsset) return;

    event.respondWith((async () => {
        const cached = await caches.match(request);
        if (cached) return cached;
        const response = await fetch(request);
        if (response.ok && response.type === "basic") {
            const cache = await caches.open(CACHE_NAME);
            await cache.put(request, response.clone());
        }
        return response;
    })());
});

self.addEventListener("message", (event) => {
    if (event.data?.type === "SKIP_WAITING") void self.skipWaiting();
});

self.addEventListener("push", (event) => {
    const messages = {
        done: "任务已完成",
        failed: "任务未完成，请查看详情",
        approval: "有一项操作等待审批",
        input: "任务正在等待你的回复",
    };
    let payload;
    try { payload = event.data?.json(); } catch { /* Show a generic alert. */ }
    const session = typeof payload?.session === "string" ? payload.session : "";
    const body = Object.hasOwn(messages, payload?.kind) ? messages[payload.kind] : "会话有新动态";
    event.waitUntil(self.registration.showNotification("Orchestral", {
        body, data: { session }, icon: "./icons/icon-192.png",
        tag: session ? "orch-" + encodeURIComponent(session) : "orch",
    }));
});

self.addEventListener("notificationclick", (event) => {
    event.notification.close();
    event.waitUntil((async () => {
        const session = event.notification.data?.session;
        const target = new URL("./", self.location.href);
        const windows = await self.clients.matchAll({ type: "window" });
        const existing = windows.find((client) => new URL(client.url).origin === target.origin);
        if (existing) {
            if (session) existing.postMessage({ type: "ORCHESTRAL_OPEN_SESSION", session });
            await existing.focus();
            return;
        }
        if (session) target.hash = "orch-session=" + encodeURIComponent(session);
        await self.clients.openWindow(target.href);
    })());
});
