// Serve the release bundle and a delayed journal. No push provider or model is contacted.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const http = require("node:http");
const { chromium } = require("playwright");
const dist = path.resolve(process.env.PWA_SMOKE_DIST || "web/orchestral-web/dist");
const connector = "fixture/local";
const sessions = ["a", "b"].map((session_id, i) => ({
  connector_id: connector,
  session_id,
  title: i ? "第二个会话" : "长会话",
  state: "idle",
  updated_at_unix_ms: Date.now() - 10000 * i,
}));
const runs = Array.from({ length: 25 }, (_, i) => ({
  execution: { session_id: "a", run_id: "r" + i },
  state: { state: "terminal", terminal: { type: "cancelled" } },
  last_run_seq: 1,
  pending_requests: [],
  created_at_unix_ms: 1000 + i,
  updated_at_unix_ms: 1000 + i,
}));
const journal = (run_id) => ({
  after: 0,
  next: 1,
  records: [
    {
      event: {
        run_id,
        event_id: "e-" + run_id,
        run_seq: 1,
        payload: {
          type: "input_committed",
          content: [{ body: { kind: "inline", value: "历史输入 " + run_id } }],
        },
      },
    },
  ],
});
const batches = [],
  retries = [],
  subscriptions = [],
  errors = [];
let release;
const delayed = new Promise((resolve) => {
  release = resolve;
});
const streams = new Set();
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  const route = url.pathname.slice(7);
  const session = url.searchParams.get("session_id");
  const json = (data) => {
    res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
    res.end(JSON.stringify(data));
  };
  if (url.pathname.startsWith("/api/v1/")) {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks)) : null;
    if (route === "/me") return json({ auth_mode: "gateway_jwt" });
    if (route === "/devices" || route === "/sessions") return json([]);
    if (route === "/agent-connectors")
      return json([
        {
          connector_id: connector,
          display_name: "Codex",
          agent_family: "coding-agent",
          agent_product: "codex",
          capabilities: { list: true, read: true, create: false },
          actions: [],
        },
      ]);
    if (route === "/agent-sessions") return json({ sessions });
    if (route === "/agent-session") {
      res.setHeader("X-Orchestral-Event-Batch", "12");
      return json({
        summary: sessions.find((s) => s.session_id === session),
        turns: [],
        pending_requests: [],
        stream_cursor: 0,
        controlled_runs: session === "a" ? runs : [],
      });
    }
    if (route === "/agent-session/stream") {
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write(": ready\n\n");
      streams.add(session);
      return;
    }
    if (route === "/agent-session/events") {
      const ids = Object.keys(body.cursors);
      batches.push(ids);
      await delayed;
      // One missing page should fall back to its individual endpoint.
      return json(Object.fromEntries(ids.filter((id) => id !== "r9").map((id) => [id, journal(id)])));
    }
    if (route.endsWith("/events")) {
      const id = route.split("/")[2];
      retries.push(id);
      return json(journal(id));
    }
    if (route === "/push") {
      if (body) subscriptions.push(body);
      return json(body ? { ok: true } : { key: "fixture-key" });
    }
    return json({});
  }
  const file = path.join(dist, url.pathname === "/" ? "index.html" : url.pathname);
  if (!file.startsWith(dist + path.sep) || !fs.existsSync(file)) {
    res.writeHead(404);
    res.end();
    return;
  }
  const mime = {
    ".js": "text/javascript",
    ".css": "text/css",
    ".html": "text/html",
    ".wasm": "application/wasm",
    ".svg": "image/svg+xml",
    ".png": "image/png",
  };
  res.writeHead(200, { "content-type": mime[path.extname(file)] || "application/json" });
  fs.createReadStream(file).pipe(res);
});

(async () => {
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ channel: process.env.PWA_SMOKE_CHANNEL || "chrome" });
  try {
    const page = await browser.newPage({
      viewport: { width: 390, height: 800 },
      isMobile: true,
      hasTouch: true,
    });
    page.setDefaultTimeout(5500);
    page.on("pageerror", (e) => errors.push(e.message));
    await page.addInitScript(() => {
      window.prompts = 0;
      Notification.requestPermission = async () => {
        window.prompts++;
        return "granted";
      };
      let sub = null;
      PushManager.prototype.getSubscription = async () => sub;
      PushManager.prototype.subscribe = async (options) => {
        if (!options.userVisibleOnly || options.applicationServerKey !== "fixture-key")
          throw Error("options");
        const endpoint = "https://web.push.apple.com/test";
        sub = Object.create(PushSubscription.prototype, {
          endpoint: { value: endpoint },
          toJSON: { value: () => ({ endpoint, keys: { auth: "fixture", p256dh: "fixture" } }) },
          unsubscribe: {
            value: async () => {
              sub = null;
              return true;
            },
          },
        });
        return sub;
      };
    });
    await page.goto("http://127.0.0.1:" + server.address().port);
    const pane = page.locator(".focus-pane:visible");
    await pane
      .getByText("长会话", { exact: true })
      .waitFor()
      .catch(async (error) => {
        console.error(errors, await page.locator("body").innerText());
        throw error;
      });
    for (let i = 0; i < 100 && (!streams.has("a") || !batches.length); i++) await page.waitForTimeout(25);
    assert(streams.has("a") && batches.length === 1, "SSE must connect before stalled history returns");
    release();
    await pane.getByText("历史输入 r0", { exact: true }).waitFor({ state: "attached" });
    assert.deepEqual(
      batches.map((b) => b.length),
      [12, 12, 1],
    );
    assert.deepEqual(retries, ["r9"]);
    assert.equal(await pane.locator(".message--user").count(), 25);
    await page.evaluate(async () => {
      await navigator.serviceWorker.ready;
    });
    assert.equal(await page.evaluate(() => window.prompts), 0);
    const tap = (name) => pane.getByRole("button", { name, exact: true }).tap();
    await tap("会话选项");
    await tap("设置");
    const toggle = (name) => page.getByRole("button", { name, exact: true }).tap();
    await toggle("开启这台设备的通知");
    await toggle("关闭这台设备的通知");
    await page.getByRole("button", { name: "开启这台设备的通知" }).waitFor();
    assert.equal(await page.evaluate(() => window.prompts), 1);
    assert.equal(subscriptions[0].subscribe.endpoint, subscriptions[1].unsubscribe);
    await toggle("关闭设置");
    await pane.locator(".message-input").fill("未发送的草稿");
    const worker = page.context().serviceWorkers()[0];
    const result = await worker.evaluate(async () => {
      let shown;
      self.registration.showNotification = async (title, options) => {
        shown = { title, ...options };
      };
      const payload = { kind: "approval", session: "fixture/local\0b", text: "private" };
      self.dispatchEvent(new PushEvent("push", { data: JSON.stringify(payload) }));
      const click = new ExtendableEvent("notificationclick");
      Object.defineProperty(click, "notification", { value: { data: shown.data, close() {} } });
      self.dispatchEvent(click);
      return shown;
    });
    assert.equal(result.body, "有一项操作等待审批");
    assert(!JSON.stringify(result).includes("private"));
    await pane.getByText("第二个会话", { exact: true }).waitFor();
    await pane.locator(".focus-switch").tap();
    assert.equal(await pane.locator(".message-input").inputValue(), "未发送的草稿");
    assert.deepEqual(errors, []);
    console.log({
      earlyStream: true,
      batches: batches.map((b) => b.length),
      retries,
      subscriptionToggle: true,
      workerClick: true,
    });
  } finally {
    release();
    await browser.close();
    server.closeAllConnections();
    server.close();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
