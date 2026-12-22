// Default phone layout with two warm sessions and a cross-connector switch.
// Only fixture HTTP/SSE and the generated production bundle are used.
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const assert = require("node:assert/strict");
const { chromium, webkit } = require("playwright");
const { installViewportFixture } = require("./pwa_mobile_layout_smoke.cjs");
const dist = path.resolve(process.env.PWA_SMOKE_DIST || "web/orchestral-web/dist");
const width = Number(process.env.PWA_SMOKE_WIDTH || 390);
const engine = process.env.PWA_SMOKE_ENGINE || "webkit";
const baseTime = Date.now(),
  streams = new Set(),
  submissions = [],
  approvals = [];
let releaseHistory;
let pausePaging = true;
let releaseFirstVisit;
let visits = 0;
const updates = [];
function publishReply(id = "answer") {
  const sequence = updates.length + 1;
  const activity = {
    activity_id: id,
    kind: "agent_message",
    status: "completed",
    content: content("正在检查历史记录和消息推送。\n\n".repeat(24 + sequence) + "实时输出 " + sequence),
  };
  const update = {
    connector_id: "two",
    session_id: "b",
    sequence,
    change: { type: "activity_upsert", turn_id: "first", turn_status: "active", activity },
  };
  updates.push(update);
  for (const stream of streams) {
    if (stream.session === "b")
      stream.write(`id: ${sequence}\nevent: session_changed\ndata: ${JSON.stringify(update)}\n\n`);
  }
}
const summary = (id, title, product, age) => ({
  connector_id: product,
  session_id: id,
  title,
  preview: "继续",
  cwd: "/projects/atlas",
  state: id === "a" ? "waiting_approval" : "active",
  input_action: id === "b" ? "fixture.input" : undefined,
  created_at_unix_ms: baseTime - 60000,
  updated_at_unix_ms: baseTime - age,
});
const sessions = [
  summary("a", "修复消息重复", "one", 0),
  summary("b", "移动端回归", "two", 1000),
  summary("c", "整理更新说明", "one", 2000),
];
const content = (text) => [{ body: { kind: "inline", value: text } }];
const historyCursors = [];
function boundedHistory(session, cursor) {
  const snapshot = detail(session);
  const turn = snapshot.turns[0];
  if (!cursor) {
    turn.activities.shift();
    snapshot.next_cursor = "middle";
    snapshot.controlled_runs = [{
      execution: { session_id: session.session_id, run_id: "old" },
      state: { state: "terminal", terminal: { type: "delivered" } },
      after_activity_id: "previous",
      last_run_seq: 0,
      input: content("早先的问题"),
      delivery: { delivery_id: "old-answer", final_response: content("早先的回复")[0] },
    }];
  } else {
    historyCursors.push(cursor);
    if (cursor === "middle") {
      turn.activities = [{ ...turn.activities[1], activity_id: "middle" }];
      snapshot.next_cursor = "before-middle";
    } else {
      turn.activities[0].details = { clientId: "orchestral:old:digest" };
      turn.activities[0].content = content("早先的问题");
      turn.activities[1].activity_id = "old-reply";
      turn.activities[1].content = content("早先的回复");
    }
  }
  return snapshot;
}
const detail = (session) => ({
  summary: session,
  controlled_runs: [],
  stream_cursor: 0,
  next_cursor: session.session_id === "b" ? "older" : null,
  pending_requests:
    session.session_id === "a" && !approvals.length
      ? [
          {
            request_id: "write",
            blocking: true,
            payload: {
              type: "approval",
              reason: "update src/messages.ts; Reason: 允许修改 messages.ts 吗？",
              requested_scope: ["filesystem_write:workspace"],
            },
          },
        ]
      : [],
  turns: [
    {
      turn_id: "first",
      status: "active",
      activities: [
        {
          activity_id: "request",
          kind: "user_message",
          status: "completed",
          content: content("切回前台后，最后一条消息会重复出现，帮我修一下。"),
        },
        ...(session.session_id === "a"
          ? ["messages.ts", "history.ts", "events.ts"].map((path) => ({
              activity_id: "read-" + path,
              kind: "tool_call",
              status: "completed",
              title: "读取 " + path,
              details: { type: "file", operation: "read", path },
            }))
          : []),
        {
          activity_id: "answer",
          kind: "agent_message",
          status: "completed",
          content: content(
            session.session_id === "a"
              ? "找到原因了。回到前台时，历史记录和实时推送都带回了同一条消息，列表把它加了两次。\n\n我准备按**消息 ID** 合并记录。即使你连续发两次“继续”，只要 ID 不同，两条都会保留。"
              : "正在检查历史记录和消息推送。\n\n".repeat(24),
          ),
        },
        ...(session.session_id === "a"
          ? [
              {
                activity_id: "proposal",
                kind: "file_change",
                status: "completed",
                title: "查看变更",
                details: {
                  type: "file",
                  operation: "update",
                  path: "src/messages.ts",
                  diff: [
                    { kind: "deletion", text: "messages.push(message)" },
                    { kind: "addition", text: "messages.set(message.id, message)" },
                  ],
                },
              },
            ]
          : []),
      ],
    },
  ],
});
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  const reply = (data) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(data));
  };
  const route = url.pathname.slice(7);
  if (url.pathname.startsWith("/api/v1/")) {
    const parts = [];
    for await (const chunk of req) parts.push(chunk);
    const body = parts.length ? JSON.parse(Buffer.concat(parts).toString()) : {};
    if (route === "/me") return reply({ auth_mode: "gateway_jwt" });
    if (route === "/devices" || route === "/sessions") return reply([]);
    if (route === "/agent-connectors")
      return reply(
        ["one", "two"].map((id, i) => ({
          connector_id: id,
          display_name: i ? "Claude Code" : "Codex",
          agent_product: i ? "claude" : "codex",
          agent_family: "coding-agent",
          actions: [
            {
              action_id: "fixture.input",
              title: "发送文字",
              description: "Local input fixture",
              input_channel: true,
              execution: "immediate",
            },
          ],
          capabilities: { list: true, read: true, create: true, resolve_requests: true },
        })),
      );
    if (route === "/agent-sessions" && req.method === "POST") {
      const created = summary("new", "新任务", body.connector_id, -5000);
      sessions.push(created);
      return reply(created);
    }
    if (route === "/agent-sessions")
      return reply({
        sessions: sessions.filter((s) => s.connector_id === url.searchParams.get("connector_id")),
      });
    if (route === "/agent-session") {
      const session = sessions.find((s) => s.session_id === url.searchParams.get("session_id"));
      if (session.session_id === "long") return reply(boundedHistory(session, url.searchParams.get("cursor")));
      if (url.searchParams.has("cursor")) {
        const oldest = url.searchParams.get("cursor") === "oldest";
        if (pausePaging) await new Promise((resolve) => {
          releaseHistory = resolve;
        });
        return reply({
          summary: session,
          next_cursor: oldest ? null : "oldest",
          turns: [
            {
              turn_id: oldest ? "past-2" : "past",
              status: "completed",
              activities: [
                {
                  activity_id: oldest ? "oldest" : "older",
                  kind: "agent_message",
                  status: "completed",
                  content: content("更早的回复。".repeat(200)),
                },
              ],
            },
          ],
        });
      }
      const snapshot = detail(session);
      if (session.session_id === "c") {
        // Persisted history can change without an SSE sequence increment.
        // Hold the original response until the same pane has reopened C.
        if (++visits === 1) {
          await new Promise((resolve) => { releaseFirstVisit = resolve; });
        } else {
          snapshot.turns[0].activities.push({
            activity_id: "recent",
            kind: "agent_message",
            status: "completed",
            content: content("重新打开后收到的消息"),
          });
        }
      }
      if (session.session_id === "b" && updates.length) {
        snapshot.stream_cursor = updates.length;
        snapshot.turns[0].activities[1] = updates.at(-1).change.activity;
      }
      return reply(snapshot);
    }
    if (route === "/agent-session/requests/write/approval") {
      approvals.push({ ...body, ...Object.fromEntries(url.searchParams) });
      return reply({ accepted: true });
    }
    if (route === "/agent-session/stream" || route.endsWith("/stream")) {
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write(": hello\n\n");
      res.session = url.searchParams.get("session_id");
      streams.add(res);
      res.on("close", () => streams.delete(res));
      return;
    }
    if (route === "/agent-session/actions") {
      submissions.push(body);
      return reply({
        status: { state: "completed" },
        details: { delivery_status: "submitted" },
        content: content("已提交"),
      });
    }
    if (req.method === "POST") {
      submissions.push(body);
      return reply({ accepted: true, run_id: body.run_id });
    }
    if (route.endsWith("/events")) return reply({ events: [] });
    return reply({});
  }
  const file = path.join(dist, url.pathname === "/" ? "index.html" : url.pathname);
  if (!file.startsWith(dist + path.sep) || !fs.existsSync(file) || !fs.statSync(file).isFile()) {
    res.writeHead(404);
    res.end();
    return;
  }
  const mime = {
    ".html": "text/html",
    ".css": "text/css",
    ".js": "text/javascript",
    ".wasm": "application/wasm",
    ".svg": "image/svg+xml",
    ".png": "image/png",
  };
  res.writeHead(200, { "content-type": mime[path.extname(file)] || "application/octet-stream" });
  fs.createReadStream(file).pipe(res);
});

(async () => {
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const browser =
    engine === "webkit"
      ? await webkit.launch()
      : await chromium.launch({ channel: process.env.PWA_SMOKE_CHANNEL || "chrome" });
  const page = await browser.newPage({
    viewport: { width, height: 844 },
    isMobile: true,
    hasTouch: true,
    serviceWorkers: "block",
    colorScheme: process.env.PWA_SMOKE_THEME || "light",
  });
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("console", (m) => {
    if (m.text().includes("Orchestral browser error")) errors.push(m.text());
  });
  await installViewportFixture(page);
  page.setDefaultTimeout(5500);
  const active = page.locator(".focus-pane:visible");
  const input = active.locator(".message-input");
  const click = async (name) => active.getByRole("button", { name, exact: true }).tap();
  const quick = () => active.locator(".focus-switch").tap();
  const title = async (name) => active.getByRole("heading", { name, exact: true }).waitFor();
  const snap = async (name, h = 708) => {
    fs.mkdirSync("target/pwa-smoke", { recursive: true });
    await page.screenshot({
      path: "target/pwa-smoke/focus-" + name + "-" + engine + "-" + width + ".png",
      clip: { x: 0, y: 0, width, height: h },
    });
  };
  try {
    await page.goto("http://127.0.0.1:" + server.address().port);
    await page.evaluate(() => setFixtureViewport({ height: 708 }));
    await title("修复消息重复");
    await active.locator(".focus-pending").waitFor();
    await page.waitForFunction(() => document.querySelector("#main").clientHeight === 708);
    await snap("reader");
    assert.equal(await active.count(), 1);
    const activity = active.locator(".activity-group .focus-activity");
    assert.match(await activity.innerText(), /已读取 3 个文件/);
    await activity.tap();
    assert.equal(await active.locator(".activity-item").count(), 3);
    await activity.tap();
    const file = active.locator(".focus-file button");
    await file.tap();
    assert.equal(await active.locator(".tool-diff__line").count(), 2);
    await file.tap();
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
    const height = await active.locator(".message-list").evaluate((el) => el.clientHeight);
    assert(height >= 440, "visible conversation with pending actions: " + height);
    await click("全部会话");
    await snap("list");
    assert.equal(await active.locator(".focus-row").count(), 3);
    await click("关闭全部会话");
    await input.fill("甲的草稿");
    await input.evaluate((el) => el.setSelectionRange(1, 2));
    const initial = [...streams];
    await quick();
    await title("移动端回归");
    assert.equal(await input.inputValue(), "");
    await input.fill("乙的草稿");
    await input.evaluate((el) =>
      el.dispatchEvent(new CompositionEvent("compositionstart", { bubbles: true, data: "中" })),
    );
    await input.dispatchEvent("keydown", { key: "Enter", code: "Enter", isComposing: true });
    await active.locator(".focus-switch:disabled").waitFor();
    await input.evaluate((el) =>
      el.dispatchEvent(new CompositionEvent("compositionend", { bubbles: true, data: "中" })),
    );
    await input.press("Enter");
    assert.equal(await input.inputValue(), "乙的草稿\n");
    assert.equal(submissions.length, 0);
    await input.focus();
    await page.evaluate(() => setFixtureViewport({ height: 350 }));
    await page.waitForFunction(() => document.documentElement.dataset.keyboardPane === "secondary");
    await quick();
    await title("修复消息重复");
    assert.equal(await input.inputValue(), "甲的草稿");
    assert(await input.evaluate((el) => document.activeElement === el));
    assert.deepEqual(await input.evaluate((el) => [el.selectionStart, el.selectionEnd]), [1, 2]);
    await snap("keyboard", 350);
    assert((await active.locator(".focus-all").boundingBox()).y + 44 <= 350);
    await page.evaluate(() => {
      document.activeElement.blur();
      setFixtureViewport({ height: 708 });
    });
    await page.waitForFunction(() => !document.documentElement.dataset.keyboardPane);
    await quick();
    await active.locator(".message-list").evaluate((el) => {
      el.scrollTop = 48;
      el.dispatchEvent(new Event("scroll"));
    });
    for (let i = 0; i < 30; i++) {
      await quick();
      assert.equal(await input.inputValue(), i % 2 ? "乙的草稿\n" : "甲的草稿");
    }
    assert(Math.abs((await active.locator(".message-list").evaluate((el) => el.scrollTop)) - 48) <= 2);
    assert.equal(initial.length, 2);
    assert(initial.every((stream) => streams.has(stream)));
    const log = active.locator(".message-list");
    const settle = () =>
      page.evaluate(
        () => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))),
      );
    const distance = () => log.evaluate((el) => el.scrollHeight - el.scrollTop - el.clientHeight);
    const older = page.waitForRequest((req) => new URL(req.url()).searchParams.get("cursor") === "older");
    await log.evaluate((el) => {
      el.scrollTop = 0;
      el.dispatchEvent(new Event("scroll"));
    });
    await click("加载更早的会话记录");
    await older;
    await click("跳到最新消息");
    await settle();
    assert((await distance()) <= 3);
    releaseHistory();
    await log.locator('[data-message-id="older"]').waitFor();
    await settle();
    const grow = async () => {
      publishReply();
      await log.getByText("实时输出 " + updates.length).waitFor({ state: "attached" });
      await settle();
    };
    await grow();
    assert((await distance()) <= 3, "a slow page must not cancel a later jump to latest");
    await log.evaluate((el) => {
      el.scrollTop = 72;
      el.dispatchEvent(new Event("scroll"));
    });
    await active.locator(".timeline-jump").waitFor();
    await grow();
    assert(
      Math.abs((await log.evaluate((el) => el.scrollTop)) - 72) <= 2,
      "reading position changed during output",
    );
    await click("跳到最新消息");
    for (let i = 0; i < 5; i++) {
      await grow();
      assert((await distance()) <= 3, "stream lost the live edge");
    }
    await log.evaluate((el) => {
      el.scrollTop = 0;
      el.dispatchEvent(new Event("scroll"));
    });
    await active.locator(".timeline-jump").waitFor();
    await log.evaluate((el) => {
      el.scrollTop = el.scrollHeight;
      el.dispatchEvent(new Event("scroll"));
    });
    await active.locator(".timeline-jump").waitFor({ state: "detached" });
    for (let i = 0; i < 10; i++) publishReply();
    await log.getByText("实时输出 " + updates.length, { exact: true }).waitFor();
    await settle();
    assert((await distance()) <= 3, "manual scroll to bottom must follow streaming bursts");
    assert.equal(await log.locator('[data-message-id="older"]').count(), 1);
    // A momentum scroll may finish after the page was prepended without
    // another touchstart. The old reading anchor must release at the bottom.
    await log.evaluate((el) => {
      el.scrollTop = 0;
      el.dispatchEvent(new Event("scroll"));
    });
    releaseHistory = undefined;
    await click("加载更早的会话记录");
    for (let i = 0; !releaseHistory && i < 50; i++) await page.waitForTimeout(20);
    assert.ok(releaseHistory);
    releaseHistory();
    await log.locator('[data-message-id="oldest"]').waitFor({ state: "attached" });
    await settle();
    await log.evaluate((el) => {
      el.scrollTop = el.scrollHeight;
      el.dispatchEvent(new Event("scroll"));
    });
    await grow();
    assert((await distance()) <= 3, "a history anchor stole the live edge after scrolling down");
    pausePaging = false;
    const sent = page.waitForResponse((res) => new URL(res.url()).pathname === "/api/v1/agent-session/actions");
    await click("发送消息");
    await sent;
    assert.equal(submissions.length, 1);
    assert.equal(submissions[0].connector_id, "two");
    assert.equal(submissions[0].session_id, "b");
    assert.equal(submissions[0].arguments.text, "乙的草稿");
    await quick();
    await click("会话选项");
    await click("固定到快捷切换");
    const openThread = async (name) => {
      await click("全部会话");
      await active.locator(".focus-row").filter({ hasText: name }).tap();
      await title(name);
    };
    await openThread("整理更新说明");
    for (let i = 0; !releaseFirstVisit && i < 50; i++) await page.waitForTimeout(20);
    assert.ok(releaseFirstVisit);
    await openThread("移动端回归");
    await openThread("整理更新说明");
    const latest = active.getByText("重新打开后收到的消息", { exact: true });
    await latest.waitFor();
    releaseFirstVisit();
    await page.waitForTimeout(300);
    assert.equal(await latest.count(), 1, "a late response from a prior visit replaced new history");
    await quick();
    await title("修复消息重复");
    await page.reload();
    await page.evaluate(() => setFixtureViewport({ height: 708 }));
    await title("修复消息重复");
    await page.waitForFunction(() => document.querySelector("#main").clientHeight === 708);
    assert.equal(await input.inputValue(), "甲的草稿");
    await active.locator(".focus-pending").tap();
    await snap("approval");
    await click("允许一次");
    await page.waitForFunction(() => !document.querySelector(".focus-pending"));
    assert.equal(approvals.length, 1);
    assert.equal(approvals[0].session_id, "a");
    assert.equal(approvals[0].connector_id, "one");
    assert.equal(approvals[0].decision, "allow_once");
    await quick();
    await title("整理更新说明");
    await click("新建会话");
    await active.locator(".focus-sources").getByText("Claude Code", { exact: true }).tap();
    await click("创建会话");
    await title("新任务");
    assert.equal(sessions.at(-1).connector_id, "two");
    await quick();
    await title("修复消息重复");
    sessions.push(summary("x", "同步测试", "one", 4000), summary("y", "同步测试", "two", 5000));
    await click("全部会话");
    await click("刷新会话列表");
    await active.getByRole("searchbox").fill("同步测试");
    await active.getByText("同步测试 · Claude Code", { exact: true }).tap();
    await title("同步测试 · Claude Code");
    await quick();
    await title("修复消息重复");
    // Leave a long thread, evict it by opening a third conversation,
    // then drag from the switch key to recover it in the other reader.
    await openThread("移动端回归");
    await log.locator('[data-message-id="answer"]').waitFor();
    await settle();
    // Establish the page explicitly, independently of which of the two
    // readers retained earlier messages during the preceding race test.
    const earlierReply = log.locator('[data-message-id="older"]');
    if (!(await earlierReply.count())) await click("加载更早的会话记录");
    await earlierReply.waitFor();
    await settle();
    await log.evaluate((el) => {
      el.dispatchEvent(new Event("touchstart"));
      const older = el.querySelector('[data-message-id="older"]');
      el.scrollTop += older.getBoundingClientRect().top - el.getBoundingClientRect().top + 225;
      el.dispatchEvent(new Event("scroll"));
    });
    await active.locator(".timeline-jump").waitFor();
    const offset = () => log.evaluate((el) =>
      el.querySelector('[data-message-id="older"]').getBoundingClientRect().top - el.getBoundingClientRect().top);
    const position = await offset();
    assert(Math.abs(position + 225) < 2, "expected a point inside the earlier reply");
    const assertRestored = async (label) => {
      await log.locator('[data-message-id="older"]').waitFor();
      // Paging and anchor placement run asynchronously after the row mounts.
      // Check the offset again after layout so a transient match cannot pass.
      const deadline = Date.now() + 1500;
      while (Math.abs((await offset()) - position) > 3 && Date.now() < deadline) {
        await settle();
      }
      await settle();
      const actual = await offset();
      assert(Math.abs(actual - position) <= 3, `${label} expected ${position}, got ${actual}`);
    };
    await openThread("整理更新说明");
    await latest.waitFor();
    const button = await active.locator(".focus-switch").boundingBox();
    await page.mouse.move(button.x + 30, button.y + 20);
    await page.mouse.down();
    const row = active.locator(".recent-row").filter({ hasText:"移动端回归" });
    await row.waitFor();
    await snap("recent");
    const rect = await row.boundingBox();
    await page.mouse.move(rect.x + 26, rect.y + 22, { steps:5 });
    await page.mouse.up();
    await title("移动端回归");
    await log.locator('[data-message-id="answer"]').waitFor();
    await settle();
    await assertRestored("restore after eviction");
    // Simulate a throttled tab for this reload only. History can arrive
    // long before the next frame lets the viewport place its saved anchor.
    await page.evaluate(() => sessionStorage.setItem("slowFrames", "1"));
    await page.addInitScript(() => {
      if (!sessionStorage.getItem("slowFrames")) return;
      sessionStorage.removeItem("slowFrames");
      window.requestAnimationFrame = (callback) =>
        setTimeout(() => callback(performance.now()), 300);
      window.cancelAnimationFrame = (id) => clearTimeout(id);
    });
    await page.reload();
    await page.evaluate(() => setFixtureViewport({ height: 708 }));
    await title("移动端回归");
    await log.locator('[data-message-id="answer"]').waitFor();
    await settle();
    await assertRestored("restore after reload");
    await page.waitForTimeout(200);
    publishReply("follow-up");
    await active.locator(".timeline-jump").filter({hasText:"1 条新消息"}).waitFor();
    publishReply("follow-up");
    await settle();
    assert.match(await active.locator(".timeline-jump").innerText(), /1 条新消息/);
    await quick();
    await active.locator(".focus-switch").filter({hasText:"1 未读"}).waitFor();
    await quick();
    await click("跳到最新消息");
    await active.locator(".unread-boundary").waitFor({state:"detached"});
    await settle();
    assert((await distance()) <= 3);
    const notificationTarget = encodeURIComponent("one\0c");
    await page.goto("http://127.0.0.1:" + server.address().port + "/?layout=focus#orch-session=" + notificationTarget);
    await title("整理更新说明");
    await latest.waitFor();
    assert.equal(new URL(page.url()).hash, "");

    // A terminal Host mirror may precede many unloaded native pages.
    sessions.unshift(summary("long", "连续阅读", "one", -9000));
    await page.goto("http://127.0.0.1:" + server.address().port +
      "/?layout=focus&history=1#orch-session=" + encodeURIComponent("one\0long"));
    await title("连续阅读");
    const ids = () => log.locator("[data-message-id]").evaluateAll((nodes) => nodes.map(n => n.dataset.messageId));
    const middle = log.locator('[data-message-id="middle"]');
    await middle.waitFor({ state: "attached" });
    await settle();
    assert.deepEqual(await ids(), ["middle", "answer"]);
    assert.deepEqual(historyCursors, ["middle"]);
    assert((await distance()) <= 3, "loading sparse history must preserve following");
    const before = await log.evaluate((el) => {
      el.dispatchEvent(new Event("touchstart", { bubbles: true }));
      el.scrollTop = 90;
      el.dispatchEvent(new Event("scroll"));
      return el.querySelector('[data-message-id="middle"]').getBoundingClientRect().top;
    });
    await log.locator('[data-message-id="old-reply"]').waitFor({ state: "attached" });
    await settle();
    assert.deepEqual(historyCursors, ["middle", "before-middle"]);
    assert.deepEqual(await ids(), ["request", "old-reply", "middle", "answer"]);
    assert(Math.abs(await middle.evaluate(el => el.getBoundingClientRect().top) - before) <= 3,
      "loading an older page must preserve the visible message offset");
    await click("跳到最新消息");
    await settle();
    assert((await distance()) <= 3);
    assert.deepEqual(errors, []);
    console.log({
      focusLayout: true,
      engine,
      width,
      height,
      quickSwitches: 30,
      historyCursors,
      liveUpdates: updates.length,
      approval: true,
      pinned: true,
      paidModelRequests: 0,
    });
  } catch (e) {
    console.error(
      errors,
      await page
        .locator("body")
        .innerText()
        .then((t) => t.slice(0, 300)),
    );
    await snap("error");
    throw e;
  } finally {
    await browser.close();
    server.closeAllConnections();
    server.close();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
