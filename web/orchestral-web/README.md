# Orchestral Web

The mobile control surface is a Dioxus 0.7 WebAssembly application. It consumes
the existing `/api/v1` Host API; browser rendering is not coupled to runtime or
model-provider code.

Phones open one full-height conversation. The bottom shortcut swaps the
two live sessions in place. Long press and slide onto a row, or tap the clock
button to choose up to five pinned, favorite, and recently visited sessions.
**全部** lists all sources, and **···** contains
pinning, model controls, session actions, and settings. Pinning reserves one
of the two live slots. **添加到常用** prioritizes additional sessions without
opening extra connections. Recents, favorites, drafts, message identifiers,
and reading offsets use tab session storage. The reader retains up to 32
positions and 64 read boundaries. Live unread counts cover the two open sessions.
A streamed reply counts once per message identity.
Return inserts a newline. Tap the arrow or press Command+Return to send.
Requests open in a separate sheet with the owning conversation's name.

The layout is chosen on initial load so rotating a phone or opening a keyboard
does not recreate either session. Widths below 860 CSS pixels and short touch
screens use the phone layout. Wide screens use two stacked panes with source
tabs. Open `?layout=split` or `?layout=focus` to override this choice.

Scrolling up pauses following. Scrolling to the bottom or tapping **最新消息**
resumes it. A history response cannot restore an anchor from before a later
jump. Overlapping native snapshots retain the already loaded prefix. If a
bounded snapshot does not overlap after reconnecting, **补齐中间的消息** loads
the missing page at the gap while preserving the oldest pagination cursor.

A new conversation follows the latest message after layout commits. On return,
the phone restores the first visible message and its offset, requesting up to
four older pages if needed. A gesture cancels restoration. Built-in
Orch sessions initially load their latest 20 Runs, newest first, while displaying
them chronologically. Earlier Runs are loaded on demand with the reading position
preserved. Run event streams remain complete for correct protocol reduction.

For external sessions, the browser connects to live updates after the snapshot.
The native history cursor sets the reading boundary. A finished Host Run
whose anchor is outside the loaded history waits for its page. Active inputs
and steers stay visible while the provider catches up.
On phones, an opening page with fewer than two messages fetches one adjacent
page in the background. Scrolling up near the top loads an earlier page and
preserves the visible message position. **加载更早记录** remains available for
short pages and manual retries.
Hosts advertising `X-Orchestral-Event-Batch` serve up to 12 terminal journals
per authenticated `POST /api/v1/agent-session/events`. Missing, mismatched,
and over-budget pages fall back to individual reads.
The browser replays the event journal even
when the snapshot includes a finished Run. A matching terminal view and event
cursor save a second request for the Run. Active or changed Runs are refreshed.

For gateway sessions, the PWA sends `X-Orchestral-Attachment-Fallback: same-origin`
on snapshot and session stream reads. The Host waits up to 250 ms for direct
links per snapshot or event. The authenticated attachment Worker must serve
`/api/v1/attachments/{id}` for previews and downloads while links are pending.
The Host shares successful lookups across reads for up to ten minutes, subject
to link expiry. Device-token clients retain the full five-second lookup window.
Submission checks always use the configured resolver directly.

In split mode, each pane's **模型** button opens its model and reasoning settings.
Orch lists the current service's models and configured profiles, and accepts a
custom model ID. External Agents expose their own supported options through
session actions. Applying a change preserves conversation history and affects
subsequent requests; active tasks must finish first. Each pane remains independent.
Codex resolves `default` from its native model catalog. Claude SDK preferences
survive Host restarts; existing native Claude terminals keep their own settings
and must be changed in that terminal. Orch selections survive page refreshes and
are recovered from Run provenance after the next request; selections made before
any request are held by the running Host. Existing Orchestral terminals must be
restarted with the updated binary to expose these controls.

When the page is hidden or leaves the foreground, browser session and Run
streams pause. Host-owned execution continues. Returning to the page refreshes
native history and resumes observation without clearing drafts or loaded history.
Idle status badges are static, and unchanged heartbeat snapshots use HTTP ETags.

### Diagnosing session refreshes

For `GET /api/v1/agent-session`, group the Host's `HTTP request completed` records
by `session_fp`. The PWA sends an optional `X-Orchestral-Snapshot` hint, logged
as `client_snapshot`. An `initial` read or a history `page` uses a full response.
Each pane keeps the initial snapshot's ETag for the first heartbeat or fallback
poll. A refresh sends `strong` or `weak` when it sends `If-None-Match`, or `none`
when the latest successful snapshot lacked a validator. Loading older pages and
checking a pending request leave the latest page's ETag intact. A dash means
the client hint was absent.

Compare the hint with `if_none_match_kind` on the Host. A strong or weak hint
with a missing header points to header loss between request construction and
the Host. Repeated `none` hints mean the PWA had no validator to send.
Compare `if_none_match_fp` with `etag_fp` for a single tag. For multiple tags
the Host reports the matching candidate or the first candidate on a miss.
The fingerprints omit the weak prefix and are for log correlation only.
The Host compares the full opaque tags and returns 304 on a match.
`snapshot_bytes` counts the encoded snapshot before the conditional response,
so a 304 can have a nonzero size here while sending an empty body.

## Boundaries

- `state.rs` is the deterministic reducer and timeline projection.
- `sse.rs` is a byte-oriented, platform-neutral SSE parser.
- `browser/` owns HTTP, IndexedDB, browser APIs, and stream lifecycle effects.
- `components/` owns Dioxus presentation components.
- `public/` contains PWA metadata and the service worker.
- `dist/` is the release bundle embedded by `orchestral-cli`; do not edit it by
  hand.

## Development

```sh
cargo test --locked -p orchestral-web
cargo check --locked -p orchestral-web --target wasm32-unknown-unknown --features web
cd web/orchestral-web && dx serve --web
```

Refresh the release bundle after changing Rust, CSS, or public assets:

```sh
cargo install dioxus-cli --version 0.7.9 --locked
rustup target add wasm32-unknown-unknown
scripts/build_web.sh
```

The build script uses `Cargo.lock`, disables release DWARF before `wasm-opt`,
and replaces stale hashed assets in `dist/`.

## Browser regression smoke

After rebuilding, install the pinned browser test dependencies with Node.js 22+:

```sh
npm ci --prefix scripts --ignore-scripts
(cd scripts && npx playwright install chromium webkit)
export NODE_PATH="$PWD/scripts/node_modules"
export PWA_SMOKE_CHANNEL=chromium
```

Run from the repository root:

```sh
node scripts/pwa_focus_smoke.cjs
PWA_SMOKE_ENGINE=chromium PWA_SMOKE_WIDTH=320 node scripts/pwa_focus_smoke.cjs
node scripts/pwa_browser_smoke.cjs
node scripts/pwa_local_host_smoke.cjs
node scripts/pwa_dual_session_smoke.cjs
PWA_SMOKE_ENGINE=webkit node scripts/pwa_dual_session_smoke.cjs
node scripts/pwa_history_sync_smoke.cjs
node scripts/pwa_power_smoke.cjs
PWA_SMOKE_ENGINE=webkit node scripts/pwa_power_smoke.cjs
node scripts/pwa_model_controls_smoke.cjs
node scripts/pwa_discovery_failure_smoke.cjs
node scripts/pwa_draft_smoke.cjs
node scripts/pwa_mobile_layout_smoke.cjs
PWA_SMOKE_ENGINE=webkit node scripts/pwa_mobile_layout_smoke.cjs
PWA_SMOKE_WIDTH=320 node scripts/pwa_browser_smoke.cjs
PWA_SMOKE_SW=1 node scripts/pwa_browser_smoke.cjs
PWA_SMOKE_SW=1 node scripts/pwa_image_message_smoke.cjs
PWA_SMOKE_SW=1 PWA_SMOKE_WIDTH=320 node scripts/pwa_image_message_smoke.cjs
```

Set `NODE_PATH` if Playwright is installed outside the repository, or
`PWA_SMOKE_CHANNEL` to use another installed Chromium channel. The smoke serves
the real release bundle with an isolated HTTP fixture on a random loopback
port. It checks ambiguous submission retry, stable identity, message ordering,
approval visibility and retry, per-session drafts, IME Enter, offline editing,
and mobile layout. Screenshots are written to `target/pwa-smoke/`.

The focus smoke checks the default phone layout in WebKit with a simulated
visual viewport, including cross-source switching, IME, selection, draft
isolation, file diffs, approval routing, delayed pagination, and stream bursts.
The original two-pane tests use the split layout override on narrow screens.

The draft smoke verifies that storage failures preserve in-memory drafts and
that uploads completing after a session moves between panes remain visible.
The split layout fixture checks measured reading space, one shared composer,
keyboard viewport resize/scroll, sending-target transfer, and rotation in
Chromium and WebKit. It simulates viewport events rather than a physical keyboard.

The history-sync smoke advances the native transcript without sending a session
event, while the SSE connection continues receiving heartbeats. It checks that
bounded snapshot reconciliation restores intermediate and final replies, retries
a failed read, preserves loaded older pages, and backfills after reconnection.

The power smoke checks that unchanged snapshots return 304, hidden panes
detach their streams and stop polling, and foreground restoration preserves
history and drafts. Chromium also reports idle style and CPU counters via CDP.

The image-message smoke uploads real image bytes and reconciles the local
preview, HTTP acknowledgement, durable input event, refreshed signed attachment
links, and native transcript echo. It verifies one bubble per submission,
distinct identities for intentionally repeated content, and working drawer
interaction after sending and refreshing the session. Duplicate timeline keys
previously caused a Dioxus `invalid key` panic that disabled page interaction.

The fixture never connects to a real Host or model. By default service workers
are disabled so the smoke tests the bundle just built. `PWA_SMOKE_SW=1` enables
the real worker, simulates a release while the page stays open, and checks
foreground update detection, the explicit refresh action, and preservation of
drafts in multiple sessions. Device-specific suspend/resume still needs device
testing.

The model-controls smoke verifies per-session model and reasoning changes for
both built-in Orch and declared external Agent actions, failure/retry, refreshed
reasoning choices after model selection, and mobile overflow. It makes no paid
model requests.

The discovery-failure smoke keeps built-in session listing unavailable while
external discovery and session creation recover independently. Failed capability
reads show an error and retry, preserve previously confirmed capabilities, and
are never presented as unsupported session creation.

## Task notifications

In the installed phone app, use **··· → 设置 → 任务通知** to opt in or out.
On iPhone, launch from the Home Screen on iOS 16.4 or later. The browser asks
for permission on the explicit enable action. No conversation text, tool output,
or session title is included. Tapping opens the session without reloading an
existing window. Only sessions available in the current catalog can open directly.

The Host stores a private VAPID key and subscriptions beside its registry in
`<state-file>.push.json` after subscription. Keep this file private. Delivery
supports Apple Web Push, FCM, and Mozilla endpoints. Subscriptions are scoped to
a paired device or a verified gateway subject. Only newly started or steered
Host Runs from that identity trigger alerts for completion, failure, or blocking
requests. Passive native history, local terminal forwarding and independent
native input actions do not arm notifications. In-flight watches are in memory.
Delivery is best effort and does not block Run execution.

Run `node scripts/pwa_mobile_delivery_smoke.cjs` from the repository root
to exercise the release bundle with a stalled batch and mocked push provider.
