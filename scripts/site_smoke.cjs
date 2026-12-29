const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');
const { chromium } = require('playwright');
const root = path.resolve('deploy/cloudflare/orchestral-site/public');
const server = http.createServer((req, res) => {
  const file = path.join(root, req.url === '/' ? 'index.html' : req.url.slice(1));
  if (!file.startsWith(root + path.sep) || !fs.existsSync(file)) { res.writeHead(404); return res.end('Not found'); }
  const types = { '.html': 'text/html', '.css': 'text/css', '.js': 'text/javascript', '.svg': 'image/svg+xml' };
  res.setHeader('content-type', types[path.extname(file)] || 'text/plain');
  res.end(fs.readFileSync(file));
});
(async () => {
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  const url = `http://127.0.0.1:${server.address().port}`;
  const browser = await chromium.launch({ channel: process.env.PWA_SMOKE_CHANNEL || 'chrome', headless: true });
  try {
    const context = await browser.newContext({ permissions: ['clipboard-read', 'clipboard-write'], viewport: { width: 1440, height: 1000 } });
    const page = await context.newPage();
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    // UI behavior must remain testable when optional remote media is unavailable.
    // Verify public video bytes, playback and seeking against the deployed CDN separately.
    await page.route('https://ferrum-downloads.pandaailabs.com/**', route => route.abort());
    let releaseResponse = { status: 404, body: '{}' };
    await page.route('https://api.github.com/**', route => route.fulfill(releaseResponse));
    await page.goto(url);
    const release = page.locator('#release-status');
    const fallback = await release.textContent();
    assert.doesNotMatch(fallback, /v\d+\.\d+\.\d+/);
    const upgrade = await page.locator('#installer-availability').textContent();
    assert.match(upgrade, /back up/i);
    const downloads = 'https://github.com/sizzlecar/orchestral/releases/latest';
    assert.equal(await release.locator('a').getAttribute('href'), downloads);
    await page.screenshot({ path: process.env.SITE_SCREENSHOT || '/tmp/orchestral-site-desktop.png', fullPage: true });
    await page.locator('#tab-windows').click();
    assert.equal(await page.locator('#panel-windows').isVisible(), true);
    await page.locator('[data-copy="install-windows"]').click();
    assert.equal(await page.evaluate(() => navigator.clipboard.readText()), 'irm https://orch.pandaailabs.com/install.ps1 | iex');
    await page.locator('#tab-windows').focus();
    await page.keyboard.press('ArrowLeft');
    assert.equal(await page.locator('#tab-unix').getAttribute('aria-selected'), 'true');
    for (const width of [390, 320]) {
      await page.setViewportSize({ width, height: 844 });
      assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true, `horizontal overflow at ${width}px`);
    }
    await page.screenshot({ path: '/tmp/orchestral-site-mobile.png', fullPage: true });
    const targets = ['aarch64-apple-darwin.tar.gz', 'x86_64-apple-darwin.tar.gz', 'x86_64-unknown-linux-gnu.tar.gz', 'x86_64-pc-windows-msvc.zip'];
    const tag = 'v1.2.3';
    const assets = targets.flatMap(target => ['', '.sha256'].map(suffix => ({ name: `orchestral-${tag}-${target}${suffix}` })));
    const published = { tag_name: tag, draft: false, prerelease: false, assets };
    // A missing checksum must keep the fallback even when all archives exist.
    releaseResponse = { json: { ...published, assets: assets.slice(0, -1) } };
    await page.reload({ waitUntil: 'networkidle' });
    assert.equal(await release.textContent(), fallback);
    releaseResponse = { json: published };
    await page.reload();
    await release.filter({ hasText: tag }).waitFor();
    assert.equal(await release.locator('a').getAttribute('href'), downloads);
    assert.equal(await page.locator('#installer-availability').textContent(), upgrade);
    assert.deepEqual(errors, []);
    console.log('Website checks passed: release states, tabs, keyboard, copy, desktop and narrow mobile.');
  } finally { await browser.close(); }
})().catch(error => { console.error(error); process.exitCode = 1; }).finally(() => server.close());
