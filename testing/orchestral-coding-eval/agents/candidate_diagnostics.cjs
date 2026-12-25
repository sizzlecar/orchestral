// Offline CLI regression check. Usage: node candidate_diagnostics.cjs NEW [BASELINE]
const assert = require('node:assert/strict');
const { execFile } = require('node:child_process');
const { createHash } = require('node:crypto');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const command = args => ['exec_command', args];
const done = 'Completed.';

async function run(binary, verify, actions, input) {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'orch-diag-'));
  const results = [];
  let error, step = 0;
  const server = http.createServer(async (req, res) => {
    try {
      if (req.url.endsWith('/models')) {
        res.writeHead(200, {'content-type': 'application/json'});
        return res.end(JSON.stringify({data: [{id: 'local-test'}]}));
      }
      assert.ok(req.url.endsWith('/chat/completions'));
      let raw = '';
      for await (const chunk of req) raw += chunk;
      const tools = JSON.parse(raw).messages.filter(m => m.role === 'tool');
      assert.equal(tools.length, step);
      if (step) {
        const envelope = JSON.parse(tools.at(-1).content.split('\n')[0]);
        assert.ok(envelope.is_error === undefined || envelope.is_error === false);
        results.push(envelope.result);
      }
      assert.ok(step <= actions.length);
      const action = actions[step];
      const delta = {content: done};
      if (action) {
        const [name, args] = typeof action === 'function' ? action(results.at(-1)) : action;
        delete delta.content;
        delta.tool_calls = [{index: 0, id: 'call-' + step, type: 'function',
          function: {name, arguments: JSON.stringify(args)}}];
      }
      step++;
      const choice = {delta, finish_reason: action ? 'tool_calls' : 'stop'};
      res.writeHead(200, {'content-type': 'text/event-stream'});
      res.end('data: ' + JSON.stringify({choices: [choice]}) + '\n\ndata: [DONE]\n\n');
    } catch (err) {
      error ??= err;
      res.writeHead(400).end();
    }
  });
  try {
    if (input) fs.writeFileSync(path.join(cwd, 'input.txt'), input);
    await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
    const args = ['--base-url', 'http://127.0.0.1:' + server.address().port, '--no-mcp', '--no-skills'];
    if (verify) args.push('--verify', verify);
    const result = await new Promise(resolve => execFile(binary, [...args, 'Check workspace'], {
      cwd, timeout: 20000, env: {HOME: cwd, ORCHESTRAL_HOME: path.join(cwd, 'config'),
        PATH: '/usr/bin:/bin', OPENAI_API_KEY: 'local-fixture'}
    }, (err, stdout, stderr) => resolve({code: err?.code ?? 0, stdout, stderr})));
    if (error) throw error;
    assert.equal(step, actions.length + 1, result.stderr);
    if (input) assert.equal(fs.readFileSync(path.join(cwd, 'runs'), 'utf8'), '1');
    return {...result, results};
  } finally {
    server.closeAllConnections();
    server.close();
    fs.rmSync(cwd, {recursive: true, force: true});
  }
}

async function check(file, baseline) {
  const binary = path.resolve(file);
  fs.accessSync(binary, fs.constants.X_OK);
  const sleep = 'sleep 1';
  const pending = command({cmd: sleep, yield_time_ms: 10});
  const background = command({cmd: sleep, session: {kind: 'background', return_after_ms: 1}});
  for (const [reason, verify, steps] of [
    ['verification_pending', sleep, [pending]],
    ['verification_stale', 'true', [background, command({cmd: 'true'})]],
  ]) {
    const r = await run(binary, verify, steps);
    assert.equal(r.code, 1);
    assert.ok(!r.stdout.includes(done));
    assert.ok(r.stderr.includes(reason));
    if (steps.length > 1) assert.equal(r.results[1].exit_code, 0);
    const id = r.results[0].session_id;
    assert.equal(r.results[0].alive, true);
    assert.ok(Number.isSafeInteger(id));
    assert.equal(/session_id=(\d+)/.exec(r.stderr)?.[1], baseline ? undefined : String(id));
  }
  const terminal = await run(binary, sleep, [pending,
    r => ['write_stdin', {session_id: r.session_id, chars: '', yield_time_ms: 3000}]]);
  assert.equal(terminal.code, 0);
  assert.equal(terminal.results[1].exit_code, 0);
  assert.equal(terminal.stdout.trim(), done);

  const previews = [];
  const marker = 'expected 41, received 42';
  const input = 'prefix\n'.repeat(850) + marker + '\n' + 'x'.repeat(290) + 'end';
  for (const [side, exit] of [['stdout', 17], ['stderr', 17], ['stdout', 0]]) {
    const reverse = side === 'stderr';
    const cmd = 'printf 1 >> runs; cat input.txt' + (reverse ? ' >&2' : '') +
      '; printf diagnostic' + (reverse ? '' : ' >&2') + '; exit ' + exit;
    const r = await run(binary, null, [
      command({cmd, max_output_tokens: 512, wait_mode: 'completion', yield_time_ms: 10000}),
      a => ['artifact_read', {artifact_ref: a.artifact.artifact_ref, offset: 0, max_bytes: 16384}],
    ], input);
    assert.equal(r.code, 0);
    const [a, page] = r.results;
    assert.equal(a.kind, 'artifact');
    assert.equal(page.complete, true);
    assert.equal(page.offset, 0);
    assert.equal(page.next_offset, a.byte_size);
    assert.equal(page.artifact_ref, a.artifact.artifact_ref);
    assert.deepEqual(page.digest, a.artifact.digest);
    assert.equal(page.digest, sha(page.content));
    assert.equal(Buffer.byteLength(page.content), a.byte_size);
    const output = JSON.parse(page.content);
    assert.equal(output.exit_code, exit);
    assert.equal(output.dropped_bytes, 0);
    assert.equal(output.stdout, reverse ? 'diagnostic' : input);
    assert.equal(output.stderr, reverse ? input : 'diagnostic');
    assert.ok(a.summary.includes('exit_code=' + exit));
    assert.ok(a.summary.includes('diagnostic') && a.summary.includes('end'));
    assert.equal(a.summary.includes(marker), !baseline && exit !== 0, a.summary);
    previews.push(a.summary);
  }
  return {sha256: sha(fs.readFileSync(binary)), previews};
}

(async () => {
  const [, , file, prior] = process.argv;
  assert.ok(file, 'Usage: node candidate_diagnostics.cjs NEW [BASELINE]');
  const current = await check(file, false);
  const old = prior && await check(prior, true);
  if (old) {
    assert.equal(current.previews[2], old.previews[2]);
    old.previews.forEach((s, i) => assert.ok(current.previews[i].startsWith(s)));
  }
  console.log(JSON.stringify({candidate: current.sha256, baseline: old?.sha256,
    session_ids: 2, observed_exit: 1, recovered_failures: 2, success_control: 1,
    intact_archives: 3, preserved_prefixes: old ? 3 : null}, null, 2));
})().catch(error => { console.error(error); process.exitCode = 1; });
