#!/usr/bin/env node
'use strict';

const assert = require('assert');
const fs = require('fs');
const http = require('http');
const os = require('os');
const path = require('path');
const { spawnSync } = require('child_process');

const client = require('./openloop_client.js');
const { createNullServer } = require('./openloop_null_server.js');

async function testTargetGuard() {
  client.validateTarget('seckill', 'cap-openloop-app', 8081);
  client.validateTarget('null-calib', 'cap-openloop-null', 8099);

  assert.throws(() => client.validateTarget('seckill', '127.0.0.1', 8081));
  assert.throws(() => client.validateTarget('seckill', 'localhost', 8081));
  assert.throws(() => client.validateTarget('seckill', 'cap-openloop-app', 8080));
  assert.throws(() => client.validateTarget('null-calib', 'cap-openloop-app', 8081));
  assert.throws(() => client.validateTarget('other', 'cap-openloop-app', 8081));

  // CLI itself must fail closed on unapproved target
  const res = spawnSync(
    process.execPath,
    [path.join(__dirname, 'openloop_client.js'), '--mode=seckill', '--host=127.0.0.1', '--port=8081', '--rate=10', '--duration-sec=1'],
    { encoding: 'utf8' }
  );
  assert.strictEqual(res.status, 2, 'CLI must reject 127.0.0.1');
  assert.ok(res.stderr.includes('refusing unapproved target'));
}

function testPrerequisiteGateEnforcement() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'openloop-prereq-'));
  try {
    const manifestPath = path.join(tmpDir, 'manifest.json');
    const beforeOkPath = path.join(tmpDir, 'before.ok');
    const calibPath = path.join(tmpDir, 'calib_verdict.json');

    fs.writeFileSync(
      manifestPath,
      JSON.stringify({ project: 've-cap-openloop-demo01', config_fingerprint: 'fp123' }),
      'utf8'
    );
    fs.writeFileSync(
      beforeOkPath,
      JSON.stringify({ verdict: 'PASS', project: 've-cap-openloop-demo01', config_fingerprint: 'fp123' }),
      'utf8'
    );
    fs.writeFileSync(
      calibPath,
      JSON.stringify({ verdict: 'PASS', config_fingerprint: 'fp123', target_qps: 4000 }),
      'utf8'
    );

    const ok = client.verifySeckillPrerequisites({
      manifestPath,
      beforeOkPath,
      calibVerdictPath: calibPath,
      rate: 2000,
    });
    assert.strictEqual(ok.project, 've-cap-openloop-demo01');

    // Rate above calibration must fail
    assert.throws(
      () =>
        client.verifySeckillPrerequisites({
          manifestPath,
          beforeOkPath,
          calibVerdictPath: calibPath,
          rate: 5000,
        }),
      /target_qps=4000 < requested rate=5000/
    );

    // Mismatched config_fingerprint must fail
    fs.writeFileSync(
      calibPath,
      JSON.stringify({ verdict: 'PASS', config_fingerprint: 'wrong-fp', target_qps: 4000 }),
      'utf8'
    );
    assert.throws(
      () =>
        client.verifySeckillPrerequisites({
          manifestPath,
          beforeOkPath,
          calibVerdictPath: calibPath,
          rate: 2000,
        }),
      /config_fingerprint/
    );

    // CLI mode=seckill without before.ok/calib_verdict must fail closed even for pinned target
    const res = spawnSync(
      process.execPath,
      [
        path.join(__dirname, 'openloop_client.js'),
        '--mode=seckill',
        '--host=cap-openloop-app',
        '--port=8081',
        '--rate=2000',
        '--duration-sec=1',
        `--manifest=${manifestPath}`,
        `--before-ok=${path.join(tmpDir, 'missing-before.ok')}`,
        `--calib-verdict=${calibPath}`,
      ],
      { encoding: 'utf8' }
    );
    assert.strictEqual(res.status, 2, 'seckill CLI must fail closed without before.ok');
    assert.ok(res.stderr.includes('missing required before.ok'));
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

function testClassificationAndSplit() {
  assert.deepStrictEqual(client.splitRate(2000, 4), [500, 500, 500, 500]);
  assert.deepStrictEqual(client.splitRate(150, 8), [19, 19, 19, 19, 19, 19, 18, 18]);

  assert.deepStrictEqual(
    client.classifyResponse(200, '{"code":200,"message":"抢券成功 订单号：987654321"}'),
    { cat: 'success', orderId: '987654321' }
  );
  assert.deepStrictEqual(
    client.classifyResponse(200, '{"code":200,"message":"抢券成功"}'),
    { cat: 'success_no_id', orderId: null }
  );
  assert.deepStrictEqual(client.classifyResponse(429, 'too many'), { cat: 'rate_limited', orderId: null });
  assert.deepStrictEqual(client.classifyResponse(500, 'err'), { cat: 'http_500', orderId: null });
}

async function testInProcessNullServerSmoke() {
  const srv = createNullServer();
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const { port } = srv.address();
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'openloop-client-test-'));
  const idsOut = path.join(tmpDir, 'confirmed_p0.txt');
  const uncertainOut = path.join(tmpDir, 'uncertain_p0.txt');
  const failedOut = path.join(tmpDir, 'failed_p0.txt');

  try {
    const startEpochMs = Date.now() + 150;
    const rep = await client.runLoad({
      mode: 'null-calib',
      host: '127.0.0.1',
      port,
      lanes: 16,
      durationSec: 1.0,
      rate: 100,
      procId: 0,
      startEpochMs,
      idsOut,
      uncertainOut,
      failedOut,
    });
    assert.strictEqual(rep.schema_version, 'openloop-client-v3');
    assert.strictEqual(rep.window_start_epoch_ms, startEpochMs);
    assert.strictEqual(rep.window_end_epoch_ms, startEpochMs + 1000);
    assert.ok(rep.actual_start_epoch_ms >= startEpochMs - 5);
    assert.ok(rep.actual_finish_epoch_ms >= rep.actual_start_epoch_ms);
    assert.strictEqual(rep.planned_slots, 100);
    assert.ok(rep.written_total > 0 && rep.written_total <= 100);
    assert.ok(rep.written_in_window > 0 && rep.written_in_window <= rep.written_total);
    assert.ok(rep.accepted_in_window > 0 && rep.accepted_in_window <= rep.accepted_total);
    assert.strictEqual(rep.written_total, rep.completed_total);
    assert.strictEqual(rep.accepted_total, rep.confirmed_ids_count);
    assert.strictEqual(rep.uncertain_count, 0);
    assert.strictEqual(rep.failed_count, 0);
    assert.ok(Array.isArray(rep.window_series) && rep.window_series.length >= 1);
  for (const row of rep.window_series) {
    assert.strictEqual(typeof row.mono_t_sec, 'number', 'every window_series row must include mono_t_sec');
    assert.ok(Number.isFinite(row.mono_t_sec) && row.mono_t_sec >= 0, 'mono_t_sec must be finite non-negative');
  }
    assert.ok(typeof rep.client_cpu_pct === 'number' && Number.isFinite(rep.client_cpu_pct));
    assert.ok(typeof rep.client_event_loop_p99_ms === 'number' && Number.isFinite(rep.client_event_loop_p99_ms));
    assert.ok(rep.max_in_flight >= 1 && rep.max_in_flight <= 16);
    assert.strictEqual(rep.latency_semantics, 'slot_to_http_response_only_not_order_persistence');

    const confirmedLines = fs.readFileSync(idsOut, 'utf8').trim().split('\n').filter(Boolean);
    assert.strictEqual(confirmedLines.length, rep.accepted_total);
    assert.ok(confirmedLines[0].includes('\t50000000'));
  } finally {
    srv.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

async function testUncertainAndFailedRecording() {
  let n = 0;
  const srv = http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      if (req.method === 'GET') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{}');
        return;
      }
      n++;
      if (n === 1) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"message":"抢券成功 订单号：1001"}');
      } else if (n === 2) {
        // Missing order ID -> must be classified as uncertain, NOT confirmed
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"message":"抢券成功"}');
      } else if (n === 3) {
        res.writeHead(429, { 'Content-Type': 'text/plain' });
        res.end('rate limited');
      } else {
        res.writeHead(500, { 'Content-Type': 'text/plain' });
        res.end('server error');
      }
    });
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const { port } = srv.address();
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'openloop-client-err-'));
  const idsOut = path.join(tmpDir, 'confirmed_p0.txt');
  const uncertainOut = path.join(tmpDir, 'uncertain_p0.txt');
  const failedOut = path.join(tmpDir, 'failed_p0.txt');

  try {
    const rep = await client.runLoad({
      mode: 'seckill',
      host: '127.0.0.1',
      port,
      lanes: 4,
      durationSec: 0.25,
      rate: 20,
      procId: 0,
      idsOut,
      uncertainOut,
      failedOut,
    });
    assert.strictEqual(rep.confirmed_ids_count, 1);
    assert.ok(rep.uncertain_count >= 2, 'success_no_id and http_500 must be uncertain');
    assert.strictEqual(rep.failed_count, 1, '429 must be recorded in failed');
  } finally {
    srv.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

async function testMonotonicWindowAndClockDriftTelemetry() {
  // Verify written_in_window uses monotonic deadlineNs (never counts tail after deadlineNs)
  // and emits mono_elapsed_ms / wall_elapsed_ms / clock_drift_ms / written_in_wall_window.
  const srv = http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      if (req.method === 'GET') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{}');
        return;
      }
      // Deliberate 80ms response delay so responses near window end finish in tail
      setTimeout(() => {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"message":"抢券成功 订单号：2001"}');
      }, 80);
    });
  });
  await new Promise((resolve) => srv.listen(0, '127.0.0.1', resolve));
  const { port } = srv.address();
  try {
    const rep = await client.runLoad({
      mode: 'null-calib',
      host: '127.0.0.1',
      port,
      lanes: 16,
      durationSec: 0.2,
      rate: 40,
      procId: 0,
      skipWarmup: true,
    });
    assert.strictEqual(rep.written_window_clock, 'monotonic_hrtime_same_as_deadlineNs');
    assert.ok(Number.isFinite(rep.mono_elapsed_ms) && rep.mono_elapsed_ms > 0);
    assert.ok(Number.isFinite(rep.wall_elapsed_ms) && rep.wall_elapsed_ms > 0);
    assert.ok(Number.isFinite(rep.clock_drift_ms) && Math.abs(rep.clock_drift_ms) < 200);
    assert.ok(Number.isFinite(rep.written_in_wall_window));
    // Tail responses finishing after deadlineNs must NOT be counted as accepted_in_window
    assert.ok(rep.accepted_in_window <= rep.accepted_total);
    assert.ok(rep.accepted_in_window < rep.accepted_total, 'tail responses after deadlineNs must stay outside accepted_in_window');
    assert.ok(rep.written_in_window <= rep.written_total);
    assert.strictEqual(rep.window_series.at(-1).accepted_cum, rep.accepted_in_window);
    assert.strictEqual(rep.window_series.at(-1).written_cum, rep.written_in_window);
    assert.ok(rep.window_series.at(-1).mono_t_sec >= 0.2);
    assert.ok(rep.actual_finish_offset_us > 200000);
    assert.ok(Array.isArray(rep.window_series) && rep.window_series.length >= 1);
  } finally {
    srv.close();
  }
}

async function testQpcSocketReceipts() {
  // Single loopback request on the in-process fixture. No Compose target.
  const srv = createNullServer();
  await new Promise(resolve => srv.listen(0, '127.0.0.1', resolve));
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'qpc-test-'));
  const events = [];
  const send = process.send;
  const listeners = process.listeners('message');
  try {
    process.send = msg => {
      if (msg === 'ready') {
        process.emit('message', 0);
        process.emit('message', 'stop');
      } else events.push(msg);
    };
    const report = await client.runLoad({
      qpc: true, mode: 'null-calib', host: '127.0.0.1', port: srv.address().port,
      lanes: 1, durationSec: 0.002, rate: 500, skipWarmup: true,
      idsOut: path.join(dir, 'ids'), uncertainOut: path.join(dir, 'unknown'), failedOut: path.join(dir, 'fail'),
    });
    assert.deepStrictEqual(events, [[0, 'w', 50000000], [0, 'success', [200, '1']]]);
    assert.strictEqual(report.accepted_total, 1);
    assert.strictEqual(fs.readFileSync(path.join(dir, 'ids'), 'utf8'), '1\t50000000\n');
  } finally {
    for (const handler of process.listeners('message')) {
      if (!listeners.includes(handler)) process.off('message', handler);
    }
    if (send) process.send = send;
    else delete process.send;
    srv.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

async function testWallStepsWithScriptedRequest() {
  const { EventEmitter } = require('events');
  const saved = [Date.now, process.hrtime.bigint, http.request];
  try {
    for (const jump of [1909, -1980]) {
      for (const sent of [999, 1000, 1001]) {
        let ms = 0;
        Date.now = () => 1700000000000 + ms + (ms ? jump : 0);
        process.hrtime.bigint = () => BigInt(10000 + ms) * 1000000n;
        http.request = (_, respond) => {
          const req = new EventEmitter();
          req.end = () => {
            ms = sent;
            req.emit('finish');
            ms = 1010;
            const res = new EventEmitter();
            res.statusCode = 200;
            respond(res);
            res.emit('data', Buffer.from('{"message":"抢券成功 订单号：12345"}'));
            res.emit('end');
          };
          return req;
        };
        const r = await client.runLoad({
          mode: 'null-calib', lanes: 1, rate: 1, durationSec: 1, skipWarmup: true,
        });
        assert.strictEqual(r.clock_drift_ms, jump);
        assert.strictEqual(r.written_total, 1);
        assert.strictEqual(r.written_in_window, Number(sent < 1000));
        assert.strictEqual(r.accepted_total, 1);
        assert.strictEqual(r.accepted_in_window, 0);
        assert.strictEqual(r.window_series.at(-1).accepted_cum, 0);
        assert.strictEqual(r.window_series.at(-1).written_cum, Number(sent < 1000));
        assert.strictEqual(r.window_series.at(-1).ts_epoch_ms, 1700000001010 + jump);
      }
    }
  } finally {
    [Date.now, process.hrtime.bigint, http.request] = saved;
  }
}

function testClockStreamAndWindowEdges() {
  // No target or sockets. Exercise the same stdin protocol with a stub fleet.
  const child = spawnSync(process.execPath, ['-e', `
    const { clockStream } = require('./openloop_client.js');
    clockStream(100, async (epoch, origin) => {
      if (typeof origin !== 'bigint' || !Number.isInteger(epoch)) throw Error('bad clock origin');
    });
  `], { cwd: __dirname, input: 'start\nstamp\njoin\nstamp\n', encoding: 'utf8', timeout: 5000 });
  assert.strictEqual(child.status, 0, child.stderr);
  const lines = child.stdout.trim().split(/\r?\n/);
  assert.strictEqual(lines[0], 'ready');
  assert.strictEqual(lines[3], 'done');
  const [anchor, first, last] = [1, 2, 4].map(i => JSON.parse(lines[i]));
  assert.strictEqual(anchor.t_us, -100000);
  assert.strictEqual(anchor.origin_ns, first.origin_ns);
  assert.strictEqual(anchor.origin_ns, last.origin_ns);
  assert.ok(first.t_us >= anchor.t_us && last.t_us >= first.t_us);
  assert.deepStrictEqual([9n, 10n, 19n, 20n].map(t => client.inWindow(t, 10n, 20n)),
    [false, true, true, false]);
}

(async () => {
  await testQpcSocketReceipts();
  await testWallStepsWithScriptedRequest();
  testClockStreamAndWindowEdges();
  await testTargetGuard();
  testPrerequisiteGateEnforcement();
  testClassificationAndSplit();
  await testInProcessNullServerSmoke();
  await testUncertainAndFailedRecording();
  await testMonotonicWindowAndClockDriftTelemetry();
  console.log('test_openloop_client.js: ALL 9 TESTS PASSED');
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
