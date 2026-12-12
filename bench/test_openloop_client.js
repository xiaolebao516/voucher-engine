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
    const rep = await client.runLoad({
      mode: 'null-calib',
      host: '127.0.0.1',
      port,
      lanes: 16,
      durationSec: 0.4,
      rate: 100,
      procId: 0,
      idsOut,
      uncertainOut,
      failedOut,
    });
    assert.strictEqual(rep.planned_slots, 40);
    assert.ok(rep.written_total > 0 && rep.written_total <= 40);
    assert.strictEqual(rep.written_total, rep.completed_total);
    assert.strictEqual(rep.accepted_total, rep.confirmed_ids_count);
    assert.strictEqual(rep.uncertain_count, 0);
    assert.strictEqual(rep.failed_count, 0);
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

(async () => {
  await testTargetGuard();
  testClassificationAndSplit();
  await testInProcessNullServerSmoke();
  await testUncertainAndFailedRecording();
  console.log('test_openloop_client.js: ALL 4 TESTS PASSED');
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
