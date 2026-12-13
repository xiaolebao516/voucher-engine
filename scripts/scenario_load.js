#!/usr/bin/env node
'use strict';
/**
 * Flexible open-loop load generator for S1-S5 multi-scenario regression:
 * Modes:
 *   --mode unique     : unique users starting at --user-base
 *   --mode dup-storm  : --unique-users users each hit --hits-per-user times (shuffled/interleaved)
 *   --mode mixed      : --unique-users unique requests + --dup-extra duplicate hits interleaved
 * Optional concurrent verifier:
 *   --verify-rate N --verify-count M --verify-delay-ms D (verifies confirmed orderIds concurrently!)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');

const args = {};
for (let i = 2; i < process.argv.length; i += 2) {
  args[process.argv[i].replace(/^--/, '')] = process.argv[i + 1];
}

const MODE = args.mode || 'unique';
const RATE = parseInt(args.rate || '4000', 10);
const TOTAL = parseInt(args.total || '20000', 10);
const USER_BASE = parseInt(args['user-base'] || '500000000', 10);
const UNIQUE_USERS = parseInt(args['unique-users'] || '500', 10);
const HITS_PER_USER = parseInt(args['hits-per-user'] || '40', 10);
const DUP_EXTRA = parseInt(args['dup-extra'] || '5000', 10);
const LANES = parseInt(args.lanes || '512', 10);
const VERIFY_COUNT = parseInt(args['verify-count'] || '0', 10);
const VERIFY_DELAY_MS = parseInt(args['verify-delay-ms'] || '1500', 10);
const OUT_DIR = args['out-dir'] || '/out';
const HOST = 'cap-openloop-app';
const PORT = 8081;

fs.mkdirSync(OUT_DIR, { recursive: true });

function extractOrderId(body) {
  const m = body && body.indexOf('订单号：');
  if (m >= 0) {
    const r = body.slice(m + 4).match(/^(\d+)/);
    if (r) return r[1];
  }
  return null;
}

// Build user sequence deterministically
const userIds = [];
if (MODE === 'unique') {
  for (let i = 0; i < TOTAL; i++) userIds.push(USER_BASE + i);
} else if (MODE === 'dup-storm') {
  // Interleave rounds so all unique users get hammered concurrently
  for (let h = 0; h < HITS_PER_USER; h++) {
    for (let u = 0; u < UNIQUE_USERS; u++) {
      userIds.push(USER_BASE + u);
    }
  }
} else if (MODE === 'mixed') {
  for (let u = 0; u < UNIQUE_USERS; u++) userIds.push(USER_BASE + u);
  for (let d = 0; d < DUP_EXTRA; d++) userIds.push(USER_BASE + (d % UNIQUE_USERS));
  // Deterministic Fisher-Yates shuffle
  let seed = 20261214;
  for (let i = userIds.length - 1; i > 0; i--) {
    seed = (seed * 1664525 + 1013904223) >>> 0;
    const j = seed % (i + 1);
    const tmp = userIds[i]; userIds[i] = userIds[j]; userIds[j] = tmp;
  }
}

const totalSlots = userIds.length;
const agent = new http.Agent({ keepAlive: true, maxSockets: LANES + 128 });
const confStream = fs.createWriteStream(path.join(OUT_DIR, 'confirmed.txt'), { highWaterMark: 1 << 20 });
const confirmedIds = [];
const cats = {};
const hHttp = {};
let inFlight = 0, done = 0;
let verifySent = 0, verifyDone = 0, verifyOk = 0, verifyFail = 0, verifyErr = 0;

function addHist(h, ns) {
  const us = Math.max(0, Math.min(Math.round(Number(ns) / 1000), 15000000));
  const bin = Math.floor(us / 100) * 100;
  h[bin] = (h[bin] || 0) + 1;
}
function histPct(h, p) {
  const pairs = Object.keys(h).map(Number).sort((a, b) => a - b).map(k => [k, h[k]]);
  let tot = 0; for (const [, c] of pairs) tot += c;
  if (!tot) return null;
  const idx = Math.min(Math.floor(tot * p / 100), tot - 1);
  let cum = 0;
  for (const [v, c] of pairs) { cum += c; if (cum > idx) return +(v / 1000).toFixed(2); }
  return +(pairs[pairs.length - 1][0] / 1000).toFixed(2);
}

function sendVerify(oid) {
  verifySent++;
  const req = http.request({
    host: HOST, port: PORT, method: 'POST',
    path: `/api/order/${oid}/verify`,
    agent, timeout: 15000, headers: { 'Content-Length': 0 }
  }, (res) => {
    let body = '';
    res.setEncoding('utf8');
    res.on('data', c => body += c);
    res.on('end', () => {
      verifyDone++;
      if (res.statusCode === 200 && body.includes('核销成功')) verifyOk++;
      else if (res.statusCode === 200) verifyFail++;
      else verifyErr++;
    });
  });
  req.on('timeout', () => { req.destroy(); verifyDone++; verifyErr++; });
  req.on('error', () => { verifyDone++; verifyErr++; });
  req.end();
}

function sendSeckill(uid) {
  inFlight++;
  const startNs = process.hrtime.bigint();
  let settled = false;
  const finish = (cat, oid) => {
    if (settled) return;
    settled = true;
    inFlight--;
    done++;
    cats[cat] = (cats[cat] || 0) + 1;
    if (cat === 'success' && oid) {
      addHist(hHttp, process.hrtime.bigint() - startNs);
      confStream.write(`${oid}\t${uid}\n`);
      if (VERIFY_COUNT > 0 && confirmedIds.length < VERIFY_COUNT) {
        confirmedIds.push(oid);
      }
    }
  };
  const req = http.request({
    host: HOST, port: PORT, method: 'POST',
    path: `/api/voucher/1/seckill?userId=${uid}`,
    agent, timeout: 15000, headers: { 'Content-Length': 0 }
  }, (res) => {
    let body = '';
    res.setEncoding('utf8');
    res.on('data', c => body += c);
    res.on('end', () => {
      if (res.statusCode === 200 && body.includes('抢券成功')) {
        const oid = extractOrderId(body);
        finish(oid ? 'success' : 'success_no_id', oid);
      } else if (res.statusCode === 200 && (body.includes('抢光') || body.includes('库存不足'))) {
        finish('sold_out', null);
      } else if (res.statusCode === 200 && (body.includes('限领') || body.includes('重复'))) {
        finish('duplicate_user', null);
      } else if (res.statusCode === 200) {
        finish('biz_rejected', null);
      } else {
        finish(`http_${res.statusCode}`, null);
      }
    });
  });
  req.on('timeout', () => { req.destroy(); finish('err_timeout', null); });
  req.on('error', (e) => { finish(`err_${e.code || 'other'}`, null); });
  req.end();
}

const t0 = process.hrtime.bigint();
let nextIdx = 0;
let verifyTimerStarted = false;
let verifyIdx = 0;

function maybeStartVerify() {
  if (VERIFY_COUNT <= 0 || verifyTimerStarted) return;
  verifyTimerStarted = true;
  setTimeout(() => {
    const vt = setInterval(() => {
      // Spread verify requests across ~4.5 seconds (overlapping with creation & 6s timeout boundary!)
      for (let k = 0; k < 25 && verifyIdx < confirmedIds.length && verifySent < VERIFY_COUNT; k++) {
        sendVerify(confirmedIds[verifyIdx++]);
      }
      if (verifySent >= VERIFY_COUNT || (done >= totalSlots && verifyIdx >= confirmedIds.length)) {
        clearInterval(vt);
      }
    }, 20);
  }, VERIFY_DELAY_MS);
}
maybeStartVerify();

const tick = setInterval(() => {
  const now = process.hrtime.bigint();
  while (nextIdx < totalSlots && inFlight < LANES) {
    const due = t0 + (BigInt(nextIdx) * 1000000000n) / BigInt(RATE);
    if (due > now) break;
    sendSeckill(userIds[nextIdx++]);
  }
  if (nextIdx >= totalSlots) {
    clearInterval(tick);
    const waitAll = setInterval(() => {
      const verifyReady = VERIFY_COUNT <= 0 || (verifySent >= Math.min(VERIFY_COUNT, confirmedIds.length) && verifyDone >= verifySent);
      if (done >= totalSlots && verifyReady) {
        clearInterval(waitAll);
        const elapsedSec = +(Number(process.hrtime.bigint() - t0) / 1e9).toFixed(3);
        agent.destroy();
        confStream.end(() => {
          const out = {
            mode: MODE, rate: RATE, planned: totalSlots, elapsed_sec: elapsedSec,
            cats,
            http_resp_p50_ms: histPct(hHttp, 50),
            http_resp_p95_ms: histPct(hHttp, 95),
            http_resp_p99_ms: histPct(hHttp, 99),
            verify: { sent: verifySent, ok: verifyOk, fail_cas_or_not_ready: verifyFail, err: verifyErr }
          };
          fs.writeFileSync(path.join(OUT_DIR, 'scenario_client.json'), JSON.stringify(out, null, 2) + '\n');
          console.log(JSON.stringify(out));
          process.exit(0);
        });
      }
    }, 100);
  }
}, 1);
