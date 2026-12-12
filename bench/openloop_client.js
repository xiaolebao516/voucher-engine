#!/usr/bin/env node
'use strict';

/**
 * Pinned isolated open-loop (fixed-arrival-rate) ordinary-order load client.
 *
 * Reuses the monotonic slotTime() + shared wakeQueue scheduler and disjoint
 * per-process 1e9 userId ranges from bench/load.js, combined with the strict
 * ordinary-order reconciliation contract from load_ids.py:
 *   - Fail-closed target guard:
 *       mode=seckill    -> ONLY cap-openloop-app:8081
 *       mode=null-calib -> ONLY cap-openloop-null:8099
 *   - Separates:
 *       1) planned_slots   (monotonic arrival slots in [t0, deadline))
 *       2) written_total   (client-side socket write completion via req 'finish',
 *                           explicitly NOT claiming server receipt)
 *       3) accepted_total  (HTTP 200 + '抢券成功' + valid numeric order ID)
 *       4) completed_total (all finished responses + transport errors)
 *   - Never auto-retries any request after dispatch.
 *   - Exports confirmed order IDs, uncertain records, and failed records.
 *   - Samples client CPU % (process.cpuUsage) and event-loop delay P99
 *     (perf_hooks.monitorEventLoopDelay) directly in-process.
 *   - Supports --procs=N to fan out N worker processes inside the isolated
 *     loadgen container using exact integer rate splitting (divmod).
 */

const fs = require('fs');
const http = require('http');
const path = require('path');
const { spawn } = require('child_process');
const { monitorEventLoopDelay } = require('perf_hooks');

const PINNED_TARGETS = {
  seckill: { host: 'cap-openloop-app', port: 8081 },
  'null-calib': { host: 'cap-openloop-null', port: 8099 },
};

const MAX_US = 15_000_000;
const BIN_US = 100;
const READ_TIMEOUT_MS = 15_000;

function validateTarget(mode, host, port) {
  const expected = PINNED_TARGETS[mode];
  if (!expected) {
    throw new Error(`unsupported mode ${JSON.stringify(mode)}; expected 'seckill' or 'null-calib'`);
  }
  if (host !== expected.host || port !== expected.port) {
    throw new Error(
      `refusing unapproved target ${host}:${port} for mode=${mode}; ` +
      `only ${expected.host}:${expected.port} is allowed`
    );
  }
}

function splitRate(totalRate, procs) {
  const total = Math.round(totalRate);
  if (!Number.isInteger(procs) || procs <= 0) throw new Error('procs must be positive integer');
  if (total <= 0) throw new Error('rate must be positive');
  const base = Math.floor(total / procs);
  const rem = total % procs;
  return Array.from({ length: procs }, (_, i) => base + (i < rem ? 1 : 0));
}

function extractOrderId(body) {
  if (typeof body !== 'string') return null;
  const marker = '订单号：';
  const pos = body.indexOf(marker);
  if (pos >= 0) {
    const rest = body.slice(pos + marker.length);
    const m = rest.match(/^(\d+)/);
    if (m) return m[1];
  }
  try {
    const parsed = JSON.parse(body);
    if (
      parsed &&
      (typeof parsed.data === 'number' || (typeof parsed.data === 'string' && /^\d+$/.test(parsed.data)))
    ) {
      return String(parsed.data);
    }
  } catch (_) {
    // ignore non-JSON
  }
  return null;
}

function classifyResponse(statusCode, body) {
  if (statusCode === 429) return { cat: 'rate_limited', orderId: null };
  if (statusCode === 503) return { cat: 'unavailable', orderId: null };
  if (statusCode !== 200) return { cat: `http_${statusCode}`, orderId: null };
  if (typeof body === 'string' && body.includes('抢券成功')) {
    const orderId = extractOrderId(body);
    if (orderId) return { cat: 'success', orderId };
    return { cat: 'success_no_id', orderId: null };
  }
  if (typeof body === 'string' && (body.includes('已抢光') || body.includes('库存不足'))) {
    return { cat: 'sold_out', orderId: null };
  }
  if (typeof body === 'string' && (body.includes('限领') || body.includes('重复'))) {
    return { cat: 'duplicate_user', orderId: null };
  }
  return { cat: 'biz_rejected', orderId: null };
}

function classifyError(err) {
  const code = (err && err.code) || '';
  if (code === 'ETIMEDOUT' || code === 'E_READ_TIMEOUT') return 'err_timeout';
  if (code === 'ECONNRESET' || code === 'EPIPE' || code === 'ECONNABORTED') return 'err_reset';
  if (code === 'ECONNREFUSED' || code === 'ENOTFOUND' || code === 'EHOSTUNREACH') return 'err_io';
  if (code === 'HPE_INVALID_CONSTANT' || code === 'E_PARSE') return 'err_parse';
  return 'err_other';
}

function histAdd(h, ns) {
  const us = Math.max(0, Math.min(Math.round(Number(ns) / 1000), MAX_US));
  const bin = Math.floor(us / BIN_US) * BIN_US;
  h[bin] = (h[bin] || 0) + 1;
}

function histPairs(h) {
  return Object.keys(h)
    .map(Number)
    .sort((a, b) => a - b)
    .map((k) => [k, h[k]]);
}

function histPct(h, p) {
  const pairs = histPairs(h);
  let n = 0;
  for (const [, c] of pairs) n += c;
  if (!n) return null;
  const idx = Math.min(Math.floor((n * p) / 100), n - 1);
  let cum = 0;
  for (const [v, c] of pairs) {
    cum += c;
    if (cum > idx) return +(v / 1000).toFixed(2);
  }
  return +(pairs[pairs.length - 1][0] / 1000).toFixed(2);
}

async function runLoad(opts) {
  const {
    mode,
    host,
    port,
    lanes,
    durationSec,
    rate,
    procId = 0,
    userBaseOffset = 50_000_000,
    idsOut = '',
    uncertainOut = '',
    failedOut = '',
    skipWarmup = false,
  } = opts;

  if (!Number.isInteger(lanes) || lanes <= 0) throw new Error('lanes must be positive integer');
  if (!Number.isFinite(durationSec) || durationSec <= 0) throw new Error('durationSec must be positive');
  if (!Number.isFinite(rate) || rate <= 0) throw new Error('rate must be positive');

  // Disjoint 1e9-wide userId range per process (divisible by 16 for uniform buckets)
  const userBase = userBaseOffset + procId * 1_000_000_000;
  const agent = new http.Agent({ keepAlive: true, maxSockets: lanes });

  function oneRequest(userId, wantNs, method, reqPath, trackWriteCb) {
    return new Promise((resolve) => {
      const startNs = process.hrtime.bigint();
      let sockNs = 0n;
      let sentNs = 0n;
      let hdrNs = 0n;
      let settled = false;

      const finishOnce = (resObj) => {
        if (settled) return;
        settled = true;
        resolve(resObj);
      };

      const req = http.request(
        { host, port, path: reqPath, method, agent, timeout: READ_TIMEOUT_MS },
        (res) => {
          hdrNs = process.hrtime.bigint();
          const chunks = [];
          res.on('data', (chunk) => chunks.push(chunk));
          res.on('end', () => {
            const endNs = process.hrtime.bigint();
            const body = Buffer.concat(chunks).toString('utf8');
            if (method === 'GET') {
              finishOnce({
                cat: res.statusCode === 200 ? 'warmup_ok' : `http_${res.statusCode}`,
                orderId: null,
                statusCode: res.statusCode,
                wrote: sentNs > 0n,
                wantNs,
                startNs,
                sockNs,
                sentNs,
                hdrNs,
                endNs,
              });
              return;
            }
            const { cat, orderId } = classifyResponse(res.statusCode, body);
            finishOnce({
              cat,
              orderId,
              statusCode: res.statusCode,
              wrote: sentNs > 0n,
              wantNs,
              startNs,
              sockNs,
              sentNs,
              hdrNs,
              endNs,
            });
          });
          res.on('error', (err) => {
            finishOnce({
              cat: classifyError(err),
              orderId: null,
              statusCode: res.statusCode || 0,
              wrote: sentNs > 0n,
              errDetail: (err && (err.code || err.message)) || 'res_error',
              wantNs,
              startNs,
              sockNs,
              sentNs,
              hdrNs,
              endNs: process.hrtime.bigint(),
            });
          });
        }
      );

      req.on('socket', () => {
        sockNs = process.hrtime.bigint();
      });
      req.on('finish', () => {
        sentNs = process.hrtime.bigint();
        if (trackWriteCb) trackWriteCb();
      });
      req.on('timeout', () => {
        const err = new Error('read_timeout');
        err.code = 'E_READ_TIMEOUT';
        req.destroy(err);
      });
      req.on('error', (err) => {
        finishOnce({
          cat: classifyError(err),
          orderId: null,
          statusCode: 0,
          wrote: sentNs > 0n,
          errDetail: (err && (err.code || err.message)) || 'req_error',
          wantNs,
          startNs,
          sockNs,
          sentNs,
          hdrNs: 0n,
          endNs: process.hrtime.bigint(),
        });
      });
      req.end();
    });
  }

  if (!skipWarmup) {
    const warmN = Math.min(lanes, 64);
    await Promise.all(
      Array.from({ length: warmN }, (_, i) =>
        oneRequest(9_000_000 + procId * 1_000_000 + i, process.hrtime.bigint(), 'GET', '/api/voucher/1', null)
      )
    );
  }

  const elMonitor = monitorEventLoopDelay({ resolution: 1 });
  elMonitor.enable();
  const cpuStart = process.cpuUsage();

  const t0Ns = process.hrtime.bigint();
  const deadlineNs = t0Ns + BigInt(Math.round(durationSec * 1e9));
  const plannedSlots = Math.floor(rate * durationSec);

  let slotSeq = 0;
  let dispatched = 0;
  let writtenTotal = 0;
  let completedTotal = 0;
  let inFlight = 0;
  let maxInFlight = 0;
  let unissuedSlots = 0;
  let userMin = null;
  let userMax = null;

  const acc = {};
  const confirmedLines = [];
  const uncertainLines = [];
  const failedLines = [];

  const writtenPerSec = [];
  const completedPerSec = [];
  let prevWritten = 0;
  let prevCompleted = 0;

  const tick = setInterval(() => {
    writtenPerSec.push(writtenTotal - prevWritten);
    prevWritten = writtenTotal;
    completedPerSec.push(completedTotal - prevCompleted);
    prevCompleted = completedTotal;
  }, 1000);

  let wakeQueue = [];
  let wakeTimer = null;

  function scheduleWake() {
    if (wakeTimer || wakeQueue.length === 0) return;
    const now = process.hrtime.bigint();
    const remainMs = Number(wakeQueue[0].target - now) / 1e6;
    if (remainMs <= 0.2) {
      while (wakeQueue.length && wakeQueue[0].target <= process.hrtime.bigint()) {
        wakeQueue.shift().resolve();
      }
      if (wakeQueue.length) scheduleWake();
      return;
    }
    wakeTimer = setTimeout(() => {
      wakeTimer = null;
      const t = process.hrtime.bigint();
      while (wakeQueue.length && wakeQueue[0].target <= t) {
        wakeQueue.shift().resolve();
      }
      if (wakeQueue.length) scheduleWake();
    }, Math.max(1, Math.floor(remainMs)));
  }

  function sleepUntil(targetNs) {
    if (process.hrtime.bigint() >= targetNs) return Promise.resolve();
    return new Promise((resolve) => {
      wakeQueue.push({ target: targetNs, resolve });
      wakeQueue.sort((a, b) => (a.target < b.target ? -1 : a.target > b.target ? 1 : 0));
      scheduleWake();
    });
  }

  function nextSlot() {
    if (slotSeq >= plannedSlots) return null;
    const s = slotSeq++;
    const target = t0Ns + BigInt(Math.round((s / rate) * 1e9));
    if (target >= deadlineNs) return null;
    return target;
  }

  function record(uid, r) {
    const bucket = (acc[r.cat] = acc[r.cat] || {
      n: 0,
      e2e: {},
      resp: {},
      ttfb: {},
      client_delay: {},
      conn_wait: {},
      send: {},
    });
    bucket.n++;
    histAdd(bucket.e2e, r.endNs - r.wantNs);
    histAdd(bucket.client_delay, r.startNs - r.wantNs);
    if (r.sentNs > 0n) {
      histAdd(bucket.resp, r.endNs - r.sentNs);
      if (r.hdrNs > 0n) histAdd(bucket.ttfb, r.hdrNs - r.sentNs);
    }
    if (r.sockNs > 0n) {
      histAdd(bucket.conn_wait, r.sockNs - r.startNs);
      histAdd(bucket.send, (r.sentNs || r.endNs) - r.sockNs);
    }

    if (r.cat === 'success' && r.orderId) {
      confirmedLines.push(`${r.orderId}\t${uid}`);
    } else if (
      r.cat === 'success_no_id' ||
      r.cat.startsWith('http_') ||
      (r.cat.startsWith('err_') && r.wrote)
    ) {
      uncertainLines.push(`${uid}\t${r.cat}\t${r.errDetail || `status=${r.statusCode}`}`);
    } else if (r.cat !== 'success') {
      failedLines.push(`${uid}\t${r.cat}\t${r.errDetail || `status=${r.statusCode}`}`);
    }
    completedTotal++;
  }

  async function lane() {
    while (true) {
      const targetNs = nextSlot();
      if (targetNs === null) return;
      await sleepUntil(targetNs);
      if (process.hrtime.bigint() >= deadlineNs) {
        unissuedSlots++;
        return;
      }
      const seq = dispatched++;
      const uid = userBase + seq;
      if (userMin === null || uid < userMin) userMin = uid;
      if (userMax === null || uid > userMax) userMax = uid;
      inFlight++;
      if (inFlight > maxInFlight) maxInFlight = inFlight;
      const reqPath = `/api/voucher/1/seckill?userId=${uid}`;
      const r = await oneRequest(uid, targetNs, 'POST', reqPath, () => {
        writtenTotal++;
      });
      inFlight--;
      record(uid, r);
    }
  }

  await Promise.all(Array.from({ length: lanes }, () => lane()));
  clearInterval(tick);
  if (wakeTimer) clearTimeout(wakeTimer);

  const elapsedNs = process.hrtime.bigint() - t0Ns;
  const elapsedSec = Number(elapsedNs) / 1e9;
  const cpuDelta = process.cpuUsage(cpuStart);
  const cpuUsedSec = (cpuDelta.user + cpuDelta.system) / 1e6;
  const clientCpuPct = elapsedSec > 0 ? +((cpuUsedSec / elapsedSec) * 100).toFixed(2) : 0.0;
  elMonitor.disable();
  const eventLoopP99Ms = +(elMonitor.percentile(99) / 1e6).toFixed(3);
  agent.destroy();

  if (slotSeq < plannedSlots) {
    unissuedSlots += plannedSlots - slotSeq;
  }

  const cats = {};
  const byCat = {};
  const allClientDelay = {};
  const allE2e = {};
  const allResp = {};

  for (const [k, a] of Object.entries(acc)) {
    cats[k] = a.n;
    for (const [bin, cnt] of Object.entries(a.client_delay)) {
      allClientDelay[bin] = (allClientDelay[bin] || 0) + cnt;
    }
    for (const [bin, cnt] of Object.entries(a.e2e)) {
      allE2e[bin] = (allE2e[bin] || 0) + cnt;
    }
    for (const [bin, cnt] of Object.entries(a.resp)) {
      allResp[bin] = (allResp[bin] || 0) + cnt;
    }
    byCat[k] = {
      n: a.n,
      e2e: { p50: histPct(a.e2e, 50), p95: histPct(a.e2e, 95), p99: histPct(a.e2e, 99) },
      resp: { p50: histPct(a.resp, 50), p95: histPct(a.resp, 95), p99: histPct(a.resp, 99) },
      ttfb: { p50: histPct(a.ttfb, 50), p95: histPct(a.ttfb, 95), p99: histPct(a.ttfb, 99) },
      client_delay: {
        p50: histPct(a.client_delay, 50),
        p95: histPct(a.client_delay, 95),
        p99: histPct(a.client_delay, 99),
      },
      hist: {
        e2e: histPairs(a.e2e),
        resp: histPairs(a.resp),
        ttfb: histPairs(a.ttfb),
        client_delay: histPairs(a.client_delay),
      },
    };
  }

  if (idsOut) {
    fs.writeFileSync(idsOut, confirmedLines.join('\n') + (confirmedLines.length ? '\n' : ''), 'utf8');
  }
  if (uncertainOut) {
    fs.writeFileSync(uncertainOut, uncertainLines.join('\n') + (uncertainLines.length ? '\n' : ''), 'utf8');
  }
  if (failedOut) {
    fs.writeFileSync(failedOut, failedLines.join('\n') + (failedLines.length ? '\n' : ''), 'utf8');
  }

  return {
    schema_version: 'openloop-client-v1',
    mode,
    target_host: host,
    target_port: port,
    proc_id: procId,
    lanes,
    target_qps: rate,
    duration_sec: durationSec,
    elapsed_sec: +elapsedSec.toFixed(4),
    planned_slots: plannedSlots,
    dispatched_total: dispatched,
    unissued_slots: unissuedSlots,
    written_total: writtenTotal,
    written_note: 'client_side_socket_write_finish_event_not_server_receipt',
    completed_total: completedTotal,
    accepted_total: cats.success || 0,
    confirmed_ids_count: confirmedLines.length,
    uncertain_count: uncertainLines.length,
    failed_count: failedLines.length,
    max_in_flight: maxInFlight,
    user_min: userMin,
    user_max: userMax,
    client_cpu_pct: clientCpuPct,
    client_event_loop_p99_ms: eventLoopP99Ms,
    latency_semantics: 'slot_to_http_response_only_not_order_persistence',
    cats,
    by_cat: byCat,
    all_hist: {
      client_delay: histPairs(allClientDelay),
      e2e: histPairs(allE2e),
      resp: histPairs(allResp),
    },
    written_per_sec: writtenPerSec,
    completed_per_sec: completedPerSec,
  };
}

function argVal(argv, name, dflt) {
  const prefix = `${name}=`;
  const hit = argv.find((a) => a.startsWith(prefix));
  return hit ? hit.slice(prefix.length) : dflt;
}

async function runFleetCli(argv) {
  const mode = argVal(argv, '--mode', 'seckill');
  const host = process.env.TARGET_HOST || argVal(argv, '--host', '');
  const port = parseInt(process.env.TARGET_PORT || argVal(argv, '--port', '0'), 10);
  const lanes = parseInt(argVal(argv, '--lanes', '128'), 10);
  const durationSec = parseFloat(argVal(argv, '--duration-sec', '30'));
  const rate = parseFloat(argVal(argv, '--rate', '0'));
  const procs = parseInt(argVal(argv, '--procs', '1'), 10);
  const procId = parseInt(process.env.LOAD_PROC_ID || argVal(argv, '--proc-id', '0'), 10);
  const outDir = argVal(argv, '--out-dir', '');
  const outJson = argVal(argv, '--out-json', '');
  const idsOut = argVal(argv, '--ids-out', '');
  const uncertainOut = argVal(argv, '--uncertain-out', '');
  const failedOut = argVal(argv, '--failed-out', '');

  validateTarget(mode, host, port);

  if (procs > 1) {
    if (!outDir) {
      throw new Error('--out-dir is required when --procs > 1');
    }
    fs.mkdirSync(outDir, { recursive: true });
    const perRates = splitRate(rate, procs);
    const children = perRates.map((perRate, idx) => {
      const childArgs = [
        __filename,
        `--mode=${mode}`,
        `--host=${host}`,
        `--port=${port}`,
        `--lanes=${lanes}`,
        `--duration-sec=${durationSec}`,
        `--rate=${perRate}`,
        `--procs=1`,
        `--proc-id=${idx}`,
        `--out-json=${path.join(outDir, `client_p${idx}.json`)}`,
        `--ids-out=${path.join(outDir, `confirmed_p${idx}.txt`)}`,
        `--uncertain-out=${path.join(outDir, `uncertain_p${idx}.txt`)}`,
        `--failed-out=${path.join(outDir, `failed_p${idx}.txt`)}`,
      ];
      return new Promise((resolve, reject) => {
        const child = spawn(process.execPath, childArgs, {
          stdio: ['ignore', 'inherit', 'inherit'],
          env: { ...process.env, TARGET_HOST: host, TARGET_PORT: String(port), LOAD_PROC_ID: String(idx) },
        });
        child.on('exit', (code) => {
          if (code === 0) resolve();
          else reject(new Error(`worker proc ${idx} exited with code ${code}`));
        });
        child.on('error', reject);
      });
    });
    await Promise.all(children);
    return;
  }

  let effectiveOutJson = outJson;
  let effectiveIdsOut = idsOut;
  let effectiveUncertainOut = uncertainOut;
  let effectiveFailedOut = failedOut;
  if (outDir) {
    fs.mkdirSync(outDir, { recursive: true });
    effectiveOutJson = effectiveOutJson || path.join(outDir, `client_p${procId}.json`);
    effectiveIdsOut = effectiveIdsOut || path.join(outDir, `confirmed_p${procId}.txt`);
    effectiveUncertainOut = effectiveUncertainOut || path.join(outDir, `uncertain_p${procId}.txt`);
    effectiveFailedOut = effectiveFailedOut || path.join(outDir, `failed_p${procId}.txt`);
  }

  const report = await runLoad({
    mode,
    host,
    port,
    lanes,
    durationSec,
    rate,
    procId,
    idsOut: effectiveIdsOut,
    uncertainOut: effectiveUncertainOut,
    failedOut: effectiveFailedOut,
  });
  const text = JSON.stringify(report, null, 2) + '\n';
  if (effectiveOutJson) {
    fs.writeFileSync(effectiveOutJson, text, 'utf8');
  } else {
    process.stdout.write(text);
  }
}

if (require.main === module) {
  runFleetCli(process.argv.slice(2)).catch((err) => {
    console.error(err && err.stack ? err.stack : String(err));
    process.exit(2);
  });
}

module.exports = {
  PINNED_TARGETS,
  validateTarget,
  splitRate,
  extractOrderId,
  classifyResponse,
  classifyError,
  histAdd,
  histPairs,
  histPct,
  runLoad,
};
