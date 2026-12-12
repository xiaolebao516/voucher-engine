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
 *   - Fail-closed prerequisite gate (mode=seckill CLI):
 *       Requires manifest.json, matching before.ok (project + config_fingerprint),
 *       and matching PASS calib_verdict.json (config_fingerprint + target_qps >= rate).
 *   - Shared process.hrtime window in the loadgen container (epoch is diagnostic):
 *       Records window_start_epoch_ms, window_end_epoch_ms, actual_start_epoch_ms,
 *       actual_finish_epoch_ms, in-window written/accepted counts, and 1s aligned
 *       cumulative window_series so DB/MQ samples share the exact same window.
 *   - Separates:
 *       1) planned_slots   (monotonic arrival slots in [window_start, window_end))
 *       2) written_total / written_in_window (client-side req 'finish', NOT server receipt)
 *       3) accepted_total / accepted_in_window (HTTP 200 + '抢券成功' + valid numeric order ID)
 *       4) completed_total (all finished responses + transport errors)
 *   - Never auto-retries any request after dispatch.
 *   - Exports confirmed order IDs, uncertain records, and failed records.
 *   - Samples client CPU % (process.cpuUsage) and event-loop delay P99
 *     (perf_hooks.monitorEventLoopDelay) directly in-process.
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

function verifySeckillPrerequisites({ manifestPath, beforeOkPath, calibVerdictPath, rate }) {
  if (!manifestPath || !fs.existsSync(manifestPath)) {
    throw new Error(`missing required manifest.json at ${manifestPath || '<unset>'}`);
  }
  if (!beforeOkPath || !fs.existsSync(beforeOkPath)) {
    throw new Error(`missing required before.ok gate at ${beforeOkPath || '<unset>'}`);
  }
  if (!calibVerdictPath || !fs.existsSync(calibVerdictPath)) {
    throw new Error(`missing required calib_verdict.json at ${calibVerdictPath || '<unset>'}`);
  }

  const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
  const project = manifest.project;
  const fingerprint = manifest.config_fingerprint;
  if (!project || !fingerprint) {
    throw new Error('manifest.json missing project or config_fingerprint');
  }

  let beforeGate;
  try {
    beforeGate = JSON.parse(fs.readFileSync(beforeOkPath, 'utf8'));
  } catch (err) {
    throw new Error(`before.ok is not valid JSON gate record: ${err.message}`);
  }
  if (
    beforeGate.verdict !== 'PASS' ||
    beforeGate.project !== project ||
    beforeGate.config_fingerprint !== fingerprint
  ) {
    throw new Error(
      `before.ok gate mismatch: verdict=${beforeGate.verdict}, project=${beforeGate.project}, ` +
      `expected project=${project} and matching config_fingerprint`
    );
  }

  let calib;
  try {
    calib = JSON.parse(fs.readFileSync(calibVerdictPath, 'utf8'));
  } catch (err) {
    throw new Error(`calib_verdict.json is not valid JSON: ${err.message}`);
  }
  if (calib.verdict !== 'PASS') {
    throw new Error(`calibration verdict is ${calib.verdict}, expected PASS`);
  }
  if (calib.config_fingerprint !== fingerprint) {
    throw new Error(
      `calibration config_fingerprint=${calib.config_fingerprint} does not match manifest=${fingerprint}`
    );
  }
  if (!Number.isFinite(Number(calib.target_qps)) || Number(calib.target_qps) < rate) {
    throw new Error(`calibration target_qps=${calib.target_qps} < requested rate=${rate}`);
  }
  return { project, config_fingerprint: fingerprint, calib_target_qps: Number(calib.target_qps) };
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

function sleepMs(ms) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function inWindow(ns, start, end) {
  return ns >= start && ns < end;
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
    startEpochMs = null,
    startMonoNs = null,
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
        if (trackWriteCb) trackWriteCb(sentNs);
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

  if (opts.qpc) return qpcWorker(opts, userBase, agent, oneRequest);

  // Map epoch once, before waiting. A wall step must never move an armed deadline.
  const anchorNs = process.hrtime.bigint();
  const anchorMs = Date.now();
  const windowStartEpochMs = startEpochMs || anchorMs;
  const t0Ns = startMonoNs ?? (anchorNs + BigInt(windowStartEpochMs - anchorMs) * 1_000_000n);
  const waitMs = Number(t0Ns - anchorNs) / 1e6;
  if (waitMs > 0) await sleepMs(waitMs);
  const monoRunStartNs = process.hrtime.bigint();
  const actualStartEpochMs = Date.now();
  const windowEndEpochMs = windowStartEpochMs + Math.round(durationSec * 1000);

  const elMonitor = monitorEventLoopDelay({ resolution: 1 });
  elMonitor.enable();
  const cpuStart = process.cpuUsage();

  const deadlineNs = t0Ns + BigInt(Math.round(durationSec * 1e9));
  const plannedSlots = Math.floor(rate * durationSec);

  let slotSeq = 0;
  let dispatched = 0;
  let writtenTotal = 0;
  let writtenInWindow = 0;
  let writtenInWallWindow = 0;
  let completedTotal = 0;
  let completedInWindow = 0;
  let acceptedInWindow = 0;
  let inFlight = 0;
  let maxInFlight = 0;
  let unissuedSlots = 0;
  let userMin = null;
  let userMax = null;

  const acc = {};
  const confirmedLines = [];
  const uncertainLines = [];
  const failedLines = [];

  // The timer can fire in the response tail. Only count events in [t0, deadline).
  const windowSeries = [];
  const seriesTimers = [];
  function snapshot(sec) {
    windowSeries.push({
      t_sec: sec,
      mono_t_sec: Number(process.hrtime.bigint() - t0Ns) / 1e9,
      ts_epoch_ms: Date.now(),
      written_cum: writtenInWindow,
      accepted_cum: acceptedInWindow,
      completed_cum: completedInWindow,
    });
  }
  for (let i = 1; i <= Math.ceil(durationSec); i++) {
    const sec = Math.min(i, durationSec);
    const due = t0Ns + BigInt(Math.round(sec * 1e9));
    function captureWhenDue() {
      const left = due - process.hrtime.bigint();
      if (left <= 0n) snapshot(sec);
      else seriesTimers.push(setTimeout(captureWhenDue, Math.ceil(Number(left) / 1e6)));
    }
    captureWhenDue();
  }

  // Shared wake queue for monotonic slots.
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
      if (inWindow(r.endNs, t0Ns, deadlineNs)) acceptedInWindow++;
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
    if (inWindow(r.endNs, t0Ns, deadlineNs)) completedInWindow++;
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
      const r = await oneRequest(uid, targetNs, 'POST', reqPath, (sentNs) => {
        writtenTotal++;
        if (inWindow(sentNs, t0Ns, deadlineNs)) writtenInWindow++;
        if (Date.now() <= windowEndEpochMs) writtenInWallWindow++;
      });
      inFlight--;
      record(uid, r);
    }
  }

  await Promise.all(Array.from({ length: lanes }, () => lane()));
  for (const tm of seriesTimers) clearTimeout(tm);
  if (wakeTimer) clearTimeout(wakeTimer);

  const finishNs = process.hrtime.bigint();
  const actualFinishEpochMs = Date.now();
  const elapsedWithTailSec = Number(finishNs - t0Ns) / 1e9;
  const monoElapsedMs = Math.round(Number(finishNs - monoRunStartNs) / 1e6);
  const wallElapsedMs = actualFinishEpochMs - actualStartEpochMs;
  const clockDriftMs = wallElapsedMs - monoElapsedMs;
  const tailDrainSec = Math.max(0, Number(finishNs - deadlineNs) / 1e9);
  const wallTailDrainSec = Math.max(0, (actualFinishEpochMs - windowEndEpochMs) / 1000);
  const cpuDelta = process.cpuUsage(cpuStart);
  const cpuUsedSec = (cpuDelta.user + cpuDelta.system) / 1e6;
  const clientCpuPct =
    elapsedWithTailSec > 0 ? +((cpuUsedSec / elapsedWithTailSec) * 100).toFixed(2) : 0.0;
  elMonitor.disable();
  const eventLoopP99Ms = +(elMonitor.percentile(99) / 1e6).toFixed(3);
  agent.destroy();

  // Retain the actual clock pair even when the last response preceded the timer.
  if (windowSeries.at(-1)?.t_sec !== durationSec) snapshot(durationSec);
  Object.assign(windowSeries.at(-1), {
    written_cum: writtenInWindow, accepted_cum: acceptedInWindow, completed_cum: completedInWindow,
  });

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
    schema_version: 'openloop-client-v3',
    window_start_mono_ns: String(t0Ns),
    actual_start_offset_us: Number((monoRunStartNs - t0Ns) / 1000n),
    actual_finish_offset_us: Number((finishNs - t0Ns) / 1000n),
    mode,
    target_host: host,
    target_port: port,
    proc_id: procId,
    lanes,
    target_qps: rate,
    duration_sec: durationSec,
    window_start_epoch_ms: windowStartEpochMs,
    window_end_epoch_ms: windowEndEpochMs,
    actual_start_epoch_ms: actualStartEpochMs,
    actual_finish_epoch_ms: actualFinishEpochMs,
    elapsed_sec: +elapsedWithTailSec.toFixed(4),
    mono_elapsed_ms: monoElapsedMs,
    wall_elapsed_ms: wallElapsedMs,
    clock_drift_ms: clockDriftMs,
    tail_drain_sec: +tailDrainSec.toFixed(4),
    wall_tail_drain_sec: +wallTailDrainSec.toFixed(4),
    planned_slots: plannedSlots,
    dispatched_total: dispatched,
    unissued_slots: unissuedSlots,
    written_total: writtenTotal,
    written_in_window: writtenInWindow,
    written_in_wall_window: writtenInWallWindow,
    written_window_clock: 'monotonic_hrtime_same_as_deadlineNs',
    written_note: 'client_side_socket_write_finish_event_not_server_receipt',
    completed_total: completedTotal,
    completed_in_window: completedInWindow,
    accepted_total: cats.success || 0,
    accepted_in_window: acceptedInWindow,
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
    window_series: windowSeries,
  };
}

function argVal(argv, name, dflt) {
  const prefix = `${name}=`;
  const hit = argv.find((a) => a.startsWith(prefix));
  return hit ? hit.slice(prefix.length) : dflt;
}

// QPC control: each host token authorizes one attempt per worker. No
// guest timers, retry queue or guessed conversion to Windows time.
async function qpcWorker(opts, userBase, agent, oneRequest) {
  const { procId, mode, host, port, lanes, durationSec, idsOut, uncertainOut, failedOut } = opts;
  const confirmed = [], uncertain = [], failed = [], pairs = [];
  const monitor = monitorEventLoopDelay({ resolution: 1 });
  monitor.enable();
  let next = 0, active = 0, peak = 0, start, cpu;
  const count = 500 * durationSec;
  await new Promise((resolve, reject) => {
    process.on('message', seq => {
      if (seq === 'stop') {
        if (next !== count) return reject(Error('incomplete QPC schedule'));
        if (!active) resolve();
        else process.once('qpcDrained', resolve);
        return;
      }
      if (seq !== next++ || seq >= count) return reject(Error('bad QPC sequence'));
      const now = process.hrtime.bigint();
      if (!seq) { start = now; cpu = process.cpuUsage(); }
      if (seq % 500 === 0) pairs.push([seq / 500, Number(now - start) / 1e6, Date.now()]);
      if (active >= lanes) {
        process.send([seq, 'drop', null]);
        return;
      }
      const uid = userBase + seq;
      peak = Math.max(peak, ++active);
      oneRequest(uid, now, 'POST', `/api/voucher/1/seckill?userId=${uid}`,
        () => process.send([seq, 'w', uid])).then(r => {
        process.send([seq, r.cat, r.orderId ? [r.statusCode, r.orderId] : null]);
        if (r.cat === 'success' && r.orderId) confirmed.push(r.orderId + '\t' + uid);
        else if (r.cat === 'success_no_id' || r.cat.startsWith('http_') ||
                 (r.cat.startsWith('err_') && r.wrote)) uncertain.push(uid + '\t' + r.cat);
        else failed.push(uid + '\t' + r.cat);
        if (--active === 0) process.emit('qpcDrained');
      }, reject);
    });
    process.send('ready');
  });
  const used = process.cpuUsage(cpu);
  const elapsed = Number(process.hrtime.bigint() - start) / 1e9;
  monitor.disable();
  agent.destroy();
  for (const [file, lines] of [[idsOut, confirmed], [uncertainOut, uncertain], [failedOut, failed]]) {
    fs.writeFileSync(file, lines.join('\n') + (lines.length ? '\n' : ''));
  }
  return {
    schema_version: 'windows-qpc-v1', proc_id: procId, mode, lanes,
    target_host: host, target_port: port, guest_pairs: pairs,
    accepted_total: confirmed.length, max_in_flight: peak,
    client_cpu_pct: (used.user + used.system) / 1e4 / Math.min(elapsed, durationSec),
    client_event_loop_p99_ms: monitor.percentile(99) / 1e6,
  };
}

async function qpcFleet(argv) {
  const children = [];
  const ready = new Set();
  const exited = [];
  for (let p = 0; p < 4; p++) {
    const child = spawn(process.execPath, [__filename, ...argv, '--qpc-child'], {
      stdio: ['ignore', 'ignore', 'inherit', 'ipc'],
      env: { ...process.env, LOAD_PROC_ID: String(p) },
    });
    children.push(child);
    child.on('message', m => {
      if (m === 'ready') {
        ready.add(p);
        if (ready.size === 4) console.log('ready');
      } else console.log(JSON.stringify([p, ...m]));
    });
    exited.push(new Promise((resolve, reject) => {
      child.on('error', reject);
      child.on('exit', code => code === 0 ? resolve() : reject(Error('QPC worker failed')));
    }));
  }
  const input = require('readline').createInterface({ input: process.stdin });
  input.on('line', line => children.forEach(child => child.send(Number(line))));
  input.on('close', () => children.forEach(child => child.send('stop')));
  await Promise.all(exited);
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
  const startEpochArg = argVal(argv, '--start-epoch-ms', '');
  const manifestPath = argVal(argv, '--manifest', '/work/manifest.json');
  const beforeOkPath = argVal(argv, '--before-ok', outDir ? path.join(outDir, 'before.ok') : '');
  const calibVerdictPath = argVal(argv, '--calib-verdict', '');
  const isChildWorker = argVal(argv, '--worker-child', '0') === '1';

  validateTarget(mode, host, port);

  const qpc = argv.includes('--windows-qpc');
  const qpcChild = argv.includes('--qpc-child');
  if (qpc && (rate !== 2000 || procs !== 4 || lanes !== 128 || !outDir || isChildWorker ||
      durationSec !== (mode === 'null-calib' ? 15 : 30) || (qpcChild && !process.send))) {
    throw Error('QPC control requires 2k, 4x128, 15s calibration or 30s step');
  }

  // Fail-closed prerequisite gate for live seckill runs
  if (mode === 'seckill' && !isChildWorker) {
    verifySeckillPrerequisites({
      manifestPath,
      beforeOkPath,
      calibVerdictPath,
      rate,
    });
    const calibration = JSON.parse(fs.readFileSync(calibVerdictPath, 'utf8'));
    if (qpc !== (calibration.clock_basis === 'windows-qpc-v1')) throw Error('clock basis mismatch');
  }
  if (qpc && !qpcChild) return qpcFleet(argv);
  let commonStartEpochMs = startEpochArg ? parseInt(startEpochArg, 10) : null;

  let commonStartNs = argVal(argv, '--start-mono-ns', '');
  if (!qpc && procs > 1) {
    if (!outDir) {
      throw new Error('--out-dir is required when --procs > 1');
    }
    fs.mkdirSync(outDir, { recursive: true });
    if (!Number.isFinite(commonStartEpochMs) || commonStartEpochMs <= 0) {
      commonStartEpochMs = Date.now() + 2000;
    }
    if (!commonStartNs) {
      commonStartNs = String(process.hrtime.bigint() + BigInt(commonStartEpochMs - Date.now()) * 1_000_000n);
    }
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
        `--worker-child=1`,
        `--start-epoch-ms=${commonStartEpochMs}`,
        `--start-mono-ns=${commonStartNs}`,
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
    qpc,
    mode,
    host,
    port,
    lanes,
    durationSec,
    rate,
    procId,
    startEpochMs: commonStartEpochMs,
    startMonoNs: commonStartNs ? BigInt(commonStartNs) : null,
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
  if (qpcChild) process.disconnect();
}

// The controller requests a stamp *after* each read. Even a delayed reply can
// only move the observation later. Keep this parent alive through verification.
async function clockStream(leadMs, launch, input = process.stdin, output = process.stdout) {
  const lines = require('readline').createInterface({ input });
  output.write('ready\n');
  let origin, fleet;
  for await (const cmd of lines) {
    if (cmd === 'start' && !fleet) {
      origin = process.hrtime.bigint() + BigInt(leadMs) * 1_000_000n;
      const epoch = Date.now() + leadMs;
      output.write(JSON.stringify({ origin_ns: String(origin), t_us: -leadMs * 1000, wall_ms: epoch - leadMs }) + '\n');
      fleet = launch(epoch, origin);
      fleet.catch((err) => { console.error(err); process.exit(2); });
    } else if (cmd === 'stamp' && fleet) {
      const us = Number((process.hrtime.bigint() - origin) / 1000n);
      output.write(JSON.stringify({ origin_ns: String(origin), t_us: us, wall_ms: Date.now() }) + '\n');
    } else if (cmd === 'join' && fleet) {
      await fleet;
      output.write('done\n');
    } else {
      throw new Error('invalid clock stream command');
    }
  }
  await fleet;
}

if (require.main === module) {
  const args = process.argv.slice(2);
  const task = args.includes('--clock-stream')
    ? clockStream(Number(argVal(args, '--lead-ms', '2500')), (epoch, ns) =>
        runFleetCli([...args, `--start-epoch-ms=${epoch}`, `--start-mono-ns=${ns}`]))
    : runFleetCli(args);
  task.catch((err) => {
    console.error(err && err.stack ? err.stack : String(err));
    process.exit(2);
  });
}

module.exports = {
  PINNED_TARGETS,
  validateTarget,
  verifySeckillPrerequisites,
  splitRate,
  extractOrderId,
  classifyResponse,
  classifyError,
  histAdd,
  histPairs,
  histPct,
  inWindow,
  clockStream,
  runLoad,
};
