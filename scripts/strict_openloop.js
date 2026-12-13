#!/usr/bin/env node
'use strict';
/**
 * 8-worker strict fixed-arrival-rate open-loop load generator with:
 * - Shared monotonic window [window_start, window_end) across all workers
 * - Separated planned / written_in_window / accepted_in_window / 1s aligned window_series
 * - Client delay P99, HTTP resp P50/P95/P99, Slot->HTTP E2E P50/P95/P99
 * - Full per-order export (confirmed_p{i}.txt, uncertain_p{i}.txt, failed_p{i}.txt) for 4/4 reconciliation
 * - Zero auto-retries; fail-closed target cap-openloop-app:8081
 */
const cluster = require('cluster');
const fs = require('fs');
const http = require('http');
const path = require('path');
const { monitorEventLoopDelay } = require('perf_hooks');

const args = {};
for (let i = 2; i < process.argv.length; i += 2) {
  args[process.argv[i].replace(/^--/, '')] = process.argv[i + 1];
}

const RATE = parseInt(args.rate || '20000', 10);
const DURATION = parseInt(args.duration || '30', 10);
const PROCS = parseInt(args.procs || '8', 10);
const LANES = parseInt(args.lanes || '512', 10);
const USER_BASE = parseInt(args['user-base'] || '100000000', 10);
const CLOCK_SCALE = parseFloat(args['clock-scale'] || '1.0');
const OUT_DIR = args['out-dir'] || '/out';
const HOST = 'cap-openloop-app';
const PORT = 8081;

function extractOrderId(body) {
  if (typeof body !== 'string') return null;
  const marker = '订单号：';
  const pos = body.indexOf(marker);
  if (pos >= 0) {
    const m = body.slice(pos + marker.length).match(/^(\d+)/);
    if (m) return m[1];
  }
  return null;
}

function histPct(h, p) {
  const pairs = Object.keys(h).map(Number).sort((a, b) => a - b).map(k => [k, h[k]]);
  let tot = 0;
  for (const [, c] of pairs) tot += c;
  if (!tot) return null;
  const idx = Math.min(Math.floor(tot * p / 100), tot - 1);
  let cum = 0;
  for (const [v, c] of pairs) {
    cum += c;
    if (cum > idx) return +(v / 1000).toFixed(2);
  }
  return +(pairs[pairs.length - 1][0] / 1000).toFixed(2);
}

if (cluster.isPrimary) {
  fs.mkdirSync(OUT_DIR, { recursive: true });
  const perRate = Math.floor(RATE / PROCS);
  const rem = RATE % PROCS;
  const startWall = Date.now() + 1000;
  const durGuestMs = Math.round(DURATION * 1000 * CLOCK_SCALE);
  // Emit exact markers on stdout so host Windows QPC clock captures exact real window [start, end]
  setTimeout(() => {
    process.stdout.write(`WINDOW_START ${Date.now()}\n`);
    setTimeout(() => {
      process.stdout.write(`WINDOW_END ${Date.now()}\n`);
    }, durGuestMs);
  }, Math.max(0, startWall - Date.now()));
  const results = [];
  for (let i = 0; i < PROCS; i++) {
    const w = cluster.fork({
      W_ID: String(i),
      W_RATE: String(perRate + (i < rem ? 1 : 0)),
      W_DUR: String(DURATION),
      W_LANES: String(LANES),
      W_BASE: String(USER_BASE + i * 20000000),
      W_START_WALL: String(startWall),
      W_CLOCK_SCALE: String(CLOCK_SCALE),
      W_OUT_DIR: OUT_DIR,
    });
    w.on('message', (m) => results.push(m));
  }
  let exited = 0;
  cluster.on('exit', () => {
    exited++;
    if (exited === PROCS) {
      const mDelay = {}, mHttp = {}, mE2e = {};
      let planned = 0, written = 0, writtenWin = 0, accepted = 0, acceptedWin = 0;
      let err = 0, uncertain = 0, dropped = 0, maxIf = 0;
      let maxCpu = 0, maxEl = 0;
      const cats = {};
      const series = Array.from({ length: DURATION }, (_, idx) => ({
        sec: idx + 1,
        wall_ms: startWall + (idx + 1) * 1000,
        written_cum: 0,
        accepted_cum: 0,
      }));
      for (const r of results) {
        planned += r.planned;
        written += r.written;
        writtenWin += r.writtenWin;
        accepted += r.accepted;
        acceptedWin += r.acceptedWin;
        err += r.err;
        uncertain += r.uncertain;
        dropped += r.dropped;
        maxIf += r.maxIf;
        if (r.cpuPct > maxCpu) maxCpu = r.cpuPct;
        if (r.elP99Ms > maxEl) maxEl = r.elP99Ms;
        for (const [k, v] of Object.entries(r.cats)) cats[k] = (cats[k] || 0) + v;
        for (const [b, c] of Object.entries(r.hDelay)) mDelay[b] = (mDelay[b] || 0) + c;
        for (const [b, c] of Object.entries(r.hHttp)) mHttp[b] = (mHttp[b] || 0) + c;
        for (const [b, c] of Object.entries(r.hE2e)) mE2e[b] = (mE2e[b] || 0) + c;
        for (let s = 0; s < DURATION; s++) {
          series[s].written_cum += r.secWritten[s];
          series[s].accepted_cum += r.secAccepted[s];
        }
      }
      // Convert per-second buckets to cumulative
      for (let s = 1; s < DURATION; s++) {
        series[s].written_cum += series[s - 1].written_cum;
        series[s].accepted_cum += series[s - 1].accepted_cum;
      }
      const summary = {
        rate: RATE,
        duration_sec: DURATION,
        clock_scale: CLOCK_SCALE,
        procs: PROCS,
        lanes_total: PROCS * LANES,
        window_start_epoch_ms: startWall,
        window_end_epoch_ms: startWall + durGuestMs,
        planned,
        written_total: written,
        written_in_window: writtenWin,
        written_qps: +(writtenWin / DURATION).toFixed(2),
        send_rate_ratio: +(writtenWin / planned).toFixed(4),
        accepted_total: accepted,
        accepted_in_window: acceptedWin,
        accepted_qps: +(acceptedWin / DURATION).toFixed(2),
        err,
        uncertain,
        dropped,
        client_delay_p99_ms: histPct(mDelay, 99),
        http_resp_p50_ms: histPct(mHttp, 50),
        http_resp_p95_ms: histPct(mHttp, 95),
        http_resp_p99_ms: histPct(mHttp, 99),
        slot_to_http_p50_ms: histPct(mE2e, 50),
        slot_to_http_p95_ms: histPct(mE2e, 95),
        slot_to_http_p99_ms: histPct(mE2e, 99),
        max_in_flight_sum: maxIf,
        lane_utilization: +(maxIf / (PROCS * LANES)).toFixed(4),
        client_cpu_pct_max: +maxCpu.toFixed(1),
        client_event_loop_p99_ms_max: +maxEl.toFixed(2),
        cats,
        window_series: series,
      };
      fs.writeFileSync(path.join(OUT_DIR, 'client_summary.json'), JSON.stringify(summary, null, 2) + '\n');
      console.log(JSON.stringify(summary));
    }
  });
} else {
  const wId = parseInt(process.env.W_ID, 10);
  const rate = parseInt(process.env.W_RATE, 10);
  const dur = parseInt(process.env.W_DUR, 10);
  const lanes = parseInt(process.env.W_LANES, 10);
  const base = parseInt(process.env.W_BASE, 10);
  const startWall = parseInt(process.env.W_START_WALL, 10);
  const clockScale = parseFloat(process.env.W_CLOCK_SCALE || '1.0');
  const outDir = process.env.W_OUT_DIR;

  const confStream = fs.createWriteStream(path.join(outDir, `confirmed_p${wId}.txt`), { highWaterMark: 1 << 20 });
  const uncStream = fs.createWriteStream(path.join(outDir, `uncertain_p${wId}.txt`));
  const failStream = fs.createWriteStream(path.join(outDir, `failed_p${wId}.txt`));

  const agent = new http.Agent({ keepAlive: true, maxSockets: lanes });
  const hDelay = {}, hHttp = {}, hE2e = {};
  const cats = {};
  const secWritten = new Array(dur).fill(0);
  const secAccepted = new Array(dur).fill(0);
  const totalSlots = rate * dur;
  // Scale guest hrtime nanoseconds by clockScale (guest_dt / host_qpc_dt) so slots align to exact host QPC seconds
  const secGuestNs = BigInt(Math.round(1e9 * clockScale));
  const durNs = BigInt(dur) * secGuestNs;
  let inFlight = 0, maxIf = 0, written = 0, writtenWin = 0, accepted = 0, acceptedWin = 0;
  let err = 0, uncertain = 0, dropped = 0, done = 0;
  const el = monitorEventLoopDelay({ resolution: 10 });

  function addHist(h, ns) {
    // Convert guest ns back to true host QPC microseconds
    const us = Math.max(0, Math.min(Math.round((Number(ns) / clockScale) / 1000), 15000000));
    const bin = Math.floor(us / 100) * 100;
    h[bin] = (h[bin] || 0) + 1;
  }

  let t0 = 0n;
  function sendOne(slotIdx, dueNs) {
    if (inFlight >= lanes) {
      dropped++;
      done++;
      cats.dropped = (cats.dropped || 0) + 1;
      uncStream.write(`drop\t${base + slotIdx}\n`);
      return;
    }
    inFlight++;
    if (inFlight > maxIf) maxIf = inFlight;
    const uid = base + slotIdx;
    const startNs = process.hrtime.bigint();
    addHist(hDelay, startNs - dueNs);
    let settled = false;
    const finish = (cat, oid) => {
      if (settled) return;
      settled = true;
      inFlight--;
      done++;
      cats[cat] = (cats[cat] || 0) + 1;
      const endNs = process.hrtime.bigint();
      if (cat === 'success' && oid) {
        accepted++;
        confStream.write(`${oid}\t${uid}\n`);
        addHist(hHttp, endNs - startNs);
        addHist(hE2e, endNs - dueNs);
        const rel = endNs - t0;
        if (rel >= 0n && rel < durNs) {
          acceptedWin++;
          const s = Number(rel / secGuestNs);
          if (s >= 0 && s < dur) secAccepted[s]++;
        }
      } else if (cat === 'sold_out' || cat === 'duplicate_user' || cat === 'rate_limited' || cat === 'biz_rejected') {
        err++;
        failStream.write(`${cat}\t${uid}\n`);
      } else {
        err++;
        uncertain++;
        uncStream.write(`${cat}\t${uid}\n`);
      }
    };
    const req = http.request({
      host: HOST, port: PORT, method: 'POST',
      path: `/api/voucher/1/seckill?userId=${uid}`,
      agent, timeout: 15000,
      headers: { 'Content-Length': 0 },
    }, (res) => {
      let body = '';
      res.setEncoding('utf8');
      res.on('data', (c) => body += c);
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
    req.on('finish', () => {
      written++;
      const wNs = process.hrtime.bigint() - t0;
      if (wNs >= 0n && wNs < durNs) {
        writtenWin++;
        const s = Number(wNs / secGuestNs);
        if (s >= 0 && s < dur) secWritten[s]++;
      }
    });
    req.on('timeout', () => { req.destroy(); finish('err_timeout', null); });
    req.on('error', (e) => { finish(`err_${e.code || 'other'}`, null); });
    req.end();
  }

  const waitMs = Math.max(0, startWall - Date.now());
  setTimeout(() => {
    el.enable();
    const cpu0 = process.cpuUsage();
    t0 = process.hrtime.bigint();
    let nextIdx = 0;

    const tick = setInterval(() => {
      const now = process.hrtime.bigint();
      while (nextIdx < totalSlots) {
        const due = t0 + (BigInt(nextIdx) * secGuestNs) / BigInt(rate);
        if (due > now) break;
        sendOne(nextIdx, due);
        nextIdx++;
      }
      if (nextIdx >= totalSlots) {
        clearInterval(tick);
        const cpuDiff = process.cpuUsage(cpu0);
        const cpuPct = ((cpuDiff.user + cpuDiff.system) / 1e6) / dur * 100;
        const elP99Ms = el.percentile(99) / 1e6;
        el.disable();
        const waitDone = setInterval(() => {
          if (done >= totalSlots) {
            clearInterval(waitDone);
            agent.destroy();
            let closed = 0;
            const onClose = () => {
              closed++;
              if (closed === 3) {
                process.send({
                  planned: totalSlots, written, writtenWin, accepted, acceptedWin,
                  err, uncertain, dropped, maxIf, cpuPct, elP99Ms, cats,
                  hDelay, hHttp, hE2e, secWritten, secAccepted,
                });
                process.exit(0);
              }
            };
            confStream.end(onClose);
            uncStream.end(onClose);
            failStream.end(onClose);
          }
        }, 50);
      }
    }, 1);
  }, waitMs);
}
