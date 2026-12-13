#!/usr/bin/env node
'use strict';
/**
 * 8-worker native open-loop ceiling probe (zero Windows QPC pipe bottleneck).
 * Runs inside node:20-alpine on the isolated Docker network targeting ONLY cap-openloop-app:8081.
 * Strict fixed-arrival-rate open-loop schedule per worker using process.hrtime.bigint(),
 * zero auto-retries, full response classification, P50/P95/P99 latency, client CPU & event-loop P99.
 */
const cluster = require('cluster');
const http = require('http');
const { monitorEventLoopDelay } = require('perf_hooks');

const args = {};
for (let i = 2; i < process.argv.length; i += 2) {
  args[process.argv[i].replace(/^--/, '')] = process.argv[i + 1];
}

const RATE = parseInt(args.rate || '12000', 10);
const DURATION = parseInt(args.duration || '15', 10);
const PROCS = parseInt(args.procs || '8', 10);
const LANES = parseInt(args.lanes || '512', 10);
const USER_BASE = parseInt(args['user-base'] || '200000000', 10);
const HOST = 'cap-openloop-app';
const PORT = 8081;

if (cluster.isPrimary) {
  const perRate = Math.floor(RATE / PROCS);
  const rem = RATE % PROCS;
  const startWall = Date.now() + 800;
  const results = [];
  for (let i = 0; i < PROCS; i++) {
    const w = cluster.fork({
      W_ID: String(i),
      W_RATE: String(perRate + (i < rem ? 1 : 0)),
      W_DUR: String(DURATION),
      W_LANES: String(LANES),
      W_BASE: String(USER_BASE + i * 10000000),
      W_START_WALL: String(startWall),
    });
    w.on('message', (m) => results.push(m));
  }
  let exited = 0;
  cluster.on('exit', () => {
    exited++;
    if (exited === PROCS) {
      const mergedHist = {};
      let planned = 0, written = 0, ok = 0, err = 0, dropped = 0, maxIf = 0;
      let maxCpu = 0, maxEl = 0;
      const cats = {};
      for (const r of results) {
        planned += r.planned; written += r.written; ok += r.ok; err += r.err; dropped += r.dropped;
        maxIf += r.maxIf;
        if (r.cpuPct > maxCpu) maxCpu = r.cpuPct;
        if (r.elP99Ms > maxEl) maxEl = r.elP99Ms;
        for (const [k, v] of Object.entries(r.cats)) cats[k] = (cats[k] || 0) + v;
        for (const [b, c] of Object.entries(r.hist)) mergedHist[b] = (mergedHist[b] || 0) + c;
      }
      const pairs = Object.keys(mergedHist).map(Number).sort((a, b) => a - b).map(k => [k, mergedHist[k]]);
      const pct = (p) => {
        let tot = 0; for (const [, c] of pairs) tot += c;
        if (!tot) return null;
        const idx = Math.min(Math.floor(tot * p / 100), tot - 1);
        let cum = 0;
        for (const [v, c] of pairs) { cum += c; if (cum > idx) return +(v / 1000).toFixed(2); }
        return +(pairs[pairs.length - 1][0] / 1000).toFixed(2);
      };
      console.log(JSON.stringify({
        rate: RATE, duration_sec: DURATION, procs: PROCS, lanes_total: PROCS * LANES,
        planned, written, ok, err, dropped,
        written_qps: +(written / DURATION).toFixed(2),
        ok_qps: +(ok / DURATION).toFixed(2),
        e2e_p50_ms: pct(50), e2e_p95_ms: pct(95), e2e_p99_ms: pct(99),
        max_in_flight_sum: maxIf,
        client_cpu_pct_max: +maxCpu.toFixed(1),
        client_event_loop_p99_ms_max: +maxEl.toFixed(2),
        cats,
      }));
    }
  });
} else {
  const rate = parseInt(process.env.W_RATE, 10);
  const dur = parseInt(process.env.W_DUR, 10);
  const lanes = parseInt(process.env.W_LANES, 10);
  const base = parseInt(process.env.W_BASE, 10);
  const startWall = parseInt(process.env.W_START_WALL, 10);

  const agent = new http.Agent({ keepAlive: true, maxSockets: lanes });
  const hist = {};
  const cats = {};
  const totalSlots = rate * dur;
  let inFlight = 0, maxIf = 0, written = 0, ok = 0, err = 0, dropped = 0, done = 0;
  const el = monitorEventLoopDelay({ resolution: 10 });

  function addHist(ns) {
    const us = Math.max(0, Math.min(Math.round(Number(ns) / 1000), 15000000));
    const bin = Math.floor(us / 100) * 100;
    hist[bin] = (hist[bin] || 0) + 1;
  }

  function sendOne(slotIdx, dueNs) {
    if (inFlight >= lanes) {
      dropped++; done++;
      cats.dropped = (cats.dropped || 0) + 1;
      return;
    }
    inFlight++;
    if (inFlight > maxIf) maxIf = inFlight;
    const uid = base + slotIdx;
    let settled = false;
    const finish = (cat, isOk) => {
      if (settled) return;
      settled = true;
      inFlight--;
      done++;
      cats[cat] = (cats[cat] || 0) + 1;
      if (isOk) {
        ok++;
        addHist(process.hrtime.bigint() - dueNs);
      } else {
        err++;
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
        if (res.statusCode === 200 && body.includes('抢券成功')) finish('success', true);
        else if (res.statusCode === 200 && body.includes('抢光')) finish('sold_out', false);
        else finish(`http_${res.statusCode}`, false);
      });
    });
    req.on('finish', () => { written++; });
    req.on('timeout', () => { req.destroy(); finish('err_timeout', false); });
    req.on('error', (e) => { finish(`err_${e.code || 'other'}`, false); });
    req.end();
  }

  const waitMs = Math.max(0, startWall - Date.now());
  setTimeout(() => {
    el.enable();
    const cpu0 = process.cpuUsage();
    const t0 = process.hrtime.bigint();
    const stepNs = BigInt(Math.floor(1e9 / rate));
    let nextIdx = 0;

    const tick = setInterval(() => {
      const now = process.hrtime.bigint();
      while (nextIdx < totalSlots) {
        const due = t0 + (BigInt(nextIdx) * 1000000000n) / BigInt(rate);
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
            process.send({ planned: totalSlots, written, ok, err, dropped, maxIf, cpuPct, elP99Ms, cats, hist });
            process.exit(0);
          }
        }, 50);
      }
    }, 1);
  }, waitMs);
}
