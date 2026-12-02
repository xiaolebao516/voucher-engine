// 独立压测客户端：用 Node.js 而非 Python。
//
// 为什么需要它：Python 客户端的 GIL 让「到底是服务端慢还是客户端慢」无法区分。
// Node 的单线程事件循环 + 原生异步 HTTP 是另一套实现，若 Node 能打出远高于
// Python 的 QPS，说明瓶颈在 Python 客户端；若两者接近，瓶颈才在服务端。
//
// 用法：
//   node bench/load.js <并发> <总请求数> [seckill|detail] [--users=unique|random|same-bucket] [--bucket=N]
//   node bench/load.js <并发> <秒数> [seckill|detail] --duration
//   node bench/load.js <并发> <秒数> [seckill|detail] --duration --rate=180
//   LOAD_PROC_ID=3 node bench/load.js 100 30 seckill --duration --rate=19 --proc-id=3
//
// --proc-id 是**多进程压测的必备参数**。每个进程必须拿到互不重叠的用户 ID 区间，
// 否则多个进程会为同一个 userId 发请求：用户级令牌桶把后来者判 429，
// Lua 的 SISMEMBER 把重复单判「每人限领一张」。实测 8 进程不划分区间时，
// 180/s 档 429 比例 37.5%、成功样本只剩 25%，但全局限流根本没触发 —— 全是自撞。
//
// --rate=N 是开环定速模式：本进程每秒恰好发 N 个请求，与并发数解耦。
//   多进程时由调度方把目标速率拆给各进程（150/8 → 6 个 19 + 2 个 18），
//   不能用 150//8=18 统一发（合计 144，比目标少 4%）。
//
// 延迟拆分（本文件存在的第二个理由）：
//   闭环压测里 600 个 lane 抢同一个事件循环，客户端自身排队可能就有几百毫秒。
//   不拆开就把客户端排队算进「服务端 P99」，会得出完全错误的结论。
//
//   时间点（都是 process.hrtime 单调时钟）：
//     want   本轮该发车的时刻（开环=槽位，闭环=循环开始）
//     start  lane 真正开始构造请求
//     sock   拿到 socket（keep-alive 复用或新建）
//     sent   请求字节写完
//     hdr    收到响应头（response 回调执行）
//     end    响应体读完
//
//   由此得到互不重叠的分段：
//     client_delay = start - want   JS 事件循环调度延迟（客户端，开环才非零）
//     conn_wait    = sock  - start  取连接（连接池/建连）
//     send         = sent  - sock   写请求
//     ttfb         = hdr   - sent   网络往返 + 服务端处理到首字节 + 客户端回调调度
//     body         = end   - hdr    响应体传输 + 客户端读回调
//     total        = end   - want
//
//   **ttfb 不等于纯服务端耗时**：它含网络往返，也含「响应已到内核、但事件循环
//   还没来得及执行 response 回调」的那段时间。想界定客户端贡献，必须跑
//   bench/probes/null_server.js 同速率对照：那是零服务端，剩下的就是网络+调度地板。
const http = require('http');

function argVal(name, dflt) {
  const a = process.argv.find((x) => x.startsWith(name + '='));
  return a ? a.split('=')[1] : dflt;
}

const CONC = parseInt(process.argv[2] || '500', 10);
const AMOUNT = parseInt(process.argv[3] || '5000', 10);
const MODE = process.argv[4] || 'seckill';
const BY_DURATION = process.argv.includes('--duration');
const USERS = argVal('--users', 'unique');
const BUCKET = parseInt(argVal('--bucket', '0'), 10);
const PROC_ID = parseInt(process.env.LOAD_PROC_ID || argVal('--proc-id', '0'), 10);
const RATE = (() => {
  const a = process.argv.find((x) => x.startsWith('--rate='));
  return a ? parseFloat(a.split('=')[1]) : null;
})();
const PORT = parseInt(process.env.PORT || '8081', 10);
const agent = new http.Agent({ keepAlive: true, maxSockets: CONC });

// 每个进程 10 亿宽的独立区间。起点 50_000_000 与区间宽度 1_000_000_000
// 都能被 16 整除，所以 userId % 16 在进程内仍然均匀分布到 16 个库存桶。
const USER_BASE = 50_000_000 + PROC_ID * 1_000_000_000;

function userIdFor(i) {
  if (USERS === 'same-bucket') {
    // 保证 userId % 16 == BUCKET，且跨进程不重叠
    return (70_000_000_000 + PROC_ID * 1_000_000_000 + i) * 16 + BUCKET;
  }
  if (USERS === 'random') {
    return 200_000_000_000_000 + PROC_ID * 10_000_000_000_000
      + Math.floor(Math.random() * 10_000_000_000_000);
  }
  return USER_BASE + i;
}

// 每个请求记录 6 个时间点，分类后只留数字，避免对象分配。
function one(userId, wantNs, method = 'POST', path = `/api/voucher/1/seckill?userId=${userId}`) {
  return new Promise((resolve) => {
    const startNs = process.hrtime.bigint();
    let sockNs = 0n;
    let sentNs = 0n;
    const req = http.request(
      { host: '127.0.0.1', port: PORT, path, method, agent },
      (res) => {
        const hdrNs = process.hrtime.bigint();
        let body = '';
        res.on('data', (c) => (body += c));
        res.on('end', () => {
          const endNs = process.hrtime.bigint();
          let cat = 'error';
          if (res.statusCode === 429) cat = 'rate_limited';
          else if (res.statusCode === 503) cat = 'unavailable';
          else if (res.statusCode === 200 && MODE === 'detail') cat = 'success';
          else if (res.statusCode === 200 && (body.includes('抢券成功') || body.startsWith('已受理，订单待确认'))) cat = 'success';
          else if (res.statusCode === 200) cat = 'biz_rejected';
          resolve({ cat, wantNs, startNs, sockNs, sentNs, hdrNs, endNs });
        });
      }
    );
    req.on('socket', () => { sockNs = process.hrtime.bigint(); });
    req.on('finish', () => { sentNs = process.hrtime.bigint(); });
    req.on('error', () => resolve({
      cat: 'error', wantNs, startNs, sockNs, sentNs, hdrNs: 0n, endNs: process.hrtime.bigint(),
    }));
    req.end();
  });
}

// 微秒整数直方图，键是延迟值本身。多进程合并 = 逐键求和，百分位完全精确
// （1µs 量化，对 ms 级指标可忽略）。不用「各进程分位数取中位」——
// 那在分布右偏时系统性低估，也不是全局分位数。
//
// 为了控制结果文件体积，输出时按 100µs 分箱（0.1ms 精度）后再落盘：
// 对 P99 这类 ms 级指标，0.1ms 的分箱误差远小于轮间抖动。
const MAX_US = 6_000_000;
const BIN_US = 100;
function histAdd(h, ns) {
  const us = Math.min(Math.round(Number(ns) / 1000), MAX_US);
  const bin = Math.floor(us / BIN_US) * BIN_US;
  h[bin] = (h[bin] || 0) + 1;
}
function histPairs(h) {
  return Object.keys(h).map(Number).sort((a, b) => a - b).map((k) => [k, h[k]]);
}
function histPct(h, p) {
  const pairs = histPairs(h);
  let n = 0;
  for (const [, c] of pairs) n += c;
  if (!n) return null;
  const idx = Math.floor((n * p) / 100);
  let cum = 0;
  for (const [v, c] of pairs) {
    cum += c;
    if (cum > idx) return +(v / 1000).toFixed(1);
  }
  return +(pairs[pairs.length - 1][0] / 1000).toFixed(1);
}

(async () => {
  // 预热：用 GET 详情页建立 keep-alive 连接。
  // 不能用 POST /seckill 预热 —— 那会产生真实订单，污染本轮统计（实测多出 200 单）。
  await Promise.all(Array.from({ length: Math.min(CONC, 200) }, (_, i) =>
    one(9_000_000 + PROC_ID * 1_000_000 + i, process.hrtime.bigint(), 'GET', '/api/voucher/1')));

  let next = 0;
  let slotSeq = 0;
  let completed = 0;
  const acc = {};       // cat -> { total, ttfb, client_delay, conn_wait, send, body } 各自是直方图
  const perSec = [];    // 每秒完成数
  const perSecSent = [];
  const t0 = Date.now();
  const t0Ns = process.hrtime.bigint();
  const deadline = BY_DURATION ? t0 + AMOUNT * 1000 : Infinity;
  const deadlineNs = BY_DURATION ? t0Ns + BigInt(AMOUNT) * 1000000000n : null;
  let userMin = null;
  let userMax = null;

  const tick = setInterval(() => {
    perSec.push(completed - (perSec.total || 0));
    perSec.total = completed;
    perSecSent.push(next - (perSecSent.total || 0));
    perSecSent.total = next;
  }, 1000);

  function record(r) {
    const a = (acc[r.cat] = acc[r.cat] || {
      total: {}, ttfb: {}, client_delay: {}, conn_wait: {}, send: {}, body: {},
    });
    histAdd(a.total, r.endNs - r.wantNs);
    if (r.hdrNs && r.sentNs) {
      histAdd(a.ttfb, r.hdrNs - r.sentNs);
      histAdd(a.body, r.endNs - r.hdrNs);
    }
    if (r.sockNs) {
      histAdd(a.conn_wait, r.sockNs - r.startNs);
      histAdd(a.send, (r.sentNs || r.endNs) - r.sockNs);
    }
    histAdd(a.client_delay, r.startNs - r.wantNs);
    completed++;
  }

  // 开环：按全局槽位时间发送。槽位落后于当前时间说明客户端已经追不上目标速率。
  //
  // 截止判断必须用单调时钟的槽位时间，不能只看墙钟 Date.now()：槽位是按
  // t0Ns 递推的，若按墙钟截止，最后一个槽位可能仍落在截止前，于是每个 lane
  // 在截止瞬间各多领一个槽位、跑完才退出（实测每轮多出约 CONC 个请求，
  // 150/s × 8 进程时「30 秒」跑成 35.2 秒）。这里让槽位本身越界就返回。
  function slotTime() {
    const s = slotSeq++;
    const t = t0Ns + BigInt(Math.round((s * 1000) / RATE * 1e6));
    return deadlineNs !== null && t >= deadlineNs ? null : t;
  }

  // 等待到某个绝对时刻。
  //
  // 不能用「每 lane 自己 setImmediate 自旋到最后一刻」：那样事件循环里同时有 CONC 个
  // 自旋者，每个请求都要跑一遍，CPU 总量约等于「速率 × 每次自旋时长」。实测 Node 在
  // Windows 上 setTimeout 粒度约 15.6ms，自旋窗口只能压到 2ms 以内才不会把
  // 事件循环堵死；而 600/s 时 2ms × 600 = 1.2s/s，已经超过一个核，于是所有 lane
  // 一起饿死 —— 表现为 ttfb_p50 恰好等于「并发 ÷ 速率」（空服务也一样）。
  //
  // 改成「只有一个共享等待者」：所有 lane 把自己的槽位挂到队列里，由一个
  // setTimeout 循环按顺序唤醒，不再有 per-request 自旋。代价是唤醒抖动受
  // 定时器粒度影响（实测 Windows 约 15ms），这部分会落在 client_delay 里，
  // 与 ttfb 分开统计，不会污染服务端指标。
  let wakeQueue = [];
  let wakeTimer = null;

  function sleepUntil(targetNs) {
    return new Promise((resolve) => {
      wakeQueue.push({ targetNs, resolve });
      wakeQueue.sort((a, b) => (a.targetNs < b.targetNs ? -1 : a.targetNs > b.targetNs ? 1 : 0));
      armWake();
    });
  }

  function armWake() {
    if (wakeTimer || !wakeQueue.length) return;
    const now = process.hrtime.bigint();
    const head = wakeQueue[0];
    const remainMs = Number(head.targetNs - now) / 1e6;
    if (remainMs <= 0) {
      // 已到期：只释放队首到期的，避免一次性放行积压槽位。
      while (wakeQueue.length && Number(wakeQueue[0].targetNs - process.hrtime.bigint()) / 1e6 <= 0) {
        wakeQueue.shift().resolve();
      }
      wakeTimer = setImmediate(() => { wakeTimer = null; armWake(); });
      return;
    }
    wakeTimer = setTimeout(() => {
      wakeTimer = null;
      armWake();
    }, Math.max(1, Math.floor(remainMs)));
  }

  async function lane() {
    while (true) {
      if (BY_DURATION ? Date.now() >= deadline : next >= AMOUNT) return;
      let wantNs;
      if (RATE) {
        const target = slotTime();
        // 槽位越界（或醒来时已过截止）→ 本轮到此为止。
        // 不判的话每个 lane 会在截止前各预占一个未来槽位、跑完再退出，
        // 实测每轮多出约 CONC 个请求，统计窗口被拉长 5 秒。
        if (target === null) return;
        await sleepUntil(target);
        if (BY_DURATION && Date.now() >= deadline) return;
        wantNs = target;
      } else {
        wantNs = process.hrtime.bigint();
      }
      const i = next++;
      const uid = userIdFor(i);
      if (userMin === null || uid < userMin) userMin = uid;
      if (userMax === null || uid > userMax) userMax = uid;
      const r = MODE === 'detail'
        ? await one(uid, wantNs, 'GET', '/api/voucher/1')
        : await one(uid, wantNs);
      record(r);
    }
  }

  await Promise.all(Array.from({ length: CONC }, () => lane()));
  clearInterval(tick);

  const elapsed = Number(process.hrtime.bigint() - t0Ns) / 1e9;
  // 按类别分别统计：「成功请求 P99」只统计 200 + 业务已受理的样本，
  // 把 429 的极低延迟混进来会把 P99 拉得好看很多。
  const byCat = {};
  const cats = {};
  let totalReqs = 0;
  for (const [k, a] of Object.entries(acc)) {
    const n = Object.values(a.total).reduce((x, y) => x + y, 0);
    totalReqs += n;
    cats[k] = n;
    byCat[k] = {
      n,
      // 分位数由本进程直方图给出，仅供单进程自检；
      // 跨进程的全局分位数必须用 hist 合并后重算（见 bench/ab_p99.py）。
      total: { p50: histPct(a.total, 50), p95: histPct(a.total, 95), p99: histPct(a.total, 99) },
      ttfb: { p50: histPct(a.ttfb, 50), p95: histPct(a.ttfb, 95), p99: histPct(a.ttfb, 99) },
      client_delay: { p50: histPct(a.client_delay, 50), p95: histPct(a.client_delay, 95), p99: histPct(a.client_delay, 99) },
      conn_wait: { p50: histPct(a.conn_wait, 50), p95: histPct(a.conn_wait, 95), p99: histPct(a.conn_wait, 99) },
      send: { p50: histPct(a.send, 50), p95: histPct(a.send, 95), p99: histPct(a.send, 99) },
      body: { p50: histPct(a.body, 50), p95: histPct(a.body, 95), p99: histPct(a.body, 99) },
      hist: {
        total: histPairs(a.total),
        ttfb: histPairs(a.ttfb),
        client_delay: histPairs(a.client_delay),
      },
    };
  }

  // 每秒发送/完成时间线：用来把 ramp-up 与稳态分开，并判断客户端是否追上目标速率。
  // 发送总数直接取 next，不能把 perSecSent 求和 —— 定时器在最后一秒前被
  // clearInterval，求和会漏掉尾部，出现 sent < total 的假象（实测 173 vs 190）。
  console.log(JSON.stringify({
    proc_id: PROC_ID,
    concurrency: CONC,
    target_rate: RATE,
    total: totalReqs,
    elapsed: +elapsed.toFixed(2),
    qps: +(totalReqs / elapsed).toFixed(1),
    by_cat: byCat,
    cats,
    user_min: userMin,
    user_max: userMax,
    user_n: totalReqs,
    // 稳态 QPS：丢掉前 2 秒的 ramp-up，取剩余区间的平均
    steady_qps: perSec.length > 4
      ? +(perSec.slice(2).reduce((a, b) => a + b, 0) / (perSec.length - 2)).toFixed(1)
      : +(totalReqs / elapsed).toFixed(1),
    sent_per_sec: perSecSent,
    done_per_sec: perSec,
    sent_total_check: next,
  }));
  agent.destroy();
})();
