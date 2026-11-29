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
//
// --users 决定 userId 的生成方式（库存桶按 userId % 桶数 选首选桶）：
//   unique      每请求一个连续递增的新用户，桶分布均匀
//   random      每请求一个随机 userId（宽区间），模拟真实用户
//   same-bucket 所有用户都满足 userId % 16 == --bucket，集中打同一个库存桶，
//               用于验证桶热点下的换桶/行锁开销
//
// --rate=N 是开环定速模式：全局每秒恰好发 N 个请求，与并发数解耦。
//   闭环模式（默认，每个 lane 等上一个响应）下「并发」和「到达率」纠缠在一起，
//   无法单独测「低负载」。只有开环才能给出「目标 90/s 实际达成 90/s」的稳态。
//
// 延迟拆分（本文件存在的第二个理由）：
//   总延迟 = 客户端排队 + 建连/写socket + 服务端处理+网络 + 读响应体
//   闭环压测里 600 个 lane 抢同一个事件循环，客户端自身排队可能就有几百毫秒。
//   不拆开就把客户端排队算进「服务端 P99」，会得出完全错误的结论。
//     wait_ms  = 拿到 socket 的时刻 - 本请求该发出的时刻（客户端排队）
//     srv_ms   = 收到响应头 - 请求写完（服务端处理 + 网络往返）
const http = require('http');

const CONC = parseInt(process.argv[2] || '500', 10);
const AMOUNT = parseInt(process.argv[3] || '5000', 10);
const MODE = process.argv[4] || 'seckill';
const BY_DURATION = process.argv.includes('--duration');
const USERS = (process.argv.find((a) => a.startsWith('--users=')) || '--users=unique').split('=')[1];
const BUCKET = parseInt(
  (process.argv.find((a) => a.startsWith('--bucket=')) || '--bucket=0').split('=')[1], 10);
const RATE = (() => {
  const a = process.argv.find((x) => x.startsWith('--rate='));
  return a ? parseFloat(a.split('=')[1]) : null;
})();
const PORT = parseInt(process.env.PORT || '8081', 10);
const agent = new http.Agent({ keepAlive: true, maxSockets: CONC });

function userIdFor(offset, i) {
  if (USERS === 'same-bucket') {
    // 保证 userId % 16 == BUCKET。用全局唯一的 next 序号构造，
    // 避免多个 lane 的局部序号重叠导致同一用户被「一人一单」拦下。
    return (70_000_000_000 + i) * 16 + BUCKET;
  }
  if (USERS === 'random') {
    // 1e15 区间内随机，实际撞号概率可忽略
    return 200_000_000_000_000 + Math.floor(Math.random() * 1_000_000_000_000_000);
  }
  return 50_000_000 + offset * 1_000_000 + i;
}

// 每个请求记录：总耗时、客户端排队、服务端+网络。分类后只留数字，避免对象分配。
function one(userId, wantNs, method = 'POST', path = `/api/voucher/1/seckill?userId=${userId}`) {
  return new Promise((resolve) => {
    let sockNs = 0;
    let sentNs = 0;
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
          else if (res.statusCode === 200 && body.includes('抢券成功')) cat = 'success';
          else if (res.statusCode === 200) cat = 'biz_rejected';
          resolve({
            cat,
            total: Number(endNs - wantNs) / 1e6,
            // 没拿到 socket 时无法拆分，记为 null 而不是 0，避免把缺失样本当成「零排队」。
            wait: sockNs ? Number(sockNs - wantNs) / 1e6 : null,
            srv: sentNs ? Number(hdrNs - sentNs) / 1e6 : null,
          });
        });
      }
    );
    req.on('socket', () => { sockNs = process.hrtime.bigint(); });
    req.on('finish', () => { sentNs = process.hrtime.bigint(); });
    req.on('error', () => resolve({
      cat: 'error', total: Number(process.hrtime.bigint() - wantNs) / 1e6,
      wait: sockNs ? Number(sockNs - wantNs) / 1e6 : null, srv: null,
    }));
    req.end();
  });
}

(async () => {
  // 预热：用 GET 详情页建立 keep-alive 连接。
  // 不能用 POST /seckill 预热 —— 那会产生真实订单，污染本轮统计（实测多出 200 单）。
  await Promise.all(Array.from({ length: Math.min(CONC, 200) }, (_, i) =>
    one(9_000_000 + i, process.hrtime.bigint(), 'GET', '/api/voucher/1')));

  let next = 0;
  let slotSeq = 0;
  const acc = {};       // cat -> { total: [], wait: [], srv: [] }
  const perSec = [];
  const t0 = Date.now();
  const t0Ns = process.hrtime.bigint();
  const deadline = BY_DURATION ? t0 + AMOUNT * 1000 : Infinity;

  // 每秒请求数时间线：用来把 ramp-up 区间和稳态区间分开看。
  const tick = setInterval(() => {
    perSec.push(next - (perSec.total || 0));
    perSec.total = next;
  }, 1000);

  function record(r) {
    const a = (acc[r.cat] = acc[r.cat] || { total: [], wait: [], srv: [] });
    a.total.push(r.total);
    if (r.wait !== null) a.wait.push(r.wait);
    if (r.srv !== null) a.srv.push(r.srv);
  }

  // 开环：按全局槽位时间发送。槽位落后于当前时间说明客户端已经追不上目标速率。
  function slotTime() {
    const s = slotSeq++;
    return t0Ns + BigInt(Math.round((s * 1000) / RATE * 1e6));
  }

  // 等待到某个绝对时刻。
  //
  // 不能用「每 lane 自己 setImmediate 自旋到最后一刻」：那样事件循环里同时有 CONC 个
  // 自旋者，每个请求都要跑一遍，CPU 总量约等于「速率 × 每次自旋时长」。实测 Node 在
  // Windows 上 setTimeout 粒度约 15.6ms，自旋窗口只能压到 2ms 以内才不会把
  // 事件循环堵死；而 600/s 时 2ms × 600 = 1.2s/s，已经超过一个核，于是所有 lane
  // 一起饿死 —— 表现为 srv_p50 恰好等于「并发 ÷ 速率」（空服务也一样）。
  //
  // 改成「只有一个共享等待者」：所有 lane 把自己的槽位挂到队列里，由一个
  // setTimeout 循环按顺序唤醒，不再有 per-request 自旋。代价是唤醒抖动受
  // 定时器粒度影响（实测 Windows 约 15ms），这部分会落在 wait 里，和 srv 分开统计。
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

  async function lane(offset) {
    while (true) {
      if (BY_DURATION ? Date.now() >= deadline : next >= AMOUNT) return;
      let wantNs;
      if (RATE) {
        const target = slotTime();
        await sleepUntil(target);
        wantNs = target;
      } else {
        wantNs = process.hrtime.bigint();
      }
      const i = next++;
      const uid = userIdFor(offset, i);
      const r = MODE === 'detail'
        ? await one(uid, wantNs, 'GET', '/api/voucher/1')
        : await one(uid, wantNs);
      record(r);
    }
  }

  await Promise.all(Array.from({ length: CONC }, (_, k) => lane(k)));
  clearInterval(tick);

  const elapsed = Number(process.hrtime.bigint() - t0Ns) / 1e9;
  const pctOf = (arr, p) => {
    if (!arr || !arr.length) return null;
    const s = [...arr].sort((a, b) => a - b);
    return +s[Math.min(Math.floor(s.length * p / 100), s.length - 1)].toFixed(1);
  };
  // 按类别分别算分位数：「成功请求 P99」必须只统计 200+抢券成功的样本，
  // 把 429 的极低延迟混进来会把 P99 拉得好看很多。
  const byCat = {};
  const cats = {};
  let totalReqs = 0;
  for (const [k, a] of Object.entries(acc)) {
    totalReqs += a.total.length;
    cats[k] = a.total.length;
    byCat[k] = {
      n: a.total.length,
      total: { p50: pctOf(a.total, 50), p95: pctOf(a.total, 95), p99: pctOf(a.total, 99) },
      wait: { p50: pctOf(a.wait, 50), p95: pctOf(a.wait, 95), p99: pctOf(a.wait, 99) },
      srv: { p50: pctOf(a.srv, 50), p95: pctOf(a.srv, 95), p99: pctOf(a.srv, 99) },
    };
  }
  console.log(JSON.stringify({
    concurrency: CONC, target_rate: RATE, total: totalReqs, elapsed: +elapsed.toFixed(2),
    qps: +(totalReqs / elapsed).toFixed(1),
    by_cat: byCat,
    cats,
    // 稳态 QPS：丢掉前 2 秒的 ramp-up，取剩余区间的平均
    steady_qps: perSec.length > 4
      ? +(perSec.slice(2).reduce((a, b) => a + b, 0) / (perSec.length - 2)).toFixed(1)
      : +(totalReqs / elapsed).toFixed(1),
    per_sec: perSec,
  }));
  agent.destroy();
})();
