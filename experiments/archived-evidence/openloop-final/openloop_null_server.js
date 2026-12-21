#!/usr/bin/env node
'use strict';

/**
 * Isolated zero-business-cost calibration server for open-loop client floor checks.
 *
 * Binds only inside the internal-only Docker Compose network (no host ports).
 * Mirrors the exact HTTP path & response shape used by openloop_client.js so
 * keep-alive pooling, request serialization, and response parsing are calibrated
 * under identical client-side cost.
 */

const http = require('http');

const DEFAULT_HOST = '0.0.0.0';
const DEFAULT_PORT = 8099;

function createNullServer() {
  let seq = 1;
  return http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      if (req.method === 'GET' && req.url === '/api/voucher/1') {
        const body = '{"id":1,"stock":1000000}';
        res.writeHead(200, {
          'Content-Type': 'application/json; charset=utf-8',
          'Content-Length': Buffer.byteLength(body),
          Connection: 'keep-alive',
        });
        res.end(body);
        return;
      }
      if (req.method === 'POST' && req.url && req.url.startsWith('/api/voucher/1/seckill?userId=')) {
        const oid = seq++;
        const body = `{"code":200,"message":"抢券成功 订单号：${oid}","data":${oid}}`;
        res.writeHead(200, {
          'Content-Type': 'application/json; charset=utf-8',
          'Content-Length': Buffer.byteLength(body),
          Connection: 'keep-alive',
        });
        res.end(body);
        return;
      }
      const body = '{"error":"not_found"}';
      res.writeHead(404, {
        'Content-Type': 'application/json; charset=utf-8',
        'Content-Length': Buffer.byteLength(body),
      });
      res.end(body);
    });
  });
}

if (require.main === module) {
  const port = parseInt(process.env.NULL_SERVER_PORT || String(DEFAULT_PORT), 10);
  if (port !== DEFAULT_PORT) {
    console.error(`refusing non-pinned null_server port ${port}; only ${DEFAULT_PORT} is allowed`);
    process.exit(2);
  }
  const server = createNullServer();
  server.keepAliveTimeout = 60_000;
  server.headersTimeout = 65_000;
  server.maxRequestsPerSocket = 0;
  server.listen(port, DEFAULT_HOST, () => {
    console.log(JSON.stringify({ status: 'listening', host: DEFAULT_HOST, port }));
  });
}

module.exports = { createNullServer, DEFAULT_PORT };
