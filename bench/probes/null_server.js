// 极简本地服务：立即返回 200，用来隔离压测客户端的定速/排队误差。
const http = require('http');
const port = parseInt(process.argv[2] || '8099', 10);
http.createServer((req, res) => { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); })
  .listen(port, '127.0.0.1', () => console.log('listening ' + port));
