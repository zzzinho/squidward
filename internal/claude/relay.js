// 작업 컨테이너의 유일한 출구. argv 의 목적지 하나만 통과. https 는 CONNECT, http 는 절대 URL 요청.
'use strict';
const http = require('node:http');
const net = require('node:net');

const target = new URL(process.argv[1]);
const secure = target.protocol === 'https:';
const port = Number(target.port || (secure ? 443 : 80));
const host = target.hostname.replace(/^\[|\]$/g, '');
const authority = `${target.hostname}:${port}`;
const env = process.env;

// 상위 프록시는 Docker 설정이 넣은 변수. 고르는 순서는 Claude Code 와 같음.
function upstream() {
  const raw = env.https_proxy || env.HTTPS_PROXY || env.http_proxy || env.HTTP_PROXY;
  const skip = (env.no_proxy || env.NO_PROXY || '').split(/[\s,]+/).filter(Boolean);
  const name = target.hostname;
  if (!raw || skip.some((s) => s === '*' || name === s.replace(/^\./, '') || name.endsWith('.' + s.replace(/^\./, '')))) return null;
  let url;
  try {
    url = new URL(raw.includes('://') ? raw : 'http://' + raw);
  } catch {
    // 오류 문구에는 비밀번호가 든 값이 담길 수 있음.
    throw new Error('상위 프록시 주소를 해석할 수 없음');
  }
  if (url.protocol !== 'http:') throw new Error('상위 프록시는 http:// 만 지원');
  const headers = {};
  if (url.username) {
    const credential = `${decodeURIComponent(url.username)}:${decodeURIComponent(url.password)}`;
    headers['proxy-authorization'] = 'Basic ' + Buffer.from(credential).toString('base64');
  }
  return { host: url.hostname.replace(/^\[|\]$/g, ''), port: Number(url.port || 80), headers };
}

let proxy;
try {
  proxy = upstream();
} catch (e) {
  console.log(e.message);
  process.exit(1);
}

// open 은 목적지까지의 터널.
function open(done, fail) {
  if (!proxy) {
    const socket = net.connect(port, host, () => done(socket, Buffer.alloc(0)));
    socket.on('error', fail);
    return socket;
  }
  const request = http.request({ host: proxy.host, port: proxy.port, method: 'CONNECT', path: authority,
    headers: { host: authority, ...proxy.headers } });
  request.on('connect', (res, socket, head) => {
    socket.on('error', fail);
    if (res.statusCode !== 200) {
      socket.destroy();
      fail(new Error(`상위 프록시 응답 ${res.statusCode}`));
      return;
    }
    done(socket, head);
  });
  request.on('error', fail);
  request.end();
  return request;
}

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url);
  } catch {}
  if (secure || !url || url.protocol !== 'http:' || url.hostname !== target.hostname || Number(url.port || 80) !== port) {
    console.log(`거절: ${req.method} ${url ? url.host : '알 수 없는 주소'}`);
    res.writeHead(403).end();
    return;
  }
  const headers = { ...req.headers, host: url.host };
  delete headers['proxy-connection'];
  delete headers['proxy-authorization'];
  const out = http.request(proxy
    ? { host: proxy.host, port: proxy.port, method: req.method, path: url.href, headers: { ...headers, ...proxy.headers } }
    : { host, port, method: req.method, path: url.pathname + url.search, headers });
  out.on('response', (back) => {
    res.writeHead(back.statusCode, back.headers);
    res.flushHeaders();
    back.pipe(res);
    back.on('error', () => res.destroy());
  });
  out.on('error', (e) => {
    console.log(`연결 실패: ${e.code || e.message}`);
    if (res.headersSent) res.destroy();
    else res.writeHead(502).end();
  });
  res.on('close', () => out.destroy());
  req.pipe(out);
});

server.on('connect', (req, client, head) => {
  client.on('error', () => client.destroy());
  if (!secure || req.url.toLowerCase() !== authority) {
    console.log(`거절: CONNECT ${req.url}`);
    client.end('HTTP/1.1 403 Forbidden\r\n\r\n');
    return;
  }
  let remote;
  const pending = open((socket, early) => {
    remote = socket;
    socket.on('close', () => client.destroy());
    client.write('HTTP/1.1 200 Connection Established\r\n\r\n');
    client.write(early);
    socket.write(head);
    socket.pipe(client);
    client.pipe(socket);
  }, (e) => {
    console.log(`연결 실패: ${e.code || e.message}`);
    if (remote) client.destroy();
    else client.end('HTTP/1.1 502 Bad Gateway\r\n\r\n');
  });
  client.on('close', () => (remote || pending).destroy());
});

server.on('clientError', (e, socket) => socket.destroy());
// 별칭은 작업 네트워크에만 있어, 기본 네트워크 쪽에는 열리지 않음.
server.listen(3128, 'relay', () => console.log('중계 시작'));
