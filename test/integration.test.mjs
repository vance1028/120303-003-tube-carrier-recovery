import assert from 'node:assert/strict';
import { request as httpRequest } from 'node:http';
import test from 'node:test';
import { fixturePeer } from '../tools/fixture-peer.mjs';
import { CentralService, buildScheduler } from '../src/central.mjs';
import { callConsole, subscribe } from '../src/console.mjs';

// 用原生 http（agent:false，连接用完即关）代替 fetch，避免 undici keep-alive 让测试进程保活
function postJson(port, path, body) {
  return new Promise((resolve, reject) => {
    const payload = Buffer.from(JSON.stringify(body));
    const req = httpRequest({
      host: '127.0.0.1', port, path, method: 'POST',
      headers: { 'content-type': 'application/json', 'content-length': payload.length, connection: 'close' },
      agent: false,
    }, res => {
      const chunks = [];
      res.on('data', c => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString() }));
    });
    req.on('error', reject);
    req.end(payload);
  });
}

function getOnce(port, path) {
  return new Promise((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port, path, method: 'GET', headers: { connection: 'close' }, agent: false }, res => {
      res.resume();
      res.on('end', () => resolve({ status: res.statusCode }));
    });
    req.on('error', reject);
    req.end();
  });
}

function startPeer(data) {
  const server = fixturePeer(data, () => {});
  return new Promise(resolve => server.listen(0, '127.0.0.1', () => resolve({ server, port: server.address().port })));
}

// t.after 按注册正序执行：先注册先跑。因此先登记 service.stop（销毁所有 PeerClient
// socket），再登记 fixture.close，这样服务停止后 fixture server 才能顺利关闭。
function scheduleCleanup(t, bundle, ...peerServers) {
  t.after(() => bundle.service.stop());
  for (const server of peerServers) t.after(() => new Promise(r => server.close(r)));
}

async function makeService(peers) {
  const scheduler = await buildScheduler(new URL('../inputs.json', import.meta.url));
  const service = new CentralService(scheduler);
  for (const spec of peers) service.addPeer({ ...spec, reconnectMs: 30, pollIntervalMs: 30 });
  const consoleAddr = await service.startConsole('127.0.0.1', 0);
  const httpAddr = await service.startHttp('127.0.0.1', 0);
  service.start();
  return {
    service, scheduler,
    waitUntil: makeWaiter(),
    console: { host: '127.0.0.1', port: consoleAddr.port },
    http: { host: '127.0.0.1', port: httpAddr.port },
  };
}

// 轮询式等待（定时器 unref，不钉住事件循环；先同步检查一次以覆盖注册前已满足的条件）
function makeWaiter() {
  return function waitUntil(check, timeout = 2000, interval = 20) {
    const initial = check();
    if (initial) return Promise.resolve(initial);
    return new Promise((resolve, reject) => {
      const deadline = Date.now() + timeout;
      const poll = setInterval(() => {
        const value = check();
        if (value) {
          clearInterval(poll);
          resolve(value);
        } else if (Date.now() >= deadline) {
          clearInterval(poll);
          reject(new Error('等待条件超时'));
        }
      }, interval);
      poll.unref?.();
    });
  };
}

test('端到端：设备来件经 TCP 轮询驱动许可，发令台签收与查找', async t => {
  const peerData = {
    signals: [
      { controller: 'pj', boot: 'b1', seq: 1, kind: 'scan', node: 'P', seal: 't1' },
      { controller: 'pj', boot: 'b1', seq: 2, kind: 'direction-ready', pool: 'pj', toward: 'J' },
      { controller: 'main', boot: 'g0', seq: 1, kind: 'direction-ready', pool: 'main', toward: 'H' },
      { controller: 'pj', boot: 'b1', seq: 3, kind: 'beam', pool: 'pj', toward: 'J' },
    ],
  };
  const peer = await startPeer(peerData);
  const bundle = await makeService([{
    name: 'west-ctrl', host: '127.0.0.1', port: peer.port,
    scopes: ['pj', 'main', 'hm'], streams: ['signals'],
  }]);
  scheduleCleanup(t, bundle, peer.server);

  await bundle.waitUntil(() => bundle.scheduler.carriers.has('t1'));
  const req = await callConsole(bundle.console, { kind: 'new-request', id: 'd1', seal: 't1', from: 'P', to: 'H' });
  // 许可发放时若已有先到脉冲完成对账，状态可能直接是 active
  assert.ok(['permitted', 'active'].includes(req.state));
  await bundle.waitUntil(() => ['active', 'arrived'].includes(bundle.scheduler.requests.get('d1').state));

  // HTTP 物证入口：独立封签读头确认到站
  const res = await postJson(bundle.http.port, '/feed', { stream: 'confirmedStops', record: { node: 'H', seal: 't1', at: 31 } });
  assert.equal(res.status, 202);
  await bundle.waitUntil(() => bundle.scheduler.requests.get('d1').state === 'arrived');
  const signed = await callConsole(bundle.console, { kind: 'sign-off', requestId: 'd1' });
  assert.equal(signed.state, 'signed');
  const located = await callConsole(bundle.console, { kind: 'locate-carrier', seal: 't1' });
  assert.equal(located.confirmedNode, 'H');
  assert.equal(located.signable, false);
});

test('断连后独立重连：offset 续读，新 boot 纪元不串单', async t => {
  // 两个进程内 fixture 服务器模拟同一设备的两次生命周期
  const first = await startPeer({ signals: [
    { controller: 'pj', boot: 'b1', seq: 1, kind: 'scan', node: 'P', seal: 't9' },
  ] });
  const bundle = await makeService([{
    name: 'pj-ctrl', host: '127.0.0.1', port: first.port,
    scopes: ['pj'], streams: ['signals'], reconnectMs: 30,
  }]);
  const client = bundle.service.peers[0];
  await bundle.waitUntil(() => bundle.scheduler.carriers.has('t9'));

  // 设备“掉电”：销毁客户端当前连接（释放钉住 server 的 socket），客户端保持存活待重连
  client.detach();
  await bundle.waitUntil(() => bundle.scheduler.isScopeConnected('pj') === false);
  await new Promise(r => first.server.close(r));
  assert.equal(bundle.scheduler.carriers.get('t9').node, 'P');

  // 设备以新 boot 在新端口重启，来件从 offset 0 重新提供
  const second = await startPeer({ signals: [
    { controller: 'pj', boot: 'b2', seq: 1, kind: 'boot' },
    { controller: 'pj', boot: 'b2', seq: 2, kind: 'direction-ready', pool: 'pj', toward: 'J' },
  ] });
  scheduleCleanup(t, bundle, second.server);
  // 全新设备进程：资料从 offset 0 重新提供，传输偏移归零；身份仍按 boot/seq 判别
  client.updateEndpoint({ host: '127.0.0.1', port: second.port }, { resetOffsets: true });
  await bundle.waitUntil(() => bundle.scheduler.isScopeConnected('pj') === true, 4000);
  await bundle.waitUntil(() => bundle.scheduler.ledger.currentBoot('pj') === 'b2', 4000);
  // 身份账按 (boot, seq) 区分：新 boot 的 seq=1 不是旧 boot 的重复件
  assert.equal(bundle.scheduler.directions.get('pj')?.ready, true);
  assert.equal(bundle.scheduler.carriers.get('t9').node, 'P'); // 连接事件不改物证
});

test('命令按 scope 路由，transport-ack 不代表业务结果', async t => {
  const received = [];
  const server = fixturePeer({ signals: [] }, value => received.push(value));
  await new Promise(r => server.listen(0, '127.0.0.1', r));
  const bundle = await makeService([{
    name: 'pj-ctrl', host: '127.0.0.1', port: server.address().port,
    scopes: ['pj', 'main', 'hm'], streams: ['signals'],
  }]);
  scheduleCleanup(t, bundle, server);
  await bundle.waitUntil(() => bundle.scheduler.isScopeConnected('pj'));
  // 登记请求会触发 pj 换向命令
  bundle.scheduler.ingest('signals', { controller: 'pj', boot: 'b1', seq: 1, kind: 'scan', node: 'P', seal: 't3' });
  bundle.scheduler.registerRequest({ id: 'd3', seal: 't3', from: 'P', to: 'H' });
  await bundle.waitUntil(() => received.some(v => v.data?.kind === 'direction-request'));
  const cmd = received.find(v => v.data?.kind === 'direction-request');
  assert.equal(cmd.data.pool, 'pj');
  // 没有 direction-ready 之前，许可不得发放
  assert.equal(bundle.scheduler.requests.get('d3').state, 'blocked');
});

test('事件订阅：发令台能实时看到许可、受阻与放行', async t => {
  const peer = await startPeer({ signals: [
    { controller: 'aux', boot: 'a1', seq: 1, kind: 'scan', node: 'D', seal: 't3' },
  ] });
  const bundle = await makeService([{
    name: 'aux-ctrl', host: '127.0.0.1', port: peer.port,
    scopes: ['aux'], streams: ['signals'],
  }]);
  scheduleCleanup(t, bundle, peer.server);
  await bundle.waitUntil(() => bundle.scheduler.carriers.has('t3'));

  const events = [];
  // 先建立订阅并等待握手确认，再触发动作，避免错过事件
  const socket = subscribe(bundle.console, entry => events.push(entry));
  await socket.ready;
  // socket 必须在 service.stop（正序先执行的清理）之前销毁，否则会钉住 console server
  t.after(() => socket.destroy());
  scheduleCleanup(t, bundle, peer.server);
  bundle.scheduler.registerRequest({ id: 'd3', seal: 't3', from: 'D', to: 'W' });
  await bundle.waitUntil(() => events.some(e => e.type === 'direction-command'));
  const board = await callConsole(bundle.console, { kind: 'board' });
  assert.ok(board.waitQueue.some(w => w.request === 'd3'));
  assert.ok(board.pools.find(p => p.pool === 'aux').blockers.some(b => b.request === 'd3'));
});

test('HTTP 入口拒绝非法 stream 与畸形报文', async t => {
  const peer = await startPeer({});
  const bundle = await makeService([{ name: 'x', host: '127.0.0.1', port: peer.port, scopes: [], streams: [] }]);
  scheduleCleanup(t, bundle, peer.server);
  // 未公布的数据流 -> 400
  const bad = await postJson(bundle.http.port, '/feed', { stream: 'not-a-stream', record: {} });
  assert.equal(bad.status, 400);
  // 公布但中心不接受实时注入的静态流 -> 422
  const rejected = await postJson(bundle.http.port, '/feed', { stream: 'network', record: {} });
  assert.equal(rejected.status, 422);
  const ok = await getOnce(bundle.http.port, '/health');
  assert.equal(ok.status, 200);
});
