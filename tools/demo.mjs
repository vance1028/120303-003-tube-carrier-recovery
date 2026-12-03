// 端到端演练：用可控的设备替身分阶段投喂来件，驱动中心调度完成
// 发筒许可 → 行进脉冲 → 控制器复位 → 定位不明 → 风险锁定 → 人工找回 → 扫码续运签收。
// 运行：node tools/demo.mjs

import { createServer } from 'node:net';
import { createInterface } from 'node:readline';
import { CentralService, buildScheduler } from '../src/central.mjs';
import { callConsole } from '../src/console.mjs';

const sleep = ms => new Promise(r => setTimeout(r, ms));

// 可动态追加来件的设备替身：保留资料协议（poll 分页 + command 收讫）
function controllablePeer(report) {
  const streams = new Map();
  const server = createServer(socket => {
    const lines = createInterface({ input: socket, crlfDelay: Infinity });
    socket.on('error', () => lines.close());
    lines.on('line', line => {
      const req = JSON.parse(line);
      if (req.op === 'command') {
        report(req);
        return socket.write(JSON.stringify({ kind: 'transport-ack', id: req.id }) + '\n');
      }
      const records = streams.get(req.stream) ?? [];
      const end = Math.min(req.offset + req.limit, records.length);
      for (let i = req.offset; i < end; i++) {
        socket.write(JSON.stringify({ kind: 'input', stream: req.stream, offset: i, record: records[i] }) + '\n');
      }
      socket.write(JSON.stringify({ kind: 'end', next: end, complete: end === records.length }) + '\n');
    });
  });
  return {
    server,
    append(stream, record) {
      if (!streams.has(stream)) streams.set(stream, []);
      streams.get(stream).push(record);
    },
  };
}

const peer = controllablePeer(cmd => console.log('  [设备收讫命令]', JSON.stringify(cmd.data)));
await new Promise(r => peer.server.listen(0, '127.0.0.1', r));
const service = new CentralService(await buildScheduler(new URL('../inputs.json', import.meta.url)));
service.addPeer({
  name: 'west', host: '127.0.0.1', port: peer.server.address().port,
  scopes: ['pj', 'main', 'hm', 'aux', 'west'], streams: ['signals', 'zoneSignals'],
  reconnectMs: 50, pollIntervalMs: 40,
});
const consoleAddr = await service.startConsole('127.0.0.1', 0);
service.start();
const endpoint = { host: '127.0.0.1', port: consoleAddr.port };
const wait = async check => { while (!check()) await sleep(20); };
const step = (title, fn) => (console.log('\n— ' + title), fn());

await step('1) t1 在 P 封签、换向到位，值班员取得 P→H 发筒许可', async () => {
  peer.append('signals', { controller: 'pj', boot: 'b1', seq: 1, kind: 'scan', node: 'P', seal: 't1' });
  await wait(() => service.scheduler.carriers.has('t1'));
  peer.append('signals', { controller: 'pj', boot: 'b1', seq: 2, kind: 'direction-ready', pool: 'pj', toward: 'J' });
  peer.append('signals', { controller: 'main', boot: 'g0', seq: 1, kind: 'direction-ready', pool: 'main', toward: 'H' });
  await callConsole(endpoint, { kind: 'new-request', id: 'd1', seal: 't1', from: 'P', to: 'H' });
  await wait(() => ['permitted', 'active'].includes(service.scheduler.requests.get('d1').state));
  const req = service.scheduler.requests.get('d1');
  console.log('   许可:', req.state, req.sendId);
});

await step('2) 计数脉冲证明 t1 已离开 P，但不能签收', async () => {
  peer.append('signals', { controller: 'pj', boot: 'b1', seq: 3, kind: 'beam', pool: 'pj', toward: 'J' });
  await wait(() => service.scheduler.requests.get('d1').state === 'active');
  console.log('   d1 状态:', service.scheduler.requests.get('d1').state, '（脉冲无身份，仅推进前沿）');
});

await step('3) main 控制器复位，反馈丢失，t1 升级为定位不明', async () => {
  peer.append('signals', { controller: 'main', boot: 'g1', seq: 1, kind: 'boot' });
  await wait(() => service.scheduler.carriers.get('t1').state === 'uncertain');
  const located = await callConsole(endpoint, { kind: 'locate-carrier', seal: 't1' });
  console.log('   t1:', located.state, '可能管段:', located.possiblePools.join(','));
});

await step('4) 逆向请求想借用 main，被风险锁定挡住；不相交线路不受影响', async () => {
  peer.append('signals', { controller: 'aux', boot: 'a1', seq: 1, kind: 'scan', node: 'D', seal: 't3' });
  peer.append('signals', { controller: 'aux', boot: 'a1', seq: 2, kind: 'direction-ready', pool: 'aux', toward: 'W' });
  await callConsole(endpoint, { kind: 'new-request', id: 'd3', seal: 't3', from: 'D', to: 'W' });
  const d3 = service.scheduler.requests.get('d3');
  console.log('   不相交的 aux 线路 d3:', d3.state, '（独立发放，未受 main 风险影响）');
  const board = await callConsole(endpoint, { kind: 'board' });
  console.log('   main 风险载筒:', board.pools.find(p => p.pool === 'main').riskCarriers);
});

await step('5) 值班员查检修口，登记人工取回 t1，main 风险释放', async () => {
  const view = await callConsole(endpoint, { kind: 'inspect-port', port: 'port-H7' });
  console.log('   port-H7：另一端仍可控 =', view.otherEndStillControls, '可能载筒 =', view.possibleCarriers.map(c => c.seal).join(','));
  await callConsole(endpoint, { kind: 'register-recovery', id: 'r1', pool: 'main', port: 'port-H7', seal: 't1', disposition: 'continue' });
  console.log('   取回后 main 风险载筒:', service.scheduler.riskCarriers('main'));
});

await step('6) t1 在 H 扫码重新进入，原请求续运到站并签收', async () => {
  peer.append('zoneSignals', { id: 'w2', zone: 'west', boot: 'w7', seq: 1, kind: 'seal-scan', carrier: 't1', node: 'H' });
  await wait(() => service.scheduler.requests.get('d1').state === 'arrived');
  const signed = await callConsole(endpoint, { kind: 'sign-off', requestId: 'd1' });
  console.log('   签收:', signed.state, '物证节点 =', service.scheduler.carriers.get('t1').node);
});

await step('7) 值班员总览', async () => {
  const board = await callConsole(endpoint, { kind: 'board' });
  console.log('   载筒:', board.carriers.map(c => `${c.seal}=${c.state}@${c.node ?? c.port ?? '?'}`).join('  '));
  console.log('   请求:', board.requests.map(r => `${r.id}=${r.state}`).join('  '));
  console.log('   等待队列:', board.waitQueue.map(w => w.request).join(',') || '（空）');
});

await service.stop();
await new Promise(r => peer.server.close(r));
console.log('\n演练完成，进程正常退出。');
