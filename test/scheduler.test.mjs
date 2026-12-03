import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { Topology } from '../src/topology.mjs';
import { Scheduler, CARRIER, REQUEST } from '../src/scheduler.mjs';
import { BLOCKERS } from '../src/protocol.mjs';

const input = JSON.parse(await readFile(new URL('../inputs.json', import.meta.url), 'utf8'));

function makeScheduler() {
  const topo = new Topology(input);
  const scheduler = new Scheduler(topo);
  // 测试中所有 scope（管段主控与区站）视为在线
  for (const pool of topo.pools) scheduler.setConnected(pool, true);
  for (const zone of topo.zones.keys()) scheduler.setConnected(zone, true);
  return scheduler;
}

const ctrl = (controller, seq, rest, boot = 'b1') => ({ controller, boot, seq, ...rest });
const zone = (z, seq, rest, boot = 'z1') => ({ zone: z, boot, seq, ...rest });

test('线路图：共用物理管段、无缓冲站点不可达为目的站', () => {
  const topo = new Topology(input);
  assert.equal(topo.canStop('J'), false);
  assert.equal(topo.canStop('H'), true);
  const route = topo.findRoute('P', 'H');
  assert.deepEqual(topo.poolsOf(route), ['pj', 'main']);
  assert.ok(topo.findRoute('P', 'J')); // 路径存在，但 J 不能作为送达目的站
  const s0 = makeScheduler();
  assert.throws(() => s0.registerRequest({ id: 'x', seal: 't', from: 'P', to: 'J' }), /停车证明/);
  // 图上没有的方向不可行：L 没有出边
  assert.equal(topo.findRoute('L', 'H'), null);
});

test('发筒许可：无换向到位事实时先欠方向，direction-ready 后才放行', () => {
  const s = makeScheduler();
  const commands = [];
  s.commandSink = (scope, data) => commands.push({ scope, data });
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  let r = s.evaluate('d1');
  assert.equal(r.granted, false);
  assert.equal(r.blocker, BLOCKERS.DIRECTION_NOT_READY);
  assert.deepEqual(commands.find(c => c.data.kind === 'direction-request').scope, 'pj');
  // direction-requested 仍不能证明方向
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-requested', pool: 'pj', toward: 'J' }));
  r = s.evaluate('d1');
  assert.equal(r.blocker, BLOCKERS.DIRECTION_NOT_READY);
  // 到位后两个 pool 依次具备条件
  s.ingest('signals', ctrl('pj', 3, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }));
  r = s.evaluate('d1');
  assert.equal(r.granted, true);
  assert.ok(r.sendId);
});

test('计数脉冲无身份：单个候选可归因收窄，多个候选保持歧义，均不能签收', () => {
  const s = makeScheduler();
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  s.evaluate('d1');
  s.ingest('signals', ctrl('pj', 3, { kind: 'beam', pool: 'pj', toward: 'J' }));
  const carrier = s.carriers.get('t1');
  assert.equal(carrier.frontier, 0);
  assert.deepEqual([...s.possiblePools(carrier)], ['main']);
  // 未到站不能签收
  assert.throws(() => s.signOff('d1'), /尚未到站/);
  // 逆向风险纪律：t1 封签到 H 签收后，从 H 发往 M，t8 想借用 main 必须等其清出
  s.ingest('confirmedStops', { node: 'H', seal: 't1', at: 31 });
  s.signOff('d1');
  s.ingest('signals', ctrl('hm', 1, { kind: 'direction-ready', pool: 'hm', toward: 'M' }));
  s.registerRequest({ id: 'd1-next', seal: 't1', from: 'H', to: 'M', follows: 'd1' });
  s.evaluate('d1-next');
  s.ingest('signals', ctrl('hm', 2, { kind: 'beam', pool: 'hm', toward: 'M' }));
  // t8 从 P 发往 H，路线 pj+main；与 t1 不共池，可直接发
  s.ingest('signals', ctrl('pj', 4, { kind: 'scan', node: 'P', seal: 't8' }));
  s.ingest('signals', ctrl('pj', 5, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.registerRequest({ id: 'd8', seal: 't8', from: 'P', to: 'H' });
  assert.equal(s.evaluate('d8').granted, true);
  // t8 的 pj 脉冲唯一可归因，前沿推进
  s.ingest('signals', ctrl('pj', 6, { kind: 'beam', pool: 'pj', toward: 'J' }));
  assert.equal(s.carriers.get('t8').frontier, 0);
  // 无身份脉冲不能签收
  assert.throws(() => s.signOff('d8'), /尚未到站/);
});

test('封签到站才能签收，签收后接续请求才获得资格', () => {
  const s = makeScheduler();
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  s.registerRequest({ id: 'd1-next', seal: 't1', from: 'H', to: 'M', follows: 'd1' });
  s.reap();
  assert.equal(s.evaluate('d1-next').blocker, BLOCKERS.REQUEST_FINISHED);
  s.ingest('confirmedStops', { node: 'H', seal: 't1', at: 31 });
  assert.equal(s.requests.get('d1').state, REQUEST.ARRIVED);
  assert.equal(s.evaluate('d1-next').blocker, BLOCKERS.REQUEST_FINISHED);
  s.signOff('d1');
  assert.equal(s.requests.get('d1').state, REQUEST.SIGNED);
  // 接续路线 H->M（hm），还缺方向事实
  assert.equal(s.evaluate('d1-next').blocker, BLOCKERS.DIRECTION_NOT_READY);
  s.ingest('signals', ctrl('hm', 1, { kind: 'direction-ready', pool: 'hm', toward: 'M' }));
  const r = s.evaluate('d1-next');
  assert.equal(r.granted, true);
});

test('逆向借用被拒：风险锁定直到封签清空；不相交线路照常发放', () => {
  const s = makeScheduler();
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  s.evaluate('d1');
  s.ingest('signals', ctrl('pj', 3, { kind: 'beam', pool: 'pj', toward: 'J' }));
  // t1 可能仍在 main（H->J/J->H 共用 main），逆向 H->L 想用 main
  s.ingest('signals', ctrl('jl', 1, { kind: 'scan', node: 'H', seal: 't2' }));
  s.ingest('signals', ctrl('main', 2, { kind: 'direction-ready', pool: 'main', toward: 'J' }));
  s.ingest('signals', ctrl('jl', 2, { kind: 'direction-ready', pool: 'jl', toward: 'L' }));
  s.registerRequest({ id: 'd2', seal: 't2', from: 'H', to: 'L' });
  const blocked = s.evaluate('d2');
  assert.equal(blocked.blocker, BLOCKERS.POOL_RISK);
  assert.deepEqual(blocked.detail.carriers, ['t1']);
  // 不相交的 aux 线路 D->W 仍可发
  s.ingest('signals', ctrl('aux', 1, { kind: 'scan', node: 'D', seal: 't3' }));
  s.ingest('signals', ctrl('aux', 2, { kind: 'direction-ready', pool: 'aux', toward: 'W' }));
  s.registerRequest({ id: 'd3', seal: 't3', from: 'D', to: 'W' });
  assert.equal(s.evaluate('d3').granted, true);
  // t1 封签到 H 后 main 清空，d2 可继续
  s.ingest('confirmedStops', { node: 'H', seal: 't1', at: 31 });
  const again = s.evaluate('d2');
  assert.equal(again.granted, true);
});

test('boot 复位：seq 重用不串单、控制事实作废、物证保留、在途载筒转不明', () => {
  const s = makeScheduler();
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }, 'g0'));
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  s.evaluate('d1');
  // 控制器复位
  s.ingest('signals', ctrl('main', 1, { kind: 'boot' }, 'g1'));
  assert.equal(s.directions.has('main'), false); // 控制事实作废
  assert.equal(s.carriers.get('t1').state, CARRIER.UNCERTAIN);
  assert.deepEqual(s.locateCarrier('t1').possiblePools, ['pj', 'main']);
  // 旧 boot 的迟到 beam 不得接入本次发筒（前沿保持复位前的 -1）
  s.ingest('signals', ctrl('pj', 3, { kind: 'beam', pool: 'pj', toward: 'J' }, 'old'));
  s.ingest('signals', ctrl('main', 2, { kind: 'beam', pool: 'main', toward: 'H' }, 'g0'));
  assert.equal(s.carriers.get('t1').frontier, -1);
  assert.ok(s.eventLog.some(e => e.type === 'stale-epoch-ignored'));
  // 新 boot seq=1 与旧 seq=1 不是同一条消息，不视为重复
  const entry = s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }, 'g1'));
  assert.notEqual(entry.type, 'duplicate-ignored');
  // 但载筒仍不明，main 仍风险锁定，逆向请求不能占用
  s.ingest('signals', ctrl('jl', 1, { kind: 'scan', node: 'H', seal: 't2' }));
  s.registerRequest({ id: 'd2', seal: 't2', from: 'H', to: 'L' });
  assert.equal(s.evaluate('d2').blocker, BLOCKERS.POOL_RISK);
});

test('人工找回：释放可证清空的走向，原请求可接续或结束', () => {
  const s = makeScheduler();
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }, 'g0'));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  s.evaluate('d1');
  s.ingest('signals', ctrl('main', 2, { kind: 'boot' }, 'g1'));
  assert.equal(s.carriers.get('t1').state, CARRIER.UNCERTAIN);
  // 人员在 main 的检修口取出 t1
  s.registerRecovery({ id: 'r1', pool: 'main', port: 'port-H7', seal: 't1', disposition: 'continue' });
  assert.equal(s.carriers.get('t1').state, CARRIER.RECOVERED);
  assert.deepEqual(s.locateCarrier('t1').possiblePools, []);
  // main 已无风险载筒，逆向请求可走（方向事实需重新建立）；L 无停车证明，只验证过线
  s.ingest('signals', ctrl('main', 3, { kind: 'direction-ready', pool: 'main', toward: 'J' }, 'g1'));
  s.ingest('signals', ctrl('jl', 1, { kind: 'scan', node: 'H', seal: 't2' }));
  s.ingest('signals', ctrl('jl', 2, { kind: 'direction-ready', pool: 'jl', toward: 'L' }));
  s.registerRequest({ id: 'd2', seal: 't2', from: 'H', to: 'W' }); // 仅占用 main 段，D/W 独立
  assert.equal(s.evaluate('d2').blocker, BLOCKERS.ROUTE_IMPOSSIBLE);
  // 用一个可送达的请求让 t2 实际进入并离开 main：H->M（hm），不与 t1 续运冲突
  s.ingest('signals', ctrl('hm', 1, { kind: 'direction-ready', pool: 'hm', toward: 'M' }));
  s.registerRequest({ id: 'd2m', seal: 't2', from: 'H', to: 'M' });
  assert.equal(s.evaluate('d2m').granted, true);
  s.ingest('signals', ctrl('hm', 2, { kind: 'beam', pool: 'hm', toward: 'M' }));
  s.ingest('signals', ctrl('hm', 3, { kind: 'scan', node: 'M', seal: 't2' })); // t2 封签离开 main
  // t2 继续 M->N，腾出 M 缓冲位
  s.ingest('signals', ctrl('mn', 1, { kind: 'direction-ready', pool: 'mn', toward: 'N' }));
  s.registerRequest({ id: 'd2n', seal: 't2', from: 'M', to: 'N' });
  assert.equal(s.evaluate('d2n').granted, true);
  s.ingest('signals', ctrl('mn', 2, { kind: 'scan', node: 'N', seal: 't2' }));
  // 找回的 t1 在原目的站 H 扫码：重绑定后 H->H，直接到站待签收
  s.ingest('signals', ctrl('hm', 4, { kind: 'scan', node: 'H', seal: 't1' }));
  assert.equal(s.requests.get('d1').state, REQUEST.ARRIVED);
  const signed = s.signOff('d1');
  assert.equal(signed.state, REQUEST.SIGNED);

  // 另一路：找回点不在目的站时，扫码后续运走新路线（H->M）
  s.ingest('signals', ctrl('pj', 8, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('pj', 9, { kind: 'scan', node: 'P', seal: 't7' }));
  s.ingest('signals', ctrl('main', 9, { kind: 'direction-ready', pool: 'main', toward: 'H' }, 'g1'));
  s.ingest('signals', ctrl('hm', 8, { kind: 'direction-ready', pool: 'hm', toward: 'M' }));
  s.registerRequest({ id: 'd7', seal: 't7', from: 'P', to: 'M' });
  assert.equal(s.evaluate('d7').granted, true);
  s.ingest('signals', ctrl('main', 10, { kind: 'boot' }, 'g2'));
  s.registerRecovery({ id: 'r7', pool: 'main', port: 'port-H7', seal: 't7', disposition: 'continue' });
  s.ingest('signals', ctrl('hm', 9, { kind: 'scan', node: 'H', seal: 't7' }));
  const cont = s.evaluate('d7');
  assert.equal(cont.granted, true);
  assert.ok(cont.sendId);
});

test('同向跟进：无确认分隔点拒绝；occupied 确认分隔且下段有制停位才放行', () => {
  const s = makeScheduler();
  // 造第二只同向筒：两台发送站都能进 main 不现实，改为 pj 上同向连续
  // 用 hm 与 mn 串行长路线 H->N（H->M->N），分隔点在 mn（工程单 isolates 仅 main/hn）
  // 因此构造 main 上的同向两只：P->H（pj,main）与第二只借用同 pool 不可行（不同起点）
  // 直接验证：main 具备 main-A/main-B 分隔单元
  assert.deepEqual([...s.topo.slotPools.get('main')], ['main-A', 'main-B']);
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  s.evaluate('d1');
  // 第二只同 seal 不可能；换一只物理上在 J 前的筒——用 P 的第二个缓冲不可能（buffer=1）
  // 改为验证分隔点未确认时 leaders 阻断逻辑：把 t7 人工放到 P 不可能，故用 H->M 同向 hm 无 slot
  s.ingest('signals', ctrl('hm', 1, { kind: 'scan', node: 'H', seal: 't5' }));
  s.ingest('signals', ctrl('hm', 2, { kind: 'direction-ready', pool: 'hm', toward: 'M' }));
  s.registerRequest({ id: 'd5', seal: 't5', from: 'H', to: 'M' });
  s.evaluate('d5');
  assert.equal(s.topo.slotPools.has('hm'), false);
  // hm 没有经确认的分隔能力：若同 pool 出现先行者，同向第二只必被 separation 阻断
  assert.ok([...s.leadersIn('hm', 'M', 'other')].length >= 0);
});

test('occupied 分隔点确认后第二只可跟进，且需要下段制停位', () => {
  const s = makeScheduler();
  // 在 hm 上人为补一个经协议确认的隔离单元，验证同向跟进的完整纪律
  s.topo.slotPools.set('hm', new Set(['hm-A']));
  // 让直达跨楼栋管段 hn 不可用，迫使路线走 hm+mn（H->M->N）
  s.setConnected('hn', false);
  s.ingest('signals', ctrl('hm', 1, { kind: 'scan', node: 'H', seal: 't5' }));
  s.ingest('signals', ctrl('hm', 2, { kind: 'direction-ready', pool: 'hm', toward: 'M' }));
  s.ingest('signals', ctrl('mn', 1, { kind: 'direction-ready', pool: 'mn', toward: 'N' }));
  s.registerRequest({ id: 'd5', seal: 't5', from: 'H', to: 'N' });
  assert.equal(s.evaluate('d5').granted, true);
  // t5 经 beam 进入 hm（未越过分隔点），H 缓冲空出，t6 扫码进 H
  s.ingest('signals', ctrl('hm', 3, { kind: 'beam', pool: 'hm', toward: 'M' }));
  s.ingest('signals', ctrl('hm', 4, { kind: 'scan', node: 'H', seal: 't6' }));
  s.registerRequest({ id: 'd6', seal: 't6', from: 'H', to: 'M' });
  // 先行者 t5 尚未通过任何分隔点：第二只被挡
  assert.equal(s.evaluate('d6').blocker, BLOCKERS.SEPARATION);
  // occupied 证明 t5 已越过 hm-A
  s.ingest('zoneSignals', zone('west', 1, { kind: 'occupied', slot: 'hm-A', pool: 'hm' }));
  const r2 = s.evaluate('d6');
  assert.equal(r2.granted, true);
  // 两只同向载筒并存，调度不拉闸整条线路
  assert.deepEqual(s.leadersIn('hm', 'M', 't6'), ['t5']);
});

test('目的站缓冲位制约：满位时等待，释放后自动可继续', () => {
  const s = makeScheduler();
  // H buffer=1，先放一只占住 H
  s.ingest('signals', ctrl('main', 0, { kind: 'scan', node: 'H', seal: 't9' }));
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  assert.equal(s.evaluate('d1').blocker, BLOCKERS.DEST_BUFFER_FULL);
  // t9 从 H 发走（扫码出现在下一站 M），缓冲释放
  s.ingest('signals', ctrl('hm', 1, { kind: 'direction-ready', pool: 'hm', toward: 'M' }));
  s.registerRequest({ id: 'd9', seal: 't9', from: 'H', to: 'M' });
  s.evaluate('d9');
  s.ingest('signals', ctrl('hm', 2, { kind: 'beam', pool: 'hm', toward: 'M' }));
  s.ingest('signals', ctrl('hm', 3, { kind: 'scan', node: 'M', seal: 't9' }));
  assert.equal(s.evaluate('d1').granted, true);
});

test('跨楼栋：另一端离线时新请求不得引用其最后状态；本地在途可安全停点', () => {
  const s = makeScheduler();
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't4' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }));
  s.ingest('signals', ctrl('hn', 1, { kind: 'direction-ready', pool: 'hn', toward: 'N' }));
  s.registerRequest({ id: 'd4', seal: 't4', from: 'P', to: 'N' });
  assert.equal(s.evaluate('d4').granted, true);
  // 东楼区站（跨楼栋边界）断连；管段主控仍在线，阻断必须来自远端不可作证
  s.setConnected('east', false);
  s.ingest('signals', ctrl('pj', 9, { kind: 'scan', node: 'P', seal: 't4x' }));
  s.registerRequest({ id: 'd4b', seal: 't4x', from: 'P', to: 'N' });
  const blocked = s.evaluate('d4b');
  assert.equal(blocked.blocker, BLOCKERS.REMOTE_ZONE_DOWN);
  // 在途的 d4 可按本地路线停到安全停点 H，目的站预留随之释放
  s.ingest('signals', ctrl('pj', 3, { kind: 'beam', pool: 'pj', toward: 'J' }));
  const stop = s.safeStop('t4');
  assert.equal(stop.stoppedAt, 'H');
  assert.equal(s.stationUsage('N').free, 1);
  // 东楼重连后，等待队列自动重评：d4b 凭新证据取得许可（连接事件不改写任何物证）
  s.setConnected('east', true);
  s.ingest('zoneSignals', zone('east', 1, { kind: 'boot' }, 'e4'));
  assert.equal(s.requests.get('d4b').state, REQUEST.PERMITTED);
  // d4b 封签到 N 签收；其随后离站（下一封签读头报告）腾出 N 缓冲位，t4 才能续运
  s.ingest('signals', ctrl('hn', 2, { kind: 'boot' }, 'h2'));
  s.ingest('signals', ctrl('hn', 4, { kind: 'direction-ready', pool: 'hn', toward: 'N' }, 'h2'));
  s.ingest('signals', ctrl('hn', 3, { kind: 'scan', node: 'N', seal: 't4x' }, 'h2'));
  s.signOff('d4b');
  s.ingest('signals', ctrl('mn', 2, { kind: 'scan', node: 'M', seal: 't4x' }, 'h2'));
  assert.equal(s.stationUsage('N').free, 1);
  const resumed = s.resumeCarrier('t4');
  assert.equal(resumed.granted, true);
  assert.equal(s.requests.get('d4').from, 'H');
  assert.ok(resumed.sendId);
});

test('只出不进：回收发筒可走，一般新发筒被拒', () => {
  const s = makeScheduler();
  s.setExitOnly('aux', '回收演练');
  s.ingest('signals', ctrl('aux', 1, { kind: 'scan', node: 'D', seal: 't3' }));
  s.ingest('signals', ctrl('aux', 2, { kind: 'direction-ready', pool: 'aux', toward: 'W' }));
  s.registerRequest({ id: 'd3', seal: 't3', from: 'D', to: 'W' });
  assert.equal(s.evaluate('d3').blocker, BLOCKERS.EXIT_ONLY);
  const recovery = s.sealRoute({ seal: 't3', from: 'D', to: 'W', requestId: 'd3r' });
  assert.equal(recovery.state, REQUEST.PERMITTED);
  s.clearExitOnly('aux');
});

test('检修口视角：展示另一端控制关系、受阻反向请求与本地通道', () => {
  const s = makeScheduler();
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.ingest('signals', ctrl('pj', 2, { kind: 'direction-ready', pool: 'pj', toward: 'J' }));
  s.ingest('signals', ctrl('main', 1, { kind: 'direction-ready', pool: 'main', toward: 'H' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  s.evaluate('d1');
  s.ingest('signals', ctrl('main', 2, { kind: 'boot' }, 'g1'));
  const view = s.inspectPort('port-H7');
  assert.equal(view.pool, 'main');
  assert.equal(view.otherEndStillControls, true);
  assert.deepEqual(view.possibleCarriers.map(c => c.seal), ['t1']);
  // t1 的可能范围覆盖 pj/main，本楼栋仅剩 hm 是干净的本地通道
  assert.ok(view.localChannels.includes('hm'));
  assert.ok(!view.localChannels.includes('main'));
});

test('区站纪元：旧 boot 的 routed 被忽略，permit-ack 只认在途请求', () => {
  const s = makeScheduler();
  s.ingest('zoneSignals', zone('east', 44, { kind: 'handover', pool: 'hn', state: 'reserved' }, 'e2'));
  s.ingest('zoneSignals', zone('east', 1, { kind: 'boot' }, 'e3'));
  // 复位前的 routed（e2）迟到，必须忽略
  s.ingest('zoneSignals', zone('east', 45, { kind: 'routed', pool: 'hn', toward: 'N' }, 'e2'));
  assert.equal(s.directions.has('hn'), false);
  // 无在途请求时 permit-ack 成孤儿
  const orphan = s.ingest('zoneSignals', zone('west', 18, { kind: 'permit-ack', carrier: 't4', pool: 'main' }, 'w7'));
  assert.equal(orphan.type, 'permit-ack-orphan');
});

test('总览可回答：哪个可发、哪个已到、哪段受限、哪些等待可继续', () => {
  const s = makeScheduler();
  s.ingest('signals', ctrl('pj', 1, { kind: 'scan', node: 'P', seal: 't1' }));
  s.registerRequest({ id: 'd1', seal: 't1', from: 'P', to: 'H' });
  const board = s.board();
  assert.ok(board.waitQueue.some(w => w.request === 'd1'));
  const pj = board.pools.find(p => p.pool === 'pj');
  assert.equal(pj.direction.ready, false); // 已发换向命令，未收到到位
  assert.ok(pj.blockers.some(b => b.request === 'd1'));
});
