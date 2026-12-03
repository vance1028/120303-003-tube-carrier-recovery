// 现场调度内核（纯逻辑，不接触网络；传输层在 central.mjs / peer-client.mjs）。
//
// 占用与证据原则（对应现场资料）：
//  1. 只有带封签的事实（scan / seal-scan / confirmedStops / recoveries）能确认载筒位置或到站；
//     beam、occupied 无身份，只能缩小可能范围，不能单独签收。
//  2. 载筒一旦获准进入，在下次封签确认前可能跨越若干管段：其 possiblePools 全程风险锁定，
//     逆向请求不得借用，同向请求仅在分隔点经协议确认、下段有制停位时可跟进。
//  3. 控制器复位（boot）只作废控制类事实（换向到位等），物证（扫码、人工找回）保留；
//     传输层的断连/重连不改写任何物证。
//  4. 只暂停受阻部分：互不相交的管段上的请求照常评估发放。

import { EventEmitter } from 'node:events';
import { EpochLedger } from './epochs.mjs';
import { BLOCKERS, CTRL_KINDS, ZONE_KINDS } from './protocol.mjs';

export const CARRIER = {
  AT_STATION: 'at-station',       // 封签确认停在某站点
  EN_ROUTE: 'en-route',           // 已获准发筒，位置由证据逐步收窄
  UNCERTAIN: 'uncertain',         // 控制反馈丢失，位置只能给可能管段集合
  SAFE_STOP: 'safe-stop',         // 按本地已知路线停到安全停点
  RECOVERED: 'recovered',         // 人员从检修口取出
  ARRIVED: 'arrived',             // 封签确认到达目的站（待签收）
};

export const REQUEST = {
  WAITING: 'waiting',
  PERMITTED: 'permitted',
  ACTIVE: 'active',               // 已有行进证据（beam/scan）
  ARRIVED: 'arrived',
  SIGNED: 'signed',
  BLOCKED: 'blocked',
  FINISHED: 'finished',           // 人工结束/回收结束
  FAILED: 'failed',
};

export class Scheduler extends EventEmitter {
  constructor(topology, options = {}) {
    super();
    this.topo = topology;
    this.ledger = new EpochLedger();
    this.carriers = new Map();    // seal -> carrier
    this.requests = new Map();    // id -> request
    this.order = [];              // 请求登记顺序（FIFO 评估）
    this.directions = new Map();  // pool -> {ready, toward, source, boot, at}
    this.connections = new Map(); // scope -> {connected, since, lastAt}
    this.handover = new Map();    // pool -> {state, zone, at}
    this.slots = new Map();       // slot -> {pool, occupied, at}
    this.acknowledged = new Set();// sendId（permit-ack 事实）
    this.pendingBeams = [];      // 先于许可到达的无身份脉冲，待对账
    this.exitOnly = new Map();    // pool -> {since, reason}
    this.eventLog = [];
    this.seqCounter = 0;
    this.sendCounter = 0;
    this.now = options.now ?? (() => Date.now());
    this.commandSink = options.commandSink ?? (() => {});
  }

  // ---- 内部事件账 -------------------------------------------------------
  record(type, detail) {
    const entry = { seq: ++this.seqCounter, at: this.now(), type, detail };
    this.eventLog.push(entry);
    this.emit('event', entry);
    return entry;
  }

  // ---- 传输连接状态（与设备 boot 互相独立）-------------------------------
  setConnected(scope, connected) {
    const prev = this.connections.get(scope) ?? { connected: false };
    this.connections.set(scope, { connected, since: this.now(), lastAt: this.now() });
    if (prev.connected !== connected) {
      this.record(connected ? 'peer-reconnected' : 'peer-disconnected', { scope });
      if (connected) this.reap();
    }
  }

  isScopeConnected(scope) {
    return !!this.connections.get(scope)?.connected;
  }

  // ---- 请求登记 ---------------------------------------------------------
  registerRequest(record) {
    if (this.requests.has(record.id)) throw new Error(`请求 ${record.id} 重复登记`);
    const { from, to } = record;
    if (!this.topo.stations.has(from)) throw new Error(`未知发送站 ${from}`);
    if (!this.topo.stations.has(to)) throw new Error(`未知目的站 ${to}`);
    if (!this.topo.canStop(to)) throw new Error(`目的站 ${to} 无停车证明，不可送达`);
    const req = {
      id: record.id, seal: record.seal, from, to,
      follows: record.follows ?? null,
      kind: record.kind ?? 'normal',       // normal | recovery
      state: REQUEST.WAITING, blocker: null, blockerDetail: null,
      route: null, sendId: null, homeZone: null,
      createdAt: this.now(),
    };
    this.requests.set(req.id, req);
    this.order.push(req.id);
    this.record('request-registered', { request: req.id, seal: req.seal, from, to, follows: req.follows });
    this.reap();
    return this.publicRequest(req);
  }

  // ---- 载筒台账 ---------------------------------------------------------
  ensureCarrier(seal, node) {
    let carrier = this.carriers.get(seal);
    if (!carrier) {
      carrier = {
        seal, state: CARRIER.AT_STATION, node, port: null,
        requestId: null, route: null, frontier: -1,
        possiblePools: new Set(), slotsPassed: new Set(),
        evidence: [], anomalies: [],
      };
      this.carriers.set(seal, carrier);
      this.record('carrier-known', { seal, node });
    }
    return carrier;
  }

  possiblePools(carrier) {
    if (!carrier.route) return new Set();
    return new Set(this.topo.poolsOf(carrier.route.slice(carrier.frontier + 1)));
  }

  // 风险锁定：所有“位置可能在此”的载筒 -> pool
  riskCarriers(pool) {
    const out = [];
    for (const carrier of this.carriers.values()) {
      if ([CARRIER.AT_STATION, CARRIER.RECOVERED, CARRIER.ARRIVED].includes(carrier.state)) continue;
      if (this.possiblePools(carrier).has(pool)) out.push(carrier.seal);
    }
    return out;
  }

  // 站点缓冲位占用：物理仍在该站的载筒 + 已许可但未到站的预留
  stationUsage(node) {
    const cap = this.topo.stations.get(node)?.buffer ?? 0;
    let used = 0;
    for (const carrier of this.carriers.values()) {
      if (carrier.node !== node || carrier.state === CARRIER.RECOVERED) continue;
      // 安全停点/到站/在站停放的载筒才实际占着该站缓冲
      if ([CARRIER.AT_STATION, CARRIER.ARRIVED, CARRIER.SAFE_STOP].includes(carrier.state)) used += 1;
    }
    const reserved = [...this.requests.values()].filter(r =>
      r.to === node && [REQUEST.PERMITTED, REQUEST.ACTIVE].includes(r.state)).length;
    return { capacity: cap, used: used + reserved, free: cap - used - reserved };
  }

  // ---- 许可评估 ---------------------------------------------------------
  evaluate(requestId, options = {}) {
    const req = this.requests.get(requestId);
    if (!req) throw new Error(`未知请求 ${requestId}`);
    // 已发放/在途/终态的请求不是再次评估对象：force 仅用于手动查询，如实回传当前状态
    if (![REQUEST.WAITING, REQUEST.BLOCKED].includes(req.state)) {
      return { granted: [REQUEST.PERMITTED, REQUEST.ACTIVE].includes(req.state), state: req.state, blocker: req.blocker, sendId: req.sendId };
    }
    const deny = (blocker, detail = {}) => {
      if (!options.dry) {
        req.state = REQUEST.BLOCKED;
        req.blocker = blocker;
        req.blockerDetail = detail;
      }
      return { granted: false, blocker, detail };
    };

    // 接续请求：前序必须签收或结束，且载筒已在接续起点被封签确认
    if (req.follows) {
      const predecessor = this.requests.get(req.follows);
      if (!predecessor || ![REQUEST.SIGNED, REQUEST.FINISHED].includes(predecessor.state)) {
        return deny(BLOCKERS.REQUEST_FINISHED, { waitsFor: req.follows });
      }
    }
    const carrier = this.carriers.get(req.seal);
    if (!carrier || ![CARRIER.AT_STATION, CARRIER.SAFE_STOP, CARRIER.ARRIVED].includes(carrier.state) ||
        carrier.node !== req.from) {
      return deny(BLOCKERS.CARRIER_NOT_AT_ORIGIN, { seal: req.seal, observed: carrier?.node ?? null });
    }

    // 离线管段先从图上排除，使路径搜索绕行；无可达路径即路线不可行
    const unavailable = new Set([...this.topo.pools].filter(pool => !this.isScopeConnected(pool)));
    const route = this.topo.findRoute(req.from, req.to, unavailable);
    if (!route) return deny(BLOCKERS.ROUTE_IMPOSSIBLE, { from: req.from, to: req.to });
    // 找回续运时载筒已在目的站：直接视为到站，等待封签签收
    if (route.length === 0) {
      if (options.dry) return { granted: true, route: [], pools: [] };
      carrier.state = CARRIER.ARRIVED;
      req.state = REQUEST.ARRIVED;
      req.arrivedAt = this.now();
      this.record('carrier-arrived', { seal: req.seal, node: req.to, request: req.id, rebound: true });
      this.reap();
      return { granted: true, arrived: true, sendId: req.sendId };
    }
    // 找回重绑定等场景下起点已变，旧路线/旧许可作废
    if (req.route && req.route[0]?.from !== req.from) {
      req.route = null;
      req.sendId = null;
    }
    const pools = this.topo.poolsOf(route);
    const homeZone = this.topo.zoneOf(route[0].pool);
    req.homeZone = homeZone;

    // 连接性与远端可用性优先于本地资源判断：另一端离线时不得引用其最后状态
    for (let i = 0; i < pools.length; i++) {
      const pool = pools[i];
      const zone = this.topo.zoneOf(pool);
      if (!this.isScopeConnected(pool)) return deny(BLOCKERS.CONTROLLER_DOWN, { pool });
      if (zone !== homeZone && !this.isScopeConnected(zone)) {
        return deny(BLOCKERS.REMOTE_ZONE_DOWN, { pool, zone });
      }
    }
    // 目的站缓冲位
    if (this.stationUsage(req.to).free <= 0) {
      return deny(BLOCKERS.DEST_BUFFER_FULL, { station: req.to });
    }
    // 本地续运约束：回程失去时只允许走本楼栋
    if (options.localOnly) {
      const foreign = pools.find(p => this.topo.zoneOf(p) !== homeZone);
      if (foreign) return deny(BLOCKERS.REMOTE_ZONE_DOWN, { pool: foreign });
    }

    for (let i = 0; i < pools.length; i++) {
      const pool = pools[i];
      const edge = route.find(e => e.pool === pool);
      if (this.exitOnly.has(pool) && req.kind !== 'recovery') {
        return deny(BLOCKERS.EXIT_ONLY, { pool });
      }
      // 位置不明的风险锁定（任意方向都不得占用）
      const risks = this.riskCarriers(pool).filter(seal => seal !== req.seal);
      if (risks.length) return deny(BLOCKERS.POOL_RISK, { pool, carriers: risks });

      const fact = this.directions.get(pool);
      if (!fact) {
        this.requestDirection(req, pool, edge.to);
        return deny(BLOCKERS.DIRECTION_NOT_READY, { pool, toward: edge.to });
      }
      if (!fact.ready) return deny(BLOCKERS.DIRECTION_NOT_READY, { pool, toward: edge.to });
      if (fact.toward !== edge.to) return deny(BLOCKERS.OPPOSITE_DIRECTION, { pool, set: fact.toward, need: edge.to });

      // 同向多筒：pool 内有尚未确认清空的先行者时，需要协议确认的分隔点与下段制停位
      const leaders = this.leadersIn(pool, edge.to, req.seal);
      if (leaders.length) {
        const slots = this.topo.slotPools.get(pool);
        if (!slots || slots.size === 0) return deny(BLOCKERS.SEPARATION, { pool, reason: 'no-confirmed-slot' });
        const unseparated = leaders.find(seal => {
          const leader = this.carriers.get(seal);
          return ![...leader.slotsPassed].some(slot => slots.has(slot));
        });
        if (unseparated) return deny(BLOCKERS.SEPARATION, { pool, leader: unseparated });
        const poolIndex = route.lastIndexOf(edge);
        const stop = this.topo.nextBufferedAfter(route, poolIndex);
        if (!stop || this.stationUsage(stop).free <= 0) {
          return deny(BLOCKERS.NO_DOWNSTREAM_STOP, { pool, stop });
        }
      }
    }

    if (options.dry) return { granted: true, route, pools };
    return this.grant(req, carrier, route, pools, homeZone);
  }

  leadersIn(pool, toward, selfSeal) {
    const out = [];
    for (const carrier of this.carriers.values()) {
      if (carrier.seal === selfSeal) continue;
      if (![CARRIER.EN_ROUTE, CARRIER.UNCERTAIN].includes(carrier.state) || !carrier.route) continue;
      const index = carrier.route.findIndex(e => e.pool === pool);
      if (index === -1 || carrier.route[index].to !== toward) continue;
      // 已进入该 pool 且尚未封签确认离开其末端
      if (carrier.frontier + 1 >= index && carrier.frontier < carrier.route.length - 1) {
        out.push(carrier.seal);
      }
    }
    return out;
  }

  requestDirection(req, pool, toward) {
    const previous = this.directions.get(pool);
    if (previous && previous.requestToward === toward && !previous.ready) return; // 命令已发待到位
    this.directions.set(pool, { ready: false, toward: null, requestToward: toward, source: pool, at: this.now() });
    this.send(pool, { kind: 'direction-request', pool, toward, request: req.id });
    this.record('direction-command', { pool, toward, request: req.id });
  }

  grant(req, carrier, route, pools, homeZone) {
    const sendId = `send-${++this.sendCounter}`;
    req.state = REQUEST.PERMITTED;
    req.blocker = null;
    req.blockerDetail = null;
    req.route = route;
    req.sendId = sendId;
    req.permittedAt = this.now();

    carrier.state = CARRIER.EN_ROUTE;
    carrier.requestId = req.id;
    carrier.route = route;
    carrier.frontier = -1;
    carrier.possiblePools = new Set(pools);
    carrier.slotsPassed = new Set();

    // 跨楼栋预留边界
    const remoteZones = [...new Set(pools.map(p => this.topo.zoneOf(p)).filter(z => z && z !== homeZone))];
    for (const zone of remoteZones) {
      this.send(zone, { kind: 'handover-reserve', pool: pools.find(p => this.topo.zoneOf(p) === zone), sendId, request: req.id });
    }
    this.send(homeZone, { kind: 'send-permit', sendId, request: req.id, seal: req.seal, pools, route: route.map(e => `${e.from}>${e.to}`) });
    this.record('permit-granted', { request: req.id, sendId, seal: req.seal, pools, basis: this.evidenceBasis(pools) });
    // 整页轮询可能让脉冲先于许可到达：发放后立即对账
    this.reconcilePendingBeams();
    return { granted: true, sendId, route: route.map(e => `${e.from}>${e.to}`), pools };
  }

  evidenceBasis(pools) {
    return pools.map(pool => ({
      pool,
      direction: this.directions.get(pool) ?? null,
      riskCarriers: this.riskCarriers(pool),
      controllerConnected: this.isScopeConnected(pool),
    }));
  }

  // FIFO 重评全部等待/受阻请求；互不相交的线路可连续发放
  reap() {
    const results = [];
    for (const id of this.order) {
      const req = this.requests.get(id);
      if (![REQUEST.WAITING, REQUEST.BLOCKED].includes(req.state)) continue;
      const result = this.evaluate(id);
      results.push({ request: id, ...result });
    }
    return results;
  }

  send(scope, data) {
    try {
      this.commandSink(scope, data);
    } catch (error) {
      this.record('command-failed', { scope, error: error.message, data });
    }
  }

  // ---- 控制器来件（signals 流）------------------------------------------
  ingestController(record) {
    const scope = record.controller;
    const meta = this.ledger.observe(scope, record.boot, record.seq);
    this.touch(scope);
    if (meta.duplicate) return this.record('duplicate-ignored', { stream: 'signals', ...meta });
    if (record.kind !== 'boot' && meta.previousBoot !== undefined && record.boot !== meta.previousBoot) {
      // 旧 boot 纪元的迟到消息：留痕但不得接入当前任何发筒
      return this.record('stale-epoch-ignored', { scope, boot: record.boot, current: meta.boot, kind: record.kind, seq: record.seq });
    }
    if (!CTRL_KINDS.has(record.kind)) return this.record('unknown-record', { stream: 'signals', record });
    switch (record.kind) {
      case 'boot': return this.onScopeBoot(scope, record.boot, 'controller');
      case 'scan': return this.onSealScan(record.seal, record.node, { source: 'controller', scope, boot: record.boot, seq: record.seq });
      case 'beam': return this.onBeam(record);
      case 'direction-ready': return this.onDirectionFact(record.pool, record.toward, true, scope);
      case 'direction-requested': return this.onDirectionFact(record.pool, record.toward, false, scope);
    }
  }

  touch(scope) {
    const conn = this.connections.get(scope);
    if (conn) conn.lastAt = this.now();
  }

  onScopeBoot(scope, boot, kind) {
    // 复位只作废该 scope 出具的控制事实；物证不动
    for (const [pool, fact] of this.directions) {
      if (fact.source === scope) this.directions.delete(pool);
    }
    if (kind === 'zone') {
      for (const [pool, res] of this.handover) if (res.zone === scope) this.handover.delete(pool);
    }
    // 反馈丢失期间在途载筒升级为定位不明（可能跨越多个管段）
    const lost = [];
    for (const carrier of this.carriers.values()) {
      if (!carrier.route) continue;
      const affected = carrier.route.some(e => (kind === 'zone' ? this.topo.zoneOf(e.pool) === scope : e.pool === scope));
      if (affected && [CARRIER.EN_ROUTE, CARRIER.SAFE_STOP].includes(carrier.state)) {
        carrier.state = CARRIER.UNCERTAIN;
        lost.push(carrier.seal);
      }
    }
    this.record('scope-boot', { scope, boot, kind, uncertainCarriers: lost });
    this.reap();
  }

  onDirectionFact(pool, toward, ready, source) {
    const prev = this.directions.get(pool) ?? {};
    this.directions.set(pool, {
      ready, toward: ready ? toward : (prev.toward ?? null),
      requestToward: ready ? null : (prev.requestToward ?? toward),
      source, at: this.now(),
    });
    this.record(ready ? 'direction-ready' : 'direction-requested', { pool, toward, source });
    this.reap();
  }

  onBeam(record) {
    const { pool, toward } = record;
    const candidates = [...this.carriers.values()].filter(carrier =>
      [CARRIER.EN_ROUTE, CARRIER.UNCERTAIN].includes(carrier.state) &&
      carrier.route.some(e => e.pool === pool && e.to === toward) &&
      this.possiblePools(carrier).has(pool));
    const pulse = { stream: 'beam', pool, toward, at: this.now(), ambiguous: candidates.length !== 1 };
    if (candidates.length === 1) {
      const carrier = candidates[0];
      const index = carrier.route.findIndex(e => e.pool === pool && e.to === toward);
      if (index > carrier.frontier) carrier.frontier = index;
      carrier.evidence.push(pulse);
      const req = this.requests.get(carrier.requestId);
      if (req && req.state === REQUEST.PERMITTED) req.state = REQUEST.ACTIVE;
      this.record('beam-attributed', { seal: carrier.seal, pool, toward, frontier: carrier.frontier });
    } else {
      // 脉冲先于发筒许可到达（整页轮询常见）：挂起，许可发放后按 pool/toward 对账
      this.pendingBeams.push({ pool, toward, at: this.now() });
      this.record('beam-unattributed', { pool, toward, candidates: candidates.map(c => c.seal) });
    }
    this.reap();
    return pulse;
  }

  // 许可发放后，把先到的无身份脉冲重新归因到唯一匹配的在途载筒
  reconcilePendingBeams() {
    const remaining = [];
    for (const pulse of this.pendingBeams) {
      const candidates = [...this.carriers.values()].filter(carrier =>
        [CARRIER.EN_ROUTE, CARRIER.UNCERTAIN].includes(carrier.state) &&
        carrier.route?.some(e => e.pool === pulse.pool && e.to === pulse.toward) &&
        this.possiblePools(carrier).has(pulse.pool));
      if (candidates.length === 1) {
        const carrier = candidates[0];
        const index = carrier.route.findIndex(e => e.pool === pulse.pool && e.to === pulse.toward);
        if (index > carrier.frontier) carrier.frontier = index;
        carrier.evidence.push({ ...pulse, reconciled: true });
        const req = this.requests.get(carrier.requestId);
        if (req && req.state === REQUEST.PERMITTED) req.state = REQUEST.ACTIVE;
        this.record('beam-reconciled', { seal: carrier.seal, ...pulse });
      } else {
        remaining.push(pulse); // 仍歧义或无候选，继续挂起
      }
    }
    this.pendingBeams = remaining;
  }

  // ---- 封签定位（controller scan / zone seal-scan / confirmedStops）------
  onSealScan(seal, node, source) {
    if (!this.topo.stations.has(node)) return this.record('scan-unknown-node', { seal, node });
    const carrier = this.ensureCarrier(seal, node);
    const evidence = { stream: source.source ?? 'seal', node, at: this.now(), ...source };
    carrier.evidence.push(evidence);
    carrier.node = node;
    carrier.port = null;

    // 找回的载筒经扫码重新进入系统：把仍待接续的原请求重绑到实际站点
    if (carrier.state === CARRIER.RECOVERED) {
      const pending = carrier.requestId ? this.requests.get(carrier.requestId) : null;
      if (pending && [REQUEST.WAITING, REQUEST.BLOCKED].includes(pending.state)) {
        pending.from = node;
        pending.state = REQUEST.WAITING;
        pending.blocker = null;
        pending.blockerDetail = null;
        pending.route = null;
        pending.sendId = null;
        this.record('request-rebound', { request: pending.id, from: node, seal });
      }
      carrier.state = CARRIER.AT_STATION;
    }

    if (carrier.route) {
      const index = carrier.route.findIndex(e => e.to === node);
      if (index === -1 || index < carrier.frontier) {
        // 实物出现在承诺路线之外，或退回已越过的点：登记异常，不臆测路线
        carrier.anomalies.push({ kind: 'off-route-scan', node, at: this.now() });
        carrier.state = CARRIER.UNCERTAIN;
        this.record('carrier-off-route', { seal, node, request: carrier.requestId });
        this.reap();
        return evidence;
      }
      // 跨楼栋连续管段无中转点：封签可直接在未来节点出现，前沿按索引推进
      carrier.frontier = index;
      this.releaseClearedSlots(carrier);
      const req = carrier.requestId ? this.requests.get(carrier.requestId) : null;
      if (req && node === req.to) {
        carrier.state = CARRIER.ARRIVED;
        req.state = REQUEST.ARRIVED;
        req.arrivedAt = this.now();
        this.record('carrier-arrived', { seal, node, request: req.id });
      } else if (this.topo.canStop(node) && index < carrier.route.length - 1) {
        // 有物理缓冲位的站点：允许在此等下一次许可，其停放位受占用保护
        carrier.state = CARRIER.AT_STATION;
        this.record('carrier-parked', { seal, node, request: req?.id ?? null });
      } else {
        carrier.state = CARRIER.EN_ROUTE;
      }
    } else {
      carrier.state = CARRIER.AT_STATION;
    }
    this.record('seal-confirmed', { seal, node, source: source.source });
    this.reap();
    return evidence;
  }

  releaseClearedSlots(carrier) {
    const clearedPools = new Set();
    for (const edge of carrier.route.slice(0, carrier.frontier + 1)) clearedPools.add(edge.pool);
    for (const [slot, info] of this.slots) {
      if (clearedPools.has(info.pool)) info.occupied = false;
    }
  }

  // ---- 区站来件（zoneSignals 流）----------------------------------------
  ingestZone(record) {
    const scope = record.zone;
    const meta = this.ledger.observe(scope, record.boot, record.seq);
    this.touch(scope);
    if (meta.duplicate) return this.record('duplicate-ignored', { stream: 'zoneSignals', ...meta });
    if (record.kind !== 'boot' && meta.previousBoot !== undefined && record.boot !== meta.previousBoot) {
      return this.record('stale-epoch-ignored', { scope, boot: record.boot, current: meta.boot, kind: record.kind, seq: record.seq });
    }
    if (!ZONE_KINDS.has(record.kind)) return this.record('unknown-record', { stream: 'zoneSignals', record });
    switch (record.kind) {
      case 'boot': return this.onScopeBoot(scope, record.boot, 'zone');
      case 'handover':
        this.handover.set(record.pool, { state: record.state, zone: scope, at: this.now() });
        return this.record('handover', { pool: record.pool, state: record.state, zone: scope });
      case 'occupied':
        return this.onOccupied(record.slot, record.pool);
      case 'seal-scan':
        return this.onSealScan(record.carrier, record.node, { source: 'zone-signal', scope, boot: record.boot, seq: record.seq });
      case 'routed':
        return this.onDirectionFact(record.pool, record.toward, true, scope);
      case 'permit-ack':
        return this.onPermitAck(record);
    }
  }

  onOccupied(slot, pool) {
    const slots = this.topo.slotPools.get(pool);
    if (!slots || !slots.has(slot)) return this.record('slot-unknown', { slot, pool });
    // 分隔点物理上位于管段内部：载筒已进入该 pool（前沿到达其入口边）即可能是占用者，
    // 即使后续脉冲已把它的可能范围推进到下一段。
    const candidates = [...this.carriers.values()].filter(carrier => {
      if (![CARRIER.EN_ROUTE, CARRIER.UNCERTAIN].includes(carrier.state) || !carrier.route) return false;
      const index = carrier.route.findIndex(e => e.pool === pool);
      return index !== -1 && carrier.frontier + 1 >= index;
    });
    this.slots.set(slot, { pool, occupied: true, at: this.now() });
    if (candidates.length === 1) {
      candidates[0].slotsPassed.add(slot);
      this.record('slot-attributed', { slot, pool, seal: candidates[0].seal });
    } else {
      this.record('slot-anonymous', { slot, pool, candidates: candidates.map(c => c.seal) });
    }
    this.reap();
  }

  onPermitAck(record) {
    const req = [...this.requests.values()].find(r =>
      r.seal === record.carrier && r.sendId &&
      (r.route ?? []).some(e => e.pool === record.pool) &&
      [REQUEST.PERMITTED, REQUEST.ACTIVE].includes(r.state));
    if (!req) return this.record('permit-ack-orphan', { record });
    this.acknowledged.add(req.sendId);
    this.record('permit-ack', { request: req.id, sendId: req.sendId, pool: record.pool, zone: record.zone });
  }

  // ---- 独立封签读头与人工找回 -------------------------------------------
  ingestConfirmedStop(record) {
    return this.onSealScan(record.seal, record.node, { source: 'confirmed-stop', drillAt: record.at });
  }

  registerRecovery(record) {
    const port = this.topo.ports.get(record.port);
    if (!port) throw new Error(`未知检修口 ${record.port}`);
    if (port.pool !== record.pool) throw new Error(`检修口 ${record.port} 不属于管段 ${record.pool}`);
    const carrier = this.carriers.get(record.seal);
    if (!carrier) throw new Error(`未知载筒 ${record.seal}`);
    const expected = this.possiblePools(carrier).has(record.pool);
    carrier.evidence.push({ stream: 'recovery', port: record.port, pool: record.pool, at: this.now() });
    carrier.state = CARRIER.RECOVERED;
    carrier.port = record.port;
    carrier.node = null;
    carrier.route = null;
    carrier.frontier = -1;
    carrier.possiblePools = new Set();
    for (const [slot, info] of this.slots) if (info.pool === record.pool) info.occupied = false;

    const req = carrier.requestId ? this.requests.get(carrier.requestId) : null;
    const disposition = record.disposition ?? 'continue';
    if (req) {
      if (disposition === 'end') {
        req.state = REQUEST.FINISHED;
        req.finishedAt = this.now();
        req.disposition = 'recovered-ended';
      } else {
        req.state = REQUEST.WAITING;
        req.blocker = null;
        req.disposition = 'recovered-continue';
      }
    }
    const cleared = this.topo.poolsOf(
      [...this.topo.edges].filter(e => e.pool === record.pool)).filter(p => this.riskCarriers(p).length === 0);
    this.record('recovery-registered', {
      id: record.id, seal: record.seal, port: record.port, pool: record.pool,
      expected, request: req?.id ?? null, disposition, emptiedPools: cleared,
    });
    this.reap();
    return req ? this.publicRequest(req) : { seal: record.seal, request: null, disposition };
  }

  // 扫码确认后沿安全方向送回收站/目的站（回收发筒，可走只出不进段）
  sealRoute(command) {
    const carrier = this.carriers.get(command.seal);
    if (!carrier || carrier.node !== command.from) {
      throw new Error('续运需要载筒在扫码确认的站点');
    }
    const id = command.requestId ?? `recovery-${carrier.seal}-${this.sendCounter + 1}`;
    return this.registerRequest({
      id, seal: command.seal, from: command.from, to: command.to, kind: 'recovery',
      follows: command.follows ?? null,
    });
  }

  // 本楼栋在途载筒按本地已知路线到安全停点
  safeStop(seal) {
    const carrier = this.carriers.get(seal);
    if (!carrier || !carrier.route) throw new Error('载筒不在途，无法安全停点');
    const homeZone = this.topo.zoneOf(carrier.route[0].pool);
    const remaining = carrier.route.slice(carrier.frontier + 1);
    const local = remaining.filter(e => this.topo.zoneOf(e.pool) === homeZone && this.isScopeConnected(e.pool));
    const stop = [...local].reverse().find(e => this.topo.canStop(e.to));
    if (!stop) throw new Error('本楼栋已无可达安全停点');
    carrier.state = CARRIER.SAFE_STOP;
    carrier.node = stop.to;
    carrier.route = null;
    carrier.possiblePools = new Set();
    // 本次跨段输送中止：释放目的站预留，原请求回到等待，由 resume 在本地重新取证
    const req = carrier.requestId ? this.requests.get(carrier.requestId) : null;
    if (req && [REQUEST.PERMITTED, REQUEST.ACTIVE].includes(req.state)) {
      req.state = REQUEST.WAITING;
      req.blocker = BLOCKERS.REMOTE_ZONE_DOWN;
      req.route = null;
      req.sendId = null;
    }
    this.record('safe-stop', { seal, node: stop.to, homeZone, request: req?.id ?? null });
    return { seal, stoppedAt: stop.to };
  }

  resumeCarrier(seal) {
    const carrier = this.carriers.get(seal);
    if (!carrier || carrier.state !== CARRIER.SAFE_STOP) throw new Error('载筒不在安全停点');
    const req = this.requests.get(carrier.requestId);
    if (!req) throw new Error('找不到原请求');
    req.from = carrier.node;
    req.state = REQUEST.WAITING;
    req.blocker = null;
    carrier.state = CARRIER.AT_STATION;
    this.record('resume-requested', { seal, request: req.id, from: carrier.node });
    // 远端仍离线时评估自身会给出 remote-zone-down；恢复后即可正常跨区续运
    return this.evaluate(req.id);
  }

  // ---- 签收与查找 -------------------------------------------------------
  signOff(requestId) {
    const req = this.requests.get(requestId);
    if (!req) throw new Error(`未知请求 ${requestId}`);
    if (req.state !== REQUEST.ARRIVED) {
      throw new Error(`请求 ${requestId} 尚未到站（当前 ${req.state}），计数脉冲不能替代封签签收`);
    }
    const carrier = this.carriers.get(req.seal);
    if (!carrier || carrier.node !== req.to) throw new Error('物证与目的站不符，拒绝签收');
    req.state = REQUEST.SIGNED;
    req.signedAt = this.now();
    this.record('signed-off', { request: req.id, seal: req.seal, node: req.to });
    this.reap(); // 可能放行接续请求
    return this.publicRequest(req);
  }

  locateCarrier(seal) {
    const carrier = this.carriers.get(seal);
    if (!carrier) return { seal, known: false };
    const req = carrier.requestId ? this.requests.get(carrier.requestId) : null;
    return {
      seal, known: true, state: carrier.state,
      confirmedNode: carrier.node, port: carrier.port,
      possiblePools: [...this.possiblePools(carrier)],
      request: req ? { id: req.id, from: req.from, to: req.to, state: req.state } : null,
      anomalies: carrier.anomalies,
      evidence: carrier.evidence.slice(-8),
      signable: req?.state === REQUEST.ARRIVED,
    };
  }

  inspectPort(portId) {
    const port = this.topo.ports.get(portId);
    if (!port) throw new Error(`未知检修口 ${portId}`);
    const ownerZone = this.topo.zoneOf(port.pool);
    const related = [];
    for (const carrier of this.carriers.values()) {
      if (this.possiblePools(carrier).has(port.pool) || carrier.port === portId) {
        related.push({ seal: carrier.seal, state: carrier.state, request: carrier.requestId });
      }
    }
    const reverseBlocked = [...this.requests.values()].filter(r =>
      r.state === REQUEST.BLOCKED && r.blockerDetail?.pool === port.pool).map(r => ({ id: r.id, blocker: r.blocker }));
    const localChannels = [...this.topo.pools].filter(p =>
      this.topo.zoneOf(p) === ownerZone && this.isScopeConnected(p) && this.riskCarriers(p).length === 0);
    return {
      port: portId, pool: port.pool, toward: port.toward, ownerZone,
      otherEndStillControls: ownerZone ? this.isScopeConnected(ownerZone) : false,
      ownerBoot: ownerZone ? this.ledger.currentBoot(ownerZone) : null,
      possibleCarriers: related, reverseBlocked, localChannels,
    };
  }

  setExitOnly(pool, reason = 'field-directive') {
    if (!this.topo.pools.has(pool)) throw new Error(`未知管段 ${pool}`);
    this.exitOnly.set(pool, { since: this.now(), reason });
    this.record('exit-only-set', { pool, reason });
    this.reap();
  }

  clearExitOnly(pool) {
    this.exitOnly.delete(pool);
    this.record('exit-only-cleared', { pool });
    this.reap();
  }

  // ---- 值班员总览 -------------------------------------------------------
  board() {
    const carriers = [...this.carriers.values()].map(carrier => ({
      seal: carrier.seal, state: carrier.state, node: carrier.node, port: carrier.port,
      possiblePools: [...this.possiblePools(carrier)],
      slotsPassed: [...carrier.slotsPassed],
      request: carrier.requestId, anomalies: carrier.anomalies.map(a => a.kind),
    }));
    const requests = [...this.order.map(id => this.requests.get(id))].map(req => this.publicRequest(req));
    const pools = [...this.topo.pools].map(pool => {
      const blockers = [];
      for (const req of this.requests.values()) {
        if (req.state === REQUEST.BLOCKED && req.blockerDetail?.pool === pool) {
          blockers.push({ request: req.id, blocker: req.blocker });
        }
      }
      return {
        pool, zone: this.topo.zoneOf(pool),
        controllerConnected: this.isScopeConnected(pool),
        direction: this.directions.get(pool) ?? null,
        riskCarriers: this.riskCarriers(pool),
        slots: [...(this.topo.slotPools.get(pool) ?? [])].map(slot => ({ slot, occupied: !!this.slots.get(slot)?.occupied })),
        handover: this.handover.get(pool) ?? null,
        exitOnly: this.exitOnly.has(pool),
        blockers,
      };
    });
    const zones = [...this.topo.zones.keys()].map(id => ({
      id, connected: this.isScopeConnected(id), boot: this.ledger.currentBoot(id) ?? null,
    }));
    const ports = [...this.topo.ports.keys()].map(id => this.inspectPort(id));
    const waitQueue = this.order
      .map(id => this.requests.get(id))
      .filter(r => [REQUEST.WAITING, REQUEST.BLOCKED].includes(r.state))
      .map(r => ({ request: r.id, state: r.state, blocker: r.blocker, detail: r.blockerDetail }));
    return { carriers, requests, pools, zones, ports, waitQueue, eventSeq: this.seqCounter };
  }

  publicRequest(req) {
    return {
      id: req.id, seal: req.seal, from: req.from, to: req.to, kind: req.kind,
      follows: req.follows, state: req.state, blocker: req.blocker, blockerDetail: req.blockerDetail,
      sendId: req.sendId, homeZone: req.homeZone,
      route: req.route ? req.route.map(e => `${e.from}>${e.to}`) : null,
    };
  }

  // 资料流统一入口（HTTP feed 与回放都走这里）
  ingest(stream, record) {
    switch (stream) {
      case 'signals': return this.ingestController(record);
      case 'zoneSignals': return this.ingestZone(record);
      case 'confirmedStops': return this.ingestConfirmedStop(record);
      case 'recoveries': return this.registerRecovery({ ...record, disposition: record.disposition ?? 'continue' });
      case 'requests': return this.registerRequest(record);
      default: throw new Error(`中心服务不接收 ${stream} 流（静态资料请在启动时加载）`);
    }
  }
}
