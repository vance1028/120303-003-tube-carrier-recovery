// 线路图：站点、可换向管段（directionPool）、控制区、检修口与路径搜索。
// 关键现场约束：
//  - 同一 directionPool 的有向边共用同一物理管段，同一时刻只允许一个走向
//  - 无 buffer 的站点（如 J）只能经过，不能停筒、不能作为目的站
//  - 线路图没有列出的方向不可行

export class Topology {
  constructor(input = {}) {
    const stations = input.network?.stations ?? [];
    const segments = input.network?.segments ?? [];
    const zones = input.controlZones ?? [];
    const ports = input.fieldStations ?? [];

    this.stations = new Map(stations.map(s => [s.id, { id: s.id, scan: !!s.scan, buffer: s.buffer ?? 0 }]));
    this.edges = segments.map((s, i) => {
      if (!this.stations.has(s.from) || !this.stations.has(s.to)) {
        throw new Error(`管段 ${i} 引用了未知站点 ${s.from}->${s.to}`);
      }
      return { from: s.from, to: s.to, pool: s.directionPool };
    });
    // 邻接表：from -> [{to, pool}]
    this.adjacency = new Map();
    for (const edge of this.edges) {
      if (!this.adjacency.has(edge.from)) this.adjacency.set(edge.from, []);
      this.adjacency.get(edge.from).push({ to: edge.to, pool: edge.pool });
    }
    this.pools = new Set(this.edges.map(e => e.pool));
    // pool -> 该物理管段上的全部有向边
    this.poolEdges = new Map();
    for (const edge of this.edges) {
      if (!this.poolEdges.has(edge.pool)) this.poolEdges.set(edge.pool, []);
      this.poolEdges.get(edge.pool).push(edge);
    }
    // 控制区：每栋楼各有发令台；跨楼栋管段无中途停车位
    this.zones = new Map(zones.map(z => [z.id, {
      id: z.id, owns: new Set(z.owns), isolates: [...(z.isolates ?? [])],
    }]));
    this.poolZone = new Map();
    for (const zone of this.zones.values()) {
      for (const pool of zone.owns) this.poolZone.set(pool, zone.id);
    }
    // 经设备协议确认具备“可区分分隔点”的管段：slot 标识分隔单元
    this.slotPools = new Map(); // pool -> Set(slot)
    for (const zone of this.zones.values()) {
      for (const slot of zone.isolates) {
        const pool = slot.split('-').slice(0, -1).join('-');
        if (!this.slotPools.has(pool)) this.slotPools.set(pool, new Set());
        this.slotPools.get(pool).add(slot);
      }
    }
    // 检修口（人员可从该口取筒；port 所在 pool 与指向）
    this.ports = new Map(ports.map(p => [p.id, { ...p }]));
  }

  canStop(nodeId) {
    return (this.stations.get(nodeId)?.buffer ?? 0) > 0;
  }

  canScan(nodeId) {
    return !!this.stations.get(nodeId)?.scan;
  }

  zoneOf(pool) {
    return this.poolZone.get(pool);
  }

  // BFS 求一条有向路径，返回边序列（确定性：按线路图声明顺序展开）。
  // unavailablePool 中的物理管段视为当前不可行（如对端离线），据此绕行。
  findRoute(from, to, unavailablePool = new Set()) {
    if (!this.stations.has(from) || !this.stations.has(to)) return null;
    if (from === to) return [];
    const queue = [from];
    const parent = new Map([[from, null]]);
    while (queue.length) {
      const current = queue.shift();
      for (const next of this.adjacency.get(current) ?? []) {
        if (parent.has(next.to) || unavailablePool.has(next.pool)) continue;
        parent.set(next.to, { from: current, edge: next });
        if (next.to === to) {
          const route = [];
          let node = to;
          while (node !== from) {
            const step = parent.get(node);
            route.unshift({ from: step.from, to: node, pool: step.edge.pool });
            node = step.from;
          }
          return route;
        }
        queue.push(next.to);
      }
    }
    return null;
  }

  // 路径上的全部物理管段（去重，保持顺序）
  poolsOf(route) {
    const out = [];
    for (const edge of route) if (!out.includes(edge.pool)) out.push(edge.pool);
    return out;
  }

  // 路径中位于某 pool 之后的下一个可制停站点（同向跟进时的“下段制停位置”）
  nextBufferedAfter(route, poolIndex) {
    let node = route[poolIndex].to;
    for (let i = poolIndex + 1; i < route.length; i++) {
      if (this.canStop(node)) return node;
      node = route[i].to;
    }
    return this.canStop(node) ? node : null;
  }
}
