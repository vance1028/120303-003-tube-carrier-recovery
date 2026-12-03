// 设备身份账：按 (scope, boot) 维护纪元与 seq 去重。
// 资料规则：boot 切换后 seq 可重用，因此消息身份是 (scope, boot, seq) 而不是 seq 本身。
// 连接断开/重连是传输事实，不等于设备复位——重连后仍沿用当前 boot 纪元。
// 不能把重新编号（新 boot）后的控制器消息接到另一次发筒上。

export class EpochLedger {
  constructor() {
    this.boot = new Map();       // scope -> 当前 boot 标识
    this.seen = new Map();       // scope -> Set(`${boot}|${seq}`)
    this.knownScopes = new Set();
  }

  // 处理一条带 boot/seq 的来件。
  // 返回 { scope, boot, previousBoot, seq, duplicate, bootChanged }
  observe(scope, boot, seq) {
    this.knownScopes.add(scope);
    const previous = this.boot.get(scope);
    const bootChanged = boot !== undefined && boot !== previous;
    if (bootChanged) {
      this.boot.set(scope, boot);
      this.seen.set(scope, new Set());
    }
    let duplicate = false;
    if (seq !== undefined) {
      const key = `${this.boot.get(scope)}|${seq}`;
      const set = this.seen.get(scope) ?? new Set();
      this.seen.set(scope, set);
      duplicate = set.has(key);
      set.add(key);
    }
    return { scope, boot: this.boot.get(scope), previousBoot: previous, seq, duplicate, bootChanged: !!bootChanged };
  }

  currentBoot(scope) {
    return this.boot.get(scope);
  }

  // 来件 boot 与当前纪元不符。
  // 已知当前纪元却来了别的 boot：旧纪元迟到件（忽略）。
  // 尚未观察到该 scope 的任何 boot：纪元未知，按新资料正常受理（不能凭空丢弃）。
  isStale(scope, boot) {
    const current = this.boot.get(scope);
    return current !== undefined && boot !== undefined && boot !== current;
  }
}
