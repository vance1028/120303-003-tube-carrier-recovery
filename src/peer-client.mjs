// 控制器/区站替身的 TCP 客户端：按资料协议分页轮询来件，断连后独立重连并续读。
// 协议（见 README“本地终端通讯”）：
//   请求 {op:'poll', stream, offset, limit}
//   逐行返回 kind=input（含原 record），页末 kind=end {next, complete}
//   命令 {op:'command', id, data}，终端回 kind=transport-ack（仅收讫，非业务结果）
// offset 只是传输位置；消息身份以资料字段（controller/zone + boot + seq）为准，
// 因此重连后从上次 offset 继续读，由调度内核的 EpochLedger 负责纪元与去重。

import { createConnection } from 'node:net';
import { createInterface } from 'node:readline';

export class PeerClient {
  constructor(name, endpoint, { reconnectMs = 300, maxReconnectMs = 3000, pollLimit = 100, logger = () => {} } = {}) {
    this.name = name;
    this.endpoint = endpoint; // {host, port}
    this.reconnectMs = reconnectMs;
    this.maxReconnectMs = maxReconnectMs;
    this.pollLimit = pollLimit;
    this.logger = logger;
    this.streams = new Map(); // stream -> {offset, complete, inFlight}
    this.commandQueue = [];  // {id, data, resolve, reject}
    this.timers = new Set(); // 轮询定时器，stop 时全部清理
    this.connected = false;
    this.socket = null;
    this.lines = null;
    this.stopped = false;
    this.onRecord = () => {}; // (stream, record) => void
    this.onConnectionChange = () => {};
    this.backoff = reconnectMs;
  }

  watch(stream) {
    if (!this.streams.has(stream)) this.streams.set(stream, { offset: 0, complete: false, inFlight: false });
    this.pump();
  }

  start() {
    this.stopped = false;
    this.connect();
  }

  // 设备进程以新地址重启后切换端点（物证身份仍由 boot/seq 账本保证）。
  // resetOffsets=true 表示对端是全新设备进程（资料重新从 offset 0 提供），
  // 传输偏移归零；消息身份仍由调度器按 (scope, boot, seq) 判别，不会因偏移归零而串单。
  updateEndpoint(endpoint, { resetOffsets = false } = {}) {
    this.endpoint = endpoint;
    if (resetOffsets) {
      for (const state of this.streams.values()) {
        state.offset = 0;
        state.complete = false;
        state.inFlight = false;
      }
    }
    if (!this.connected) this.connect();
  }

  // 模拟设备侧掉电：销毁当前 socket 但保持客户端存活，重连逻辑会按 backoff 重试。
  // 配合 updateEndpoint 可在新地址恢复；offset 与纪元账均保留。
  detach() {
    this.socket?.destroy();
  }

  stop() {
    this.stopped = true;
    for (const timer of this.timers) clearInterval(timer);
    this.timers.clear();
    for (const pending of this.commandQueue) pending.reject(new Error(`[${this.name}] 客户端已停止`));
    this.commandQueue.length = 0;
    this.socket?.destroy();
  }

  connect() {
    if (this.stopped || this.connected) return;
    const socket = createConnection(this.endpoint);
    this.socket = socket;
    const rl = createInterface({ input: socket, crlfDelay: Infinity });
    this.lines = rl;

    socket.once('connect', () => {
      this.connected = true;
      this.backoff = this.reconnectMs;
      this.onConnectionChange(true);
      this.logger(`[${this.name}] 已连接 ${this.endpoint.host}:${this.endpoint.port}`);
      for (const state of this.streams.values()) state.inFlight = false;
      this.pump();
      this.flushCommands();
    });
    rl.on('line', line => this.handleLine(line));
    socket.on('error', () => {}); // 断连走 close 统一处理
    socket.on('close', () => {
      if (!this.connected && !this.stopped) return; // 重连循环中的重复事件
      this.connected = false;
      this.onConnectionChange(false);
      this.logger(`[${this.name}] 连接断开，${this.backoff}ms 后重连`);
      if (this.stopped) return;
      const delay = this.backoff;
      this.backoff = Math.min(this.backoff * 2, this.maxReconnectMs);
      const timer = setTimeout(() => this.connect(), delay);
      timer.unref?.();
    });
  }

  handleLine(line) {
    let message;
    try {
      message = JSON.parse(line);
    } catch {
      return this.logger(`[${this.name}] 收到无法解析的一行，已忽略`);
    }
    if (message.kind === 'input') {
      const state = this.streams.get(message.stream);
      this.onRecord(message.stream, message.record);
      if (state) state.offset = message.offset + 1;
    } else if (message.kind === 'end') {
      const state = [...this.streams.values()].find(s => s.inFlight);
      if (state) {
        state.inFlight = false;
        state.complete = message.complete;
      }
      this.pump();
    } else if (message.kind === 'transport-ack') {
      const pending = this.commandQueue.find(c => c.id === message.id);
      if (pending) {
        this.commandQueue.splice(this.commandQueue.indexOf(pending), 1);
        pending.resolve(message);
      }
    } else if (message.error) {
      this.logger(`[${this.name}] 终端错误：${message.error}`);
    }
  }

  pump() {
    if (!this.connected) return;
    for (const [stream, state] of this.streams) {
      if (state.inFlight || state.complete) continue;
      state.inFlight = true;
      this.write({ op: 'poll', stream, offset: state.offset, limit: this.pollLimit });
    }
  }

  // 设备进程可随时追加新来件：complete 后周期性续轮，新记录会接着读到
  pollForever(stream, intervalMs = 500) {
    this.watch(stream);
    const timer = setInterval(() => {
      if (this.stopped) return this.clearTimer(timer);
      const state = this.streams.get(stream);
      if (state?.complete) {
        state.complete = false;
        this.pump();
      }
    }, intervalMs);
    timer.unref?.();
    this.timers.add(timer);
    return timer;
  }

  clearTimer(timer) {
    clearInterval(timer);
    this.timers.delete(timer);
  }

  write(payload) {
    this.socket?.write(JSON.stringify(payload) + '\n');
  }

  // 发送业务命令；连接断开时排队，重连后自动补发。
  // 返回的 Promise 只在 transport-ack 时兑现——业务结果仍由现场来件证明。
  command(data, id) {
    id = id ?? `cmd-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    return new Promise((resolve, reject) => {
      this.commandQueue.push({ id, data, resolve, reject });
      this.flushCommands();
    });
  }

  flushCommands() {
    if (!this.connected) return;
    for (const pending of [...this.commandQueue]) {
      this.write({ op: 'command', id: pending.id, data: pending.data });
    }
  }
}
