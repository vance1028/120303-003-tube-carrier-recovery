// 中心调度服务（可独立进程运行）。
//  - HTTP：POST /feed 接收 {stream, record} 现场来件；GET /board 总览；GET /health
//  - TCP 发令台：一行一个 UTF-8 JSON；命令 {id, data:{kind,...}}，回执 {kind:'result'|'error', id, ...}
//    订阅 {op:'subscribe'} 后持续收到 {kind:'event', entry}
//  - 对设备替身：PeerClient 分页轮询 + 断连独立重连；命令按 scope 路由到对应设备进程
// 连接状态只代表传输可达性；物证只由带封签的来件建立，任何一端重连都不会改写另一端的物证。

import { readFile } from 'node:fs/promises';
import { createServer as createHttpServer } from 'node:http';
import { createServer as createTcpServer } from 'node:net';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';
import { Topology } from './topology.mjs';
import { Scheduler } from './scheduler.mjs';
import { PeerClient } from './peer-client.mjs';
import { CONSOLE_OPS, STREAMS, assertObject } from './protocol.mjs';

export async function buildScheduler(dataPath) {
  const input = JSON.parse(await readFile(dataPath, 'utf8'));
  const topology = new Topology(input);
  return new Scheduler(topology, { now: () => Date.now() });
}

export class CentralService {
  constructor(scheduler, config = {}) {
    this.scheduler = scheduler;
    this.config = config;
    this.peers = [];
    this.scopePeer = new Map(); // scope -> PeerClient
    this.eventSubscribers = new Set();
    this.httpServer = null;
    this.consoleServer = null;

    scheduler.commandSink = (scope, data) => this.routeCommand(scope, data);
    scheduler.on('event', entry => this.broadcast(entry));
  }

  // 设备进程连接配置
  addPeer(spec) {
    const peer = new PeerClient(spec.name, { host: spec.host, port: spec.port }, {
      reconnectMs: spec.reconnectMs ?? 250,
      logger: spec.logger ?? (() => {}),
    });
    peer.onRecord = (stream, record) => {
      try {
        this.scheduler.ingest(stream, record);
      } catch (error) {
        this.scheduler.record('ingest-rejected', { stream, error: error.message });
      }
    };
    peer.onConnectionChange = connected => {
      for (const scope of spec.scopes ?? []) this.scheduler.setConnected(scope, connected);
    };
    for (const stream of spec.streams ?? []) peer.pollForever(stream, spec.pollIntervalMs ?? 400);
    for (const scope of spec.scopes ?? []) this.scopePeer.set(scope, peer);
    this.peers.push(peer);
    return peer;
  }

  routeCommand(scope, data) {
    const peer = this.scopePeer.get(scope);
    if (!peer) {
      this.scheduler.record('command-unroutable', { scope, data });
      return;
    }
    peer.command(data).catch(error => this.scheduler.record('command-failed', { scope, error: error.message }));
  }

  broadcast(entry) {
    const line = JSON.stringify({ kind: 'event', entry }) + '\n';
    for (const socket of this.eventSubscribers) {
      if (!socket.destroyed) socket.write(line);
    }
  }

  // ---- 发令台命令分发 ---------------------------------------------------
  handleConsole(data) {
    const kind = data.kind;
    switch (kind) {
      case CONSOLE_OPS.REQUEST:
        return this.scheduler.registerRequest({
          id: data.id, seal: data.seal, from: data.from, to: data.to,
          follows: data.follows ?? null, kind: data.requestKind ?? data.kind2 ?? 'normal',
        });
      case CONSOLE_OPS.EVAL:
        return this.scheduler.evaluate(data.requestId, { force: true });
      case CONSOLE_OPS.SIGN:
        return this.scheduler.signOff(data.requestId);
      case CONSOLE_OPS.LOCATE:
        return this.scheduler.locateCarrier(data.seal);
      case CONSOLE_OPS.RECOVER:
        return this.scheduler.registerRecovery(data);
      case CONSOLE_OPS.SEAL_ROUTE:
        return this.scheduler.sealRoute(data);
      case CONSOLE_OPS.SET_EXIT_ONLY:
        this.scheduler.setExitOnly(data.pool, data.reason);
        return { pool: data.pool, exitOnly: true };
      case CONSOLE_OPS.CLEAR_EXIT_ONLY:
        this.scheduler.clearExitOnly(data.pool);
        return { pool: data.pool, exitOnly: false };
      case CONSOLE_OPS.RESUME:
        return this.scheduler.resumeCarrier(data.seal);
      case CONSOLE_OPS.INSPECT_PORT:
        return this.scheduler.inspectPort(data.port);
      case CONSOLE_OPS.BOARD:
        return this.scheduler.board();
      default:
        throw new Error(`未知命令 ${kind}`);
    }
  }

  startConsole(host, port) {
    this.consoleServer = createTcpServer(socket => {
      const rl = createInterface({ input: socket, crlfDelay: Infinity });
      socket.on('error', () => rl.close());
      rl.on('line', line => {
        let message;
        try {
          message = JSON.parse(line);
        } catch {
          return socket.write(JSON.stringify({ kind: 'error', error: 'invalid-json' }) + '\n');
        }
        if (message.op === 'subscribe') {
          this.eventSubscribers.add(socket);
          socket.once('close', () => this.eventSubscribers.delete(socket));
          socket.write(JSON.stringify({ kind: 'subscribed' }) + '\n');
          return;
        }
        try {
          const result = this.handleConsole(message.data ?? message);
          socket.write(JSON.stringify({ kind: 'result', id: message.id ?? null, ok: true, result }) + '\n');
        } catch (error) {
          socket.write(JSON.stringify({ kind: 'error', id: message.id ?? null, ok: false, error: error.message }) + '\n');
        }
      });
    });
    return new Promise(resolve => this.consoleServer.listen(port, host, () => resolve(this.consoleServer.address())));
  }

  startHttp(host, port) {
    this.httpServer = createHttpServer(async (req, res) => {
      if (req.method === 'GET' && req.url === '/health') {
        res.writeHead(200, { 'content-type': 'application/json' });
        return res.end(JSON.stringify({ ok: true, eventSeq: this.scheduler.seqCounter }));
      }
      if (req.method === 'GET' && req.url === '/board') {
        res.writeHead(200, { 'content-type': 'application/json' });
        return res.end(JSON.stringify(this.scheduler.board()));
      }
      if (req.method === 'POST' && req.url === '/feed') {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        let packet;
        try {
          packet = JSON.parse(Buffer.concat(chunks).toString('utf8'));
        } catch {
          res.writeHead(400).end(JSON.stringify({ error: 'invalid-json' }));
          return;
        }
        if (!packet || !STREAMS.has(packet.stream) || !packet.record || typeof packet.record !== 'object' || Array.isArray(packet.record)) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: '需要 {stream, record}，且 stream 受支持' }));
          return;
        }
        try {
          assertObject(packet.record, packet.stream);
        } catch (error) {
          res.writeHead(400, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: error.message }));
          return;
        }
        try {
          const entry = this.scheduler.ingest(packet.stream, packet.record);
          res.writeHead(202, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ accepted: true, entry: entry ?? null }));
        } catch (error) {
          res.writeHead(422, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: error.message }));
        }
        return;
      }
      res.writeHead(404).end();
    });
    return new Promise(resolve => this.httpServer.listen(port, host, () => resolve(this.httpServer.address())));
  }

  start() {
    for (const peer of this.peers) peer.start();
  }

  async stop() {
    for (const peer of this.peers) peer.stop();
    // 先断开发令台连接（含事件订阅），server.close 才会回调
    for (const socket of this.eventSubscribers) socket.destroy();
    this.eventSubscribers.clear();
    // fetch（undici）的 keep-alive 连接会让 server.close 等待，先强制断开
    this.consoleServer?.closeAllConnections?.();
    this.httpServer?.closeAllConnections?.();
    await new Promise(r => this.consoleServer?.close(r) ?? r());
    await new Promise(r => this.httpServer?.close(r) ?? r());
  }
}

async function main() {
  const configPath = process.argv[2];
  if (!configPath) throw new Error('用法：node src/central.mjs <config.json>');
  const config = JSON.parse(await readFile(configPath, 'utf8'));
  const scheduler = await buildScheduler(config.data);
  const service = new CentralService(scheduler, config);
  for (const spec of config.peers ?? []) service.addPeer(spec);
  const consoleAddr = await service.startConsole(config.console?.host ?? '127.0.0.1', config.console?.port ?? 0);
  const httpAddr = await service.startHttp(config.http?.host ?? '127.0.0.1', config.http?.port ?? 0);
  service.start();
  const announced = {
    console: { host: '127.0.0.1', port: consoleAddr.port },
    http: { host: '127.0.0.1', port: httpAddr.port },
  };
  console.log(JSON.stringify(announced));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    console.error(error);
    process.exitCode = 1;
  });
}
