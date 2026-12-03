// 区发令台客户端（两个区可在不同本地进程运行）。
// 两种用法：
//   一次性命令：node src/console.mjs <host> <port> <kind> [json字段...]
//   交互值守：  node src/console.mjs <host> <port> watch       （订阅事件 + REPL）
// 每个发令台用 zone 过滤自己的视图；连接状态变化只影响本台，不替代任何物证。

import { createConnection } from 'node:net';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';
import { CONSOLE_OPS } from './protocol.mjs';

export function callConsole(endpoint, data, id) {
  return new Promise((resolve, reject) => {
    const socket = createConnection(endpoint);
    const rl = createInterface({ input: socket, crlfDelay: Infinity });
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      rl.close();
      socket.destroy();
      reject(new Error('发令台连接超时'));
    }, 5000);
    socket.on('error', error => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      rl.close();
      reject(error);
    });
    rl.on('line', line => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      const message = JSON.parse(line);
      rl.close();
      socket.end();
      if (message.kind === 'result') resolve(message.result);
      else reject(new Error(message.error ?? '未知回执'));
    });
    socket.write(JSON.stringify({ id: id ?? `cli-${Date.now()}`, data }) + '\n');
  });
}

export function subscribe(endpoint, onEvent) {
  const socket = createConnection(endpoint);
  const rl = createInterface({ input: socket, crlfDelay: Infinity });
  const ready = new Promise(resolve => {
    rl.on('line', line => {
      const message = JSON.parse(line);
      if (message.kind === 'subscribed') return resolve();
      if (message.kind === 'event') onEvent(message.entry);
    });
  });
  socket.on('error', () => {});
  socket.on('connect', () => socket.write(JSON.stringify({ op: 'subscribe' }) + '\n'));
  socket.ready = ready;
  return socket;
}

// 只展示本楼栋相关内容
export function zoneView(board, zone) {
  if (!zone) return board;
  const pools = new Set(board.pools.filter(p => p.zone === zone).map(p => p.pool));
  return {
    ...board,
    pools: board.pools.filter(p => p.zone === zone),
    carriers: board.carriers.filter(c => c.possiblePools.some(p => pools.has(p)) ||
      board.requests.some(r => r.seal === c.seal && r.homeZone === zone)),
    requests: board.requests.filter(r => r.homeZone === zone ||
      (r.route ?? []).some(edge => pools.has(edge.split('>')[1] ? edge.split('>')[0] : edge))),
    ports: board.ports.filter(p => p.ownerZone === zone),
    zones: board.zones.filter(z => z.id === zone),
  };
}

const HELP = `
发令台命令（kind 与 JSON 字段）：
  request   id seal from to [follows] [kind]   登记新请求
  evaluate  requestId                           手动重评发筒许可
  sign      requestId                           收发室签收（须封签到站）
  locate    seal                                查找载筒（可能管段/证据）
  recover   id port pool seal [disposition]     登记检修口取筒（continue|end）
  seal-route seal from to [requestId]           扫码后续运至回收站/目的站
  exit-only pool [reason]                       管段改只出不进
  clear-exit-only pool
  resume    seal                                安全停点后本地续运
  inspect   port                                检修口视角（另一端是否仍可控等）
  board                                         值班员总览
  watch                                         订阅事件流（Ctrl+C 退出）
`;

function parseArgs(args) {
  const [kind, ...rest] = args;
  const named = {};
  for (const item of rest) {
    const [key, value] = item.split('=');
    named[key] = /^\d+$/.test(value) ? Number(value) : value;
  }
  switch (kind) {
    case 'request':
      return { kind: CONSOLE_OPS.REQUEST, id: rest[0], seal: rest[1], from: rest[2], to: rest[3],
        follows: rest[4] && !rest[4].includes('=') ? rest[4] : named.follows ?? null,
        requestKind: named.kind ?? 'normal' };
    case 'evaluate': return { kind: CONSOLE_OPS.EVAL, requestId: rest[0] };
    case 'sign': return { kind: CONSOLE_OPS.SIGN, requestId: rest[0] };
    case 'locate': return { kind: CONSOLE_OPS.LOCATE, seal: rest[0] };
    case 'recover': return { kind: CONSOLE_OPS.RECOVER, id: rest[0], port: rest[1], pool: rest[2], seal: rest[3], disposition: rest[4] ?? 'continue' };
    case 'seal-route': return { kind: CONSOLE_OPS.SEAL_ROUTE, seal: rest[0], from: rest[1], to: rest[2], requestId: rest[3] };
    case 'exit-only': return { kind: CONSOLE_OPS.SET_EXIT_ONLY, pool: rest[0], reason: rest[1] ?? 'field-directive' };
    case 'clear-exit-only': return { kind: CONSOLE_OPS.CLEAR_EXIT_ONLY, pool: rest[0] };
    case 'resume': return { kind: CONSOLE_OPS.RESUME, seal: rest[0] };
    case 'inspect': return { kind: CONSOLE_OPS.INSPECT_PORT, port: rest[0] };
    case 'board': return { kind: CONSOLE_OPS.BOARD };
    default: throw new Error(`未知命令 ${kind}\n${HELP}`);
  }
}

async function main() {
  const [host, portRaw, ...args] = process.argv.slice(2);
  const port = Number(portRaw);
  if (!host || !Number.isInteger(port)) throw new Error(`用法：node src/console.mjs <host> <port> <命令>\n${HELP}`);
  const endpoint = { host, port };

  if (args[0] === 'watch') {
    subscribe(endpoint, entry => console.log(JSON.stringify(entry, null, 0)));
    const rl = createInterface({ input: process.stdin });
    console.log('已订阅中心事件。输入 board 查看总览，help 查看命令，exit 退出。');
    rl.on('line', async line => {
      const tokens = line.trim().split(/\s+/).filter(Boolean);
      if (!tokens.length || tokens[0] === 'help') return console.log(HELP);
      if (tokens[0] === 'exit') return process.exit(0);
      try {
        const result = await callConsole(endpoint, parseArgs(tokens));
        console.log(JSON.stringify(result, null, 2));
      } catch (error) {
        console.error('拒绝：' + error.message);
      }
    });
    return;
  }
  const result = await callConsole(endpoint, parseArgs(args));
  console.log(JSON.stringify(result, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
