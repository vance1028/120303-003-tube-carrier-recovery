import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import test from 'node:test';
import { packets, send } from '../tools/device-feed.mjs';

const file = new URL('../inputs.json', import.meta.url);
const input = JSON.parse(await readFile(file, 'utf8'));

const stream = "signals";

test('现场来件包含用于联调的字段关系', () => {
  const segments = input.network.segments;
  assert.ok(segments.some(a => segments.some(b => a.from === b.to && b.from === a.to && a.directionPool === b.directionPool)));
  assert.equal(input.network.stations.find(row => row.id === 'J').buffer, undefined);
  assert.ok(input.signals.some(row => row.kind === 'beam' && !row.seal));
  assert.ok(input.signals.some(a => input.signals.some(b => a.controller === b.controller && a.seq === b.seq && a.boot !== b.boot)));
  assert.ok(input.confirmedStops.some(row => row.node === 'M' && row.seal === 't1'));
  assert.ok(input.requests.filter(row => row.to === 'N').length === 2);
  assert.ok(segments.some(row => row.from === 'H' && row.to === 'N') && segments.some(row => row.from === 'H' && row.to === 'M'));
  assert.ok(input.controlZones.every(zone=>zone.owns.every(id=>input.network.segments.some(edge=>edge.directionPool===id))));
  assert.ok(input.zoneSignals.findIndex(row=>row.kind==='boot') < input.zoneSignals.findIndex(row=>row.kind==='routed'));
});

test('消息保持资料顺序并原样送达本机接收端', async t => {
  const received = [];
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    received.push(JSON.parse(Buffer.concat(chunks).toString('utf8')));
    response.writeHead(204).end();
  });
  t.after(() => new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve())));
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  await send(file, stream, 'http://127.0.0.1:' + server.address().port + '/packets');
  assert.deepEqual(received, input[stream].map(record => ({ stream, record })));
});

test('未公布的数据流会给出错误', async () => {
  await assert.rejects(packets(file, 'toString'), /对象数组/);
});
