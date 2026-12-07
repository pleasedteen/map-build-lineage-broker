/* 自带测试：不依赖任何第三方测试框架。直接用 node dist/test/run-tests.js 运行。 */
import { mkdtempSync, rmSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, afterEach, beforeEach, test } from './harness';
import { openDatabase } from '../src/db';
import { Broker } from '../src/broker';
import { BrokerError } from '../src/types';
import { createHttpServer } from '../src/http';
import { AddressInfo } from 'node:net';

let dir: string;
let dbFile: string;
let broker: Broker;

function freshBroker(file?: string): Broker {
  const f = file ?? join(dir, `broker-${Math.random().toString(36).slice(2)}.sqlite`);
  return new Broker(openDatabase(f));
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'map-broker-test-'));
  dbFile = join(dir, 'main.sqlite');
  broker = new Broker(openDatabase(dbFile));
});

afterEach(() => {
  rmSync(dir, { recursive: true, force: true });
});

function expectThrows(code: string, fn: () => Promise<unknown>): Promise<void> {
  return fn().then(
    () => {
      throw new Error(`预期抛出 ${code}，但没有抛错`);
    },
    (err: unknown) => {
      if (!(err instanceof BrokerError) || err.code !== code) {
        const got = err instanceof Error ? `${(err as Error).name}: ${err.message}` : String(err);
        throw new Error(`预期错误码 ${code}，实际 ${got}`);
      }
    },
  );
}

// ------------------------------------------------------------ 1. 基础发布与流内顺序

test('发布按提交顺序分配单调 seq，且只保留最近 retention 条', async () => {
  await broker.ensureStream('s', 3);
  const seqs: number[] = [];
  for (let i = 0; i < 5; i++) {
    const m = await broker.publish({ stream: 's', payload: { i } });
    seqs.push(m.seq);
  }
  assertDeepEqual(seqs, [1, 2, 3, 4, 5]);
  const stats = await broker.stats();
  const s = stats.streams.find((x) => x.name === 's')!;
  assertEqual(s.retainedMessages, 3, '只保留 3 条');
  assertEqual(s.minSeq, 3);
  assertEqual(s.maxSeq, 5);
});

test('并发发布：同一条流严格串行且 seq 无空洞、无重复', async () => {
  await broker.ensureStream('hot', 100);
  const N = 200;
  const results = await Promise.all(
    Array.from({ length: N }, (_, i) =>
      broker.publish({ stream: 'hot', payload: { i } }),
    ),
  );
  const seqs = results.map((r) => r.seq).sort((a, b) => a - b);
  assertDeepEqual(seqs, Array.from({ length: N }, (_, i) => i + 1));
});

test('不能向未创建的流发布；retention 必须为正整数', async () => {
  await expectThrows('STREAM_NOT_FOUND', () =>
    broker.publish({ stream: 'nope', payload: 1 }),
  );
  await expectThrows('INVALID_RETENTION', () => broker.ensureStream('x', 0));
});

// ------------------------------------------------------------ 2. 前置消息校验

test('前置必须已提交且在保留范围内：未来消息与已清理消息都被拒绝', async () => {
  await broker.ensureStream('a', 2);
  await broker.ensureStream('b', 10);
  await broker.publish({ stream: 'a', payload: 1 }); // a#1
  await broker.publish({ stream: 'a', payload: 2 }); // a#2
  await broker.publish({ stream: 'a', payload: 3 }); // a#3 -> retention=2，a#1 被清理
  await expectThrows('PREREQ_NOT_RETAINED', () =>
    broker.publish({
      stream: 'b',
      payload: 'x',
      prerequisites: [{ stream: 'a', seq: 1 }],
    }),
  );
  await expectThrows('PREREQ_NOT_COMMITTED', () =>
    broker.publish({
      stream: 'a',
      payload: 'future',
      prerequisites: [{ stream: 'a', seq: 99 }],
    }),
  );
  // a#2 仍保留，引用它合法
  const ok = await broker.publish({
    stream: 'b',
    payload: 'ok',
    prerequisites: [{ stream: 'a', seq: 2 }],
  });
  assertEqual(ok.seq, 1);
});

// ------------------------------------------------------------ 3. 订阅推进、前置门控与队首阻塞

test('前置未确认前不能领取；确认后才能领取，且严格按流内顺序', async () => {
  await broker.ensureStream('base', 10);
  await broker.ensureStream('layer', 10);
  const base1 = await broker.publish({ stream: 'base', payload: 'b1' });
  await broker.publish({
    stream: 'layer',
    payload: 'l1',
    prerequisites: [{ stream: 'base', seq: base1.seq }],
  });
  await broker.ensureSubscription('ws');

  // layer#1 的前置 base#1 尚未确认 -> 领不到 layer，只能领到 base
  let batch = await broker.fetch('ws', 10);
  assertEqual(batch.length, 1);
  assertEqual(batch[0].stream, 'base');
  assertEqual(batch[0].kind, 'deliverable');
  const baseDeliveryId = batch[0].deliveryId;

  // base 仍未确认（in_flight）：不会产生新结果，但同一条交付可重领
  batch = await broker.fetch('ws', 10);
  assertEqual(batch.length, 1);
  assertEqual(batch[0].deliveryId, baseDeliveryId);
  assertEqual(batch[0].redelivery, true, '未确认结果可重领');

  // 确认 base 后，layer 门打开
  await broker.acknowledge('ws', baseDeliveryId);
  batch = await broker.fetch('ws', 10);
  assertEqual(batch.length, 1);
  assertEqual(batch[0].stream, 'layer');
  const view = batch[0].prerequisites[0];
  assertEqual(view.stream, 'base');
  assertEqual(view.state, 'committed');
});

test('队首等前置时本流后续消息一起等，其它流照常交付队首', async () => {
  await broker.ensureStream('base', 10);
  await broker.ensureStream('blocked', 10);
  await broker.ensureStream('free', 10);
  const b1 = await broker.publish({ stream: 'base', payload: 1 });
  await broker.publish({
    stream: 'blocked',
    payload: 'x',
    prerequisites: [{ stream: 'base', seq: b1.seq }],
  }); // blocked#1 被门控
  await broker.publish({ stream: 'blocked', payload: 'y' }); // blocked#2 必须跟着等
  await broker.publish({ stream: 'free', payload: 'f1' });
  await broker.ensureSubscription('ws');

  const got = (await broker.fetch('ws', 10)).map((d) => d.stream);
  assertDeepEqual(got, ['base', 'free']);
});

// ------------------------------------------------------------ 4. 多订阅独立推进

test('两个订阅各自独立推进，互不影响', async () => {
  await broker.ensureStream('s', 10);
  await broker.publish({ stream: 's', payload: 1 });
  await broker.ensureSubscription('a');
  await broker.ensureSubscription('b');

  const da = (await broker.fetch('a', 10))[0];
  const db = (await broker.fetch('b', 10))[0];
  assertEqual(da.deliveryId === db.deliveryId, false, '交付记录相互独立');
  await broker.acknowledge('a', da.deliveryId);

  // b 未确认：仍是 in_flight，可重领
  const redeliver = await broker.fetch('b', 10);
  assertEqual(redeliver.length, 1);
  assertEqual(redeliver[0].redelivery, true);
  assertEqual(redeliver[0].deliveryId, db.deliveryId);

  const stats = await broker.stats();
  const subA = stats.subscriptions.find((x) => x.name === 'a')!;
  const subB = stats.subscriptions.find((x) => x.name === 'b')!;
  assertEqual(subA.acked, 1);
  assertEqual(subB.inFlight, 1);
});

// ------------------------------------------------------------ 5. 不可交付结果

test('前置已被清理且无法补齐：收到可确认的 undeliverable，确认后本流继续', async () => {
  await broker.ensureStream('base', 1); // 只留 1 条
  await broker.ensureStream('layer', 10);
  const b1 = await broker.publish({ stream: 'base', payload: 'b1' });
  await broker.publish({
    stream: 'layer',
    payload: 'l1',
    prerequisites: [{ stream: 'base', seq: b1.seq }],
  });
  // 再发一个底图版本，把 b1 挤出保留范围
  await broker.publish({ stream: 'base', payload: 'b2' });
  await broker.ensureSubscription('late-ws'); // 工作站上线时 b1 已清理

  const batch = await broker.fetch('late-ws', 10);
  // base 队首是仍保留的 b2；layer#1 的前置 b1 已丢失
  const streams = batch.map((d) => `${d.stream}:${d.kind}`);
  assertDeepEqual(streams, ['base:deliverable', 'layer:undeliverable']);
  const und = batch.find((d) => d.kind === 'undeliverable')!;
  assertEqual(und.statusCode, 'PRECONDITION_LOST');
  assertEqual(und.satisfiesPrerequisites, false);
  assertEqual(und.prerequisites[0].state, 'missing');

  // 确认不可交付结果
  const ack = await broker.acknowledge('late-ws', und.deliveryId);
  assertEqual(ack.satisfiesPrerequisites, false);

  // 本流可以继续：layer 再发一条无前置消息，应可正常交付
  await broker.publish({ stream: 'layer', payload: 'l2' });
  const next = await broker.fetch('late-ws', 10);
  const layerNext = next.find((d) => d.stream === 'layer');
  assertEqual(layerNext?.kind, 'deliverable');
  assertEqual(layerNext?.seq, 2);
});

test('不可交付的确认不能满足其它消息的前置', async () => {
  await broker.ensureStream('base', 1);
  await broker.ensureStream('layer', 10);
  const b1 = await broker.publish({ stream: 'base', payload: 'b1' });
  const l1 = await broker.publish({
    stream: 'layer',
    payload: 'l1',
    prerequisites: [{ stream: 'base', seq: b1.seq }],
  });
  // l2 以前置 l1 为例：l1 在该订阅处是 undeliverable，确认它也不能让 l2 满足条件
  await broker.publish({
    stream: 'layer',
    payload: 'l2',
    prerequisites: [{ stream: 'layer', seq: l1.seq }],
  });
  await broker.publish({ stream: 'base', payload: 'b2' }); // 清掉 b1
  await broker.ensureSubscription('ws');

  let batch = await broker.fetch('ws', 10);
  const und = batch.find((d) => d.stream === 'layer' && d.seq === 1)!;
  assertEqual(und.kind, 'undeliverable');
  await broker.acknowledge('ws', und.deliveryId);

  // l2 的前置 l1 仍保留（layer retention=10），但该订阅对 l1 只有 undeliverable 确认，
  // 不满足前置 -> l2 继续等待，而不是被交付
  batch = await broker.fetch('ws', 10);
  const l2 = batch.find((d) => d.stream === 'layer' && d.seq === 2);
  assertEqual(l2, undefined, 'undeliverable 的确认不能满足前置，l2 必须继续等待');
});

// ------------------------------------------------------------ 6. 确认的边界

test('确认只对该订阅已领取且仍在保留范围内的结果生效', async () => {
  await broker.ensureStream('s', 1);
  await broker.publish({ stream: 's', payload: 1 });
  await broker.ensureSubscription('ws');
  const d = (await broker.fetch('ws', 10))[0];

  // 别的订阅不能确认这条交付
  await broker.ensureSubscription('intruder');
  await expectThrows('DELIVERY_NOT_FOUND', () =>
    broker.acknowledge('intruder', d.deliveryId),
  );

  // 把消息挤出保留范围：消息连同其交付记录被级联清理，确认不再生效
  await broker.publish({ stream: 's', payload: 2 });
  await expectThrows('DELIVERY_NOT_FOUND', () =>
    broker.acknowledge('ws', d.deliveryId),
  );

  // 不存在的交付号
  await expectThrows('DELIVERY_NOT_FOUND', () =>
    broker.acknowledge('ws', 999999),
  );
});

test('重复确认被拒绝', async () => {
  await broker.ensureStream('s', 10);
  await broker.publish({ stream: 's', payload: 1 });
  await broker.ensureSubscription('ws');
  const d = (await broker.fetch('ws', 10))[0];
  await broker.acknowledge('ws', d.deliveryId);
  await expectThrows('ALREADY_ACKNOWLEDGED', () =>
    broker.acknowledge('ws', d.deliveryId),
  );
});

// ------------------------------------------------------------ 7. 崩溃重启持久化

test('代理重启后，同名订阅从持久化进度接续，未确认结果可重领', async () => {
  await broker.ensureStream('s', 10);
  await broker.publish({ stream: 's', payload: 1 });
  await broker.publish({ stream: 's', payload: 2 });
  await broker.ensureSubscription('ws');
  const first = (await broker.fetch('ws', 10))[0]; // 领取 #1 但不确认
  assertEqual(first.seq, 1);

  // 模拟崩溃：丢弃内存对象，重新打开同一个文件
  const restarted = freshBroker(dbFile);
  const redeliver = await restarted.fetch('ws', 10);
  assertEqual(redeliver.length, 1);
  assertEqual(redeliver[0].seq, 1);
  assertEqual(redeliver[0].deliveryId, first.deliveryId, '交付 ID 持久化稳定');
  assertEqual(redeliver[0].redelivery, true);

  await restarted.acknowledge('ws', redeliver[0].deliveryId);
  const more = await restarted.fetch('ws', 10);
  assertEqual(more.length, 1);
  assertEqual(more[0].seq, 2, '确认后从持久化进度接续到 #2');
  await restarted.acknowledge('ws', more[0].deliveryId);

  // 再重启一次：已确认的 #1/#2 都不会重放
  const restarted2 = freshBroker(dbFile);
  const empty = await restarted2.fetch('ws', 10);
  assertEqual(empty.length, 0);
});

// ------------------------------------------------------------ 8. 存储有界性

test('海量发布后，历史行数只受 retention / 前置数 / 订阅数约束，与累计发布量无关', async () => {
  const retention = 5;
  const subs = 3;
  await broker.ensureStream('s', retention);
  for (let i = 0; i < subs; i++) await broker.ensureSubscription(`ws-${i}`);

  const N = 500;
  for (let i = 0; i < N; i++) {
    await broker.publish({ stream: 's', payload: { i } });
  }
  // 所有订阅把保留下来的消息全部领取并确认
  for (let i = 0; i < subs; i++) {
    for (;;) {
      const batch = await broker.fetch(`ws-${i}`, 100);
      if (batch.length === 0) break;
      for (const d of batch) await broker.acknowledge(`ws-${i}`, d.deliveryId);
    }
  }

  const stats = await broker.stats();
  assertEqual(stats.totalMessages, retention, '消息数 = retention，与 500 次发布无关');
  // 每条保留消息每个订阅至多一条交付
  assertEqual(stats.totalDeliveries, retention * subs);
  const s = stats.streams.find((x) => x.name === 's')!;
  assertEqual(s.minSeq, N - retention + 1);
  assertEqual(s.maxSeq, N);
});

test('带前置的消息被裁剪后，引用仍保留以支撑不可交付判定，但数量仍有界', async () => {
  await broker.ensureStream('base', 2);
  await broker.ensureStream('layer', 2);
  for (let i = 1; i <= 50; i++) {
    const b = await broker.publish({ stream: 'base', payload: i });
    await broker.publish({
      stream: 'layer',
      payload: i,
      prerequisites: [{ stream: 'base', seq: b.seq }],
    });
  }
  const stats = await broker.stats();
  assertEqual(stats.totalMessages, 4, '两条流各保留 2 条');
  // 前置引用跟随声明者：layer 保留 2 条 -> 2 行 prerequisites，与 50 次发布无关
  const prereqCount = (
    broker as unknown as { db: { prepare: (s: string) => { get: () => unknown } } }
  ).db.prepare('SELECT COUNT(*) AS c FROM prerequisites').get() as { c: number };
  assertEqual(prereqCount.c, 2, '前置引用数只由保留消息的引用数决定');
});

// ------------------------------------------------------------ 9. HTTP 端到端

let port = 0;
let server: ReturnType<typeof createHttpServer>;
let httpBroker: Broker;

beforeEach(async () => {
  const f = join(dir, 'http.sqlite');
  httpBroker = new Broker(openDatabase(f));
  server = createHttpServer(httpBroker);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  port = (server.address() as AddressInfo).port;
});

afterEach(async () => {
  await new Promise<void>((resolve) => server.close(() => resolve()));
});

async function call(method: string, path: string, body?: unknown): Promise<any> {
  const res = await fetch(`http://127.0.0.1:${port}${path}`, {
    method,
    headers: { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  const json = text ? JSON.parse(text) : {};
  if (!res.ok) {
    const err = new Error(`HTTP ${res.status}: ${JSON.stringify(json)}`);
    (err as any).status = res.status;
    (err as any).body = json;
    throw err;
  }
  return json;
}

test('HTTP 端到端：建流 -> 发布带前置 -> 订阅 -> 门控领取 -> 确认 -> 再领取', async () => {
  const health = await call('GET', '/health');
  assertEqual(health.status, 'ok');

  await call('POST', '/streets', { name: 'base', retention: 10 });
  await call('POST', '/streets', { name: 'layer', retention: 10 });
  const b1 = await call('POST', '/publish', { stream: 'base', payload: 'b1' });
  await call('POST', '/publish', {
    stream: 'layer',
    payload: 'l1',
    prerequisites: [{ stream: 'base', seq: b1.seq }],
  });
  await call('POST', '/subscriptions', { name: 'ws' });

  let batch = await call('POST', '/fetch', { subscription: 'ws', maxMessages: 10 });
  assertEqual(batch.length, 1);
  assertEqual(batch[0].stream, 'base');

  const ackBody = await call('POST', '/ack', {
    subscription: 'ws',
    deliveryId: batch[0].deliveryId,
  });
  assertEqual(ackBody.acknowledged, true);

  batch = await call('POST', '/fetch', { subscription: 'ws', maxMessages: 10 });
  assertEqual(batch.length, 1);
  assertEqual(batch[0].stream, 'layer');

  const stats = await call('GET', '/stats');
  assertEqual(stats.streams.length, 2);
});

test('HTTP 错误返回结构化 JSON 与正确状态码', async () => {
  const err = await call('POST', '/publish', { stream: 'ghost', payload: 1 }).then(
    () => null,
    (e) => e,
  );
  assertEqual(err.status, 404);
  assertEqual(err.body.error, 'STREAM_NOT_FOUND');

  const notFound = await call('GET', '/nope').then(() => null, (e) => e);
  assertEqual(notFound.status, 404);
});

after(() => {
  // 兜底：确认临时目录都被清理
  if (existsSync(dir)) rmSync(dir, { recursive: true, force: true });
});

// ------------------------------------------------------------ 断言工具

function assertEqual(actual: unknown, expected: unknown, hint?: string): void {
  if (actual !== expected) {
    throw new Error(
      `${hint ? `[${hint}] ` : ''}期望 ${fmt(expected)}，实际 ${fmt(actual)}`,
    );
  }
}

function assertDeepEqual(actual: unknown, expected: unknown, hint?: string): void {
  const a = JSON.stringify(actual);
  const e = JSON.stringify(expected);
  if (a !== e) {
    throw new Error(`${hint ? `[${hint}] ` : ''}期望 ${e}，实际 ${a}`);
  }
}

function fmt(v: unknown): string {
  return typeof v === 'string' ? `"${v}"` : JSON.stringify(v);
}
