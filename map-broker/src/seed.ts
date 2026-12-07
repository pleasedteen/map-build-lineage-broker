import { Broker } from './broker';

/**
 * 写入贴近业务的本地测试数据（幂等）：
 *  - base-map 流：底图进程发布的底图版本，保留 3 条
 *  - layer-road / layer-poi 流：图层进程发布的图层版本，各保留 2 条，跨流引用底图
 *  - 两个工作站订阅：station-A 正常推进，station-B 离线落后，用来演示重领与不可交付
 */
export async function seedDemoData(broker: Broker): Promise<void> {
  await broker.ensureStream('base-map', 3);
  await broker.ensureStream('layer-road', 2);
  await broker.ensureStream('layer-poi', 2);

  const b1 = await broker.publish({
    stream: 'base-map',
    payload: { kind: 'base-map', version: 'v1', tiles: 120 },
  });
  const b2 = await broker.publish({
    stream: 'base-map',
    payload: { kind: 'base-map', version: 'v2', tiles: 132 },
  });
  const b3 = await broker.publish({
    stream: 'base-map',
    payload: { kind: 'base-map', version: 'v3', tiles: 140 },
  });

  await broker.publish({
    stream: 'layer-road',
    payload: { kind: 'layer-road', version: 'v1', segments: 500 },
    prerequisites: [{ stream: 'base-map', seq: b1.seq }],
  });
  await broker.publish({
    stream: 'layer-road',
    payload: { kind: 'layer-road', version: 'v2', segments: 540 },
    prerequisites: [{ stream: 'base-map', seq: b3.seq }],
  });

  await broker.publish({
    stream: 'layer-poi',
    payload: { kind: 'layer-poi', version: 'v1', points: 2100 },
    prerequisites: [{ stream: 'base-map', seq: b2.seq }],
  });
  await broker.publish({
    stream: 'layer-poi',
    payload: { kind: 'layer-poi', version: 'v2', points: 2380 },
    prerequisites: [
      { stream: 'base-map', seq: b3.seq },
      { stream: 'layer-road', seq: 2 },
    ],
  });

  await broker.ensureSubscription('station-A');
  await broker.ensureSubscription('station-B');
}

// 独立运行：node dist/src/seed.js [db 文件]
// 每次运行都重建演示库，保证测试数据确定、可重复。
if (require.main === module) {
  const { rmSync } = require('node:fs') as typeof import('node:fs');
  const { openDatabase } = require('./db') as typeof import('./db');
  const dbFile = process.argv[2] ?? process.env.BROKER_DB ?? './data/demo.sqlite';
  for (const suffix of ['', '-wal', '-shm']) {
    rmSync(dbFile + suffix, { force: true });
  }
  const db = openDatabase(dbFile);
  const b = new Broker(db);
  seedDemoData(b)
    .then(() => {
      process.stdout.write(`演示数据已写入 ${dbFile}\n`);
      db.close();
    })
    .catch((err: unknown) => {
      process.stderr.write(`写入演示数据失败: ${String(err)}\n`);
      process.exit(1);
    });
}
