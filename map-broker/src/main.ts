import { openDatabase } from './db';
import { Broker } from './broker';
import { createHttpServer } from './http';

interface CliOptions {
  dbFile: string;
  port: number;
  seed: boolean;
}

function parseArgs(argv: string[]): CliOptions {
  const opts: CliOptions = {
    dbFile: process.env.BROKER_DB ?? './data/broker.sqlite',
    port: Number(process.env.BROKER_PORT ?? 8080),
    seed: process.env.BROKER_SEED === '1',
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '--db') opts.dbFile = argv[++i];
    else if (a === '--port') opts.port = Number(argv[++i]);
    else if (a === '--seed') opts.seed = true;
    else if (a === '--help' || a === '-h') {
      printHelpAndExit();
    } else {
      throw new Error(`未知参数：${a}（用 --help 查看用法）`);
    }
  }
  if (!Number.isInteger(opts.port) || opts.port < 1) {
    throw new Error('端口必须是正整数');
  }
  return opts;
}

function printHelpAndExit(): never {
  process.stdout.write(
    [
      'map-broker 单机消息代理',
      '',
      '用法: node dist/src/main.js [选项]',
      '选项:',
      '  --db <path>     SQLite 数据文件 (默认 ./data/broker.sqlite, 也可用 BROKER_DB)',
      '  --port <port>   HTTP 端口 (默认 8080, 也可用 BROKER_PORT)',
      '  --seed          启动前写入本地测试数据 (幂等, 也可用 BROKER_SEED=1)',
      '  -h, --help      显示帮助',
      '',
    ].join('\n'),
  );
  process.exit(0);
}

async function main(): Promise<void> {
  const opts = parseArgs(process.argv.slice(2));
  const db = openDatabase(opts.dbFile);
  const broker = new Broker(db);

  if (opts.seed) {
    // 懒加载避免无 seed 时的额外开销
    const { seedDemoData } = await import('./seed');
    await seedDemoData(broker);
  }
  const server = createHttpServer(broker);
  await new Promise<void>((resolve) => server.listen(opts.port, resolve));
  process.stdout.write(
    [
      `map-broker 已启动`,
      `  监听:     http://127.0.0.1:${opts.port}`,
      `  数据文件: ${opts.dbFile}`,
      `  测试数据: ${opts.seed ? '已写入' : '未写入（--seed 可写入）'}`,
      '',
      '接口速览:',
      '  POST /streets         创建/更新流与保留条数',
      '  GET  /streets         查看流与保留状态',
      '  POST /publish         发布消息（可带跨流前置）',
      '  POST /subscriptions   登记订阅（同名即同一进度）',
      '  POST /fetch           领取可交付/不可交付结果',
      '  POST /ack             确认一条领取结果',
      '  GET  /stats           存储与订阅统计',
      '',
    ].join('\n'),
  );

  const shutdown = (signal: string) => {
    process.stdout.write(`\n收到 ${signal}，正在关闭...\n`);
    server.close(() => {
      db.close();
      process.exit(0);
    });
  };
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

main().catch((err) => {
  process.stderr.write(`启动失败: ${err instanceof Error ? err.stack : String(err)}\n`);
  process.exit(1);
});
