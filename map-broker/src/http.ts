import { createServer, IncomingMessage, Server, ServerResponse } from 'node:http';
import { Broker } from './broker';
import { BrokerError } from './types';

interface Route {
  method: string;
  pattern: RegExp;
  handler: (params: Record<string, string>, body: any, url: URL) => Promise<unknown>;
}

export function createHttpServer(broker: Broker): Server {
  const routes: Route[] = [
    {
      method: 'GET',
      pattern: /^\/health$/,
      handler: async () => ({ status: 'ok', service: 'map-broker' }),
    },
    {
      method: 'POST',
      pattern: /^\/streets$/,
      handler: async (_p, body) =>
        broker.ensureStream(String(body.name), Number(body.retention)),
    },
    {
      method: 'GET',
      pattern: /^\/streets$/,
      handler: async () => broker.listStreams(),
    },
    {
      method: 'POST',
      pattern: /^\/publish$/,
      handler: async (_p, body) =>
        broker.publish({
          stream: String(body.stream),
          payload: body.payload,
          prerequisites: Array.isArray(body.prerequisites)
            ? body.prerequisites
            : undefined,
        }),
    },
    {
      method: 'POST',
      pattern: /^\/subscriptions$/,
      handler: async (_p, body) => broker.ensureSubscription(String(body.name)),
    },
    {
      method: 'POST',
      pattern: /^\/fetch$/,
      handler: async (_p, body, url) => {
        const max = Number(body.maxMessages ?? url.searchParams.get('maxMessages') ?? 1);
        return broker.fetch(String(body.subscription), max);
      },
    },
    {
      method: 'POST',
      pattern: /^\/ack$/,
      handler: async (_p, body) =>
        broker.acknowledge(String(body.subscription), Number(body.deliveryId)),
    },
    {
      method: 'GET',
      pattern: /^\/stats$/,
      handler: async () => broker.stats(),
    },
  ];

  const server = createServer((req, res) => {
    handle(req, res, routes).catch((err) => writeError(res, err));
  });
  return server;
}

async function handle(
  req: IncomingMessage,
  res: ServerResponse,
  routes: Route[],
): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const path = url.pathname.replace(/\/+$/, '') || '/';
  const route = routes.find(
    (r) => r.method === (req.method ?? '') && r.pattern.test(path),
  );
  if (!route) {
    writeError(
      res,
      new BrokerError('NOT_FOUND', `没有匹配的路由：${req.method} ${path}`, 404),
    );
    return;
  }
  const body = await readJsonBody(req);
  const result = await route.handler({}, body, url);
  writeJson(res, 200, result);
}

function readJsonBody(req: IncomingMessage): Promise<any> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    const MAX = 8 * 1024 * 1024; // 8MB 上限，防止异常请求撑爆内存
    req.on('data', (c: Buffer) => {
      size += c.length;
      if (size > MAX) {
        reject(new BrokerError('BODY_TOO_LARGE', '请求体超过 8MB 上限', 413));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8').trim();
      if (!raw) return resolve({});
      try {
        resolve(JSON.parse(raw));
      } catch {
        reject(new BrokerError('INVALID_JSON', '请求体不是合法 JSON'));
      }
    });
    req.on('error', reject);
  });
}

function writeJson(res: ServerResponse, status: number, data: unknown): void {
  const text = JSON.stringify(data, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(text),
  });
  res.end(text);
}

function writeError(res: ServerResponse, err: unknown): void {
  if (err instanceof BrokerError) {
    writeJson(res, err.httpStatus, {
      error: err.code,
      message: err.message,
    });
    return;
  }
  const message = err instanceof Error ? err.message : String(err);
  writeJson(res, 500, { error: 'INTERNAL', message });
}
