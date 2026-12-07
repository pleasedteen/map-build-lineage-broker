/* 极简零依赖测试框架：顺序执行，支持 beforeEach/afterEach/after 与可读输出。 */

interface TestCase {
  name: string;
  fn: () => Promise<void> | void;
}

const cases: TestCase[] = [];
const beforeHooks: Array<() => void | Promise<void>> = [];
const afterHooks: Array<() => void | Promise<void>> = [];
const beforeEachHooks: Array<() => void | Promise<void>> = [];
const afterEachHooks: Array<() => void | Promise<void>> = [];

export function test(name: string, fn: () => Promise<void> | void): void {
  cases.push({ name, fn });
}
export function before(fn: () => void | Promise<void>): void {
  beforeHooks.push(fn);
}
export function after(fn: () => void | Promise<void>): void {
  afterHooks.push(fn);
}
export function beforeEach(fn: () => void | Promise<void>): void {
  beforeEachHooks.push(fn);
}
export function afterEach(fn: () => void | Promise<void>): void {
  afterEachHooks.push(fn);
}

const GREEN = '\x1b[32m';
const RED = '\x1b[31m';
const DIM = '\x1b[2m';
const BOLD = '\x1b[1m';
const RESET = '\x1b[0m';
const TICK = '✓';
const CROSS = '✗';

export async function run(): Promise<void> {
  const started = Date.now();
  process.stdout.write(`\n${BOLD}map-broker 测试套件${RESET}\n\n`);

  for (const h of beforeHooks) await h();

  let passed = 0;
  const failures: { name: string; error: Error }[] = [];

  for (let i = 0; i < cases.length; i++) {
    const c = cases[i];
    const label = `${DIM}${String(i + 1).padStart(2, ' ')}.${RESET} ${c.name}`;
    const t0 = Date.now();
    try {
      for (const h of beforeEachHooks) await h();
      await c.fn();
      for (const h of afterEachHooks) await h();
      const ms = Date.now() - t0;
      process.stdout.write(`${GREEN}${TICK}${RESET} ${label} ${DIM}(${ms}ms)${RESET}\n`);
      passed++;
    } catch (err) {
      const ms = Date.now() - t0;
      for (const h of afterEachHooks) {
        try {
          await h();
        } catch {
          /* 清理钩子失败不掩盖原始错误 */
        }
      }
      process.stdout.write(`${RED}${CROSS}${RESET} ${label} ${DIM}(${ms}ms)${RESET}\n`);
      failures.push({ name: c.name, error: err instanceof Error ? err : new Error(String(err)) });
    }
  }

  for (const h of afterHooks) await h();

  const elapsed = Date.now() - started;
  process.stdout.write('\n────────────────────────────────────────\n');
  if (failures.length === 0) {
    process.stdout.write(
      `${GREEN}${BOLD}全部通过${RESET}：${passed}/${cases.length} 个测试，用时 ${elapsed}ms\n\n`,
    );
    process.exit(0);
  }
  process.stdout.write(
    `${RED}${BOLD}${failures.length} 个失败${RESET}，${passed}/${cases.length} 个通过，用时 ${elapsed}ms\n\n`,
  );
  for (const f of failures) {
    process.stdout.write(`${RED}${CROSS} ${f.name}${RESET}\n`);
    process.stdout.write(
      f.error.stack
        ?.split('\n')
        .map((l) => `    ${l}`)
        .join('\n') ?? `    ${f.error.message}`,
    );
    process.stdout.write('\n\n');
  }
  process.exit(1);
}

// 模块加载完成后自动执行
process.nextTick(() => {
  run().catch((err) => {
    process.stderr.write(`测试运行器崩溃: ${err?.stack ?? err}\n`);
    process.exit(1);
  });
});
