import { DatabaseSync } from 'node:sqlite';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

export const SCHEMA_VERSION = 1;

/**
 * 打开（或创建）数据库文件并初始化 schema。
 * 全部状态都在这一个 SQLite 文件里：代理崩溃 / 重启后直接打开同一文件即可恢复。
 */
export function openDatabase(file: string): DatabaseSync {
  if (file !== ':memory:') {
    mkdirSync(dirname(file), { recursive: true });
  }
  const db = new DatabaseSync(file);
  // WAL 让并发的读请求不会阻塞写事务；normal 同步级别在崩溃安全和吞吐间折中。
  db.exec('PRAGMA journal_mode=WAL');
  db.exec('PRAGMA synchronous=NORMAL');
  db.exec('PRAGMA foreign_keys=ON');
  db.exec('PRAGMA busy_timeout=5000');
  initSchema(db);
  return db;
}

function initSchema(db: DatabaseSync): void {
  db.exec('BEGIN');
  try {
    db.exec(`
      CREATE TABLE IF NOT EXISTS schema_meta (
        key   TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );

      -- 一条流（底图进程 / 图层进程各一条或多条）
      CREATE TABLE IF NOT EXISTS streams (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        name      TEXT NOT NULL UNIQUE,
        retention INTEGER NOT NULL CHECK (retention > 0),
        -- 累计发布计数，只增不减；seq 即从 1 开始的提交序号
        seq_counter INTEGER NOT NULL DEFAULT 0
      );

      -- 一条流内的消息；seq 在流内单调递增，提交顺序即交付顺序
      CREATE TABLE IF NOT EXISTS messages (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        stream_id  INTEGER NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
        seq        INTEGER NOT NULL,
        payload    TEXT NOT NULL,
        UNIQUE(stream_id, seq)
      );

      -- 消息的前置声明，允许跨流引用。
      -- 注意：不对外键做级联删除——即使目标消息被保留裁剪清理，引用本身也要保留，
      -- 这样仍在保留范围内的后续消息才能识别出“前置已丢失、不可交付”。
      -- 引用的生命周期跟随“声明它的消息”（message_id 级联），而非目标消息。
      CREATE TABLE IF NOT EXISTS prerequisites (
        id            INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id    INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        target_stream TEXT NOT NULL,
        target_seq    INTEGER NOT NULL,
        position      INTEGER NOT NULL
      );

      -- 每个订阅的独立推进进度
      CREATE TABLE IF NOT EXISTS subscriptions (
        id   INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE
      );

      -- 订阅级别的“已确认水位”：
      -- 消息被清理后，其交付记录随之删除，但该订阅确认到了哪个序号必须保留，
      -- 否则重启/清理后无法判断新消息的前置是否已被该订阅确认。
      CREATE TABLE IF NOT EXISTS subscription_progress (
        subscription_id INTEGER NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
        stream_id       INTEGER NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
        acked_seq       INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (subscription_id, stream_id)
      );

      -- 每个订阅、每条消息至多一条结果
      CREATE TABLE IF NOT EXISTS deliveries (
        id              INTEGER PRIMARY KEY AUTOINCREMENT,
        subscription_id INTEGER NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
        message_id      INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        kind            TEXT NOT NULL CHECK (kind IN ('deliverable','undeliverable')),
        status_code     TEXT,
        reason          TEXT,
        state           TEXT NOT NULL CHECK (state IN ('in_flight','acked')),
        attempt         INTEGER NOT NULL DEFAULT 1,
        created_at      TEXT NOT NULL DEFAULT (datetime('now')),
        UNIQUE(subscription_id, message_id)
      );

      CREATE INDEX IF NOT EXISTS idx_messages_stream_seq
        ON messages(stream_id, seq);
      CREATE INDEX IF NOT EXISTS idx_prereq_message
        ON prerequisites(message_id);
      CREATE INDEX IF NOT EXISTS idx_deliveries_sub_state
        ON deliveries(subscription_id, state);
      CREATE INDEX IF NOT EXISTS idx_deliveries_message
        ON deliveries(message_id);
    `);

    const row = db
      .prepare("SELECT value FROM schema_meta WHERE key = 'version'")
      .get() as { value: string } | undefined;
    if (!row) {
      db.prepare("INSERT INTO schema_meta(key, value) VALUES('version', ?)").run(
        String(SCHEMA_VERSION),
      );
    } else if (Number(row.value) !== SCHEMA_VERSION) {
      throw new Error(
        `数据库 schema 版本不兼容：文件为 v${row.value}，程序需要 v${SCHEMA_VERSION}`,
      );
    }
    db.exec('COMMIT');
  } catch (err) {
    db.exec('ROLLBACK');
    throw err;
  }
}
