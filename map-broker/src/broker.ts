import { DatabaseSync } from 'node:sqlite';
import {
  AckResult,
  BrokerError,
  BrokerStats,
  DeliveryResult,
  PrereqRef,
  PrereqView,
  PublishedMessage,
  StreamStat,
  SubscriptionStat,
} from './types';

interface StreamRow {
  id: number;
  name: string;
  retention: number;
  seq_counter: number;
}

interface MessageRow {
  id: number;
  stream_id: number;
  seq: number;
  payload: string;
}

interface DeliveryRow {
  id: number;
  subscription_id: number;
  message_id: number;
  kind: 'deliverable' | 'undeliverable';
  status_code: string | null;
  reason: string | null;
  state: 'in_flight' | 'acked';
  attempt: number;
}

const UNDELIVERABLE_STATUS = 'PRECONDITION_LOST';

export class Broker {
  /**
   * node:sqlite 是同步驱动。所有写操作经此互斥串行化，保证多个生产者并发发布时，
   * 同一条流严格按成功提交的顺序分配 seq，且事务之间不会交错。
   */
  private mutex: Promise<unknown> = Promise.resolve();

  constructor(private readonly db: DatabaseSync) {}

  private serialize<T>(fn: () => T): Promise<T> {
    const run = this.mutex.then(fn, fn);
    // 防止单个失败污染整条链
    this.mutex = run.catch(() => undefined);
    return run;
  }

  // ---------------------------------------------------------------- 流管理

  async ensureStream(name: string, retention: number): Promise<StreamStat> {
    if (!name || typeof name !== 'string') {
      throw new BrokerError('INVALID_STREAM', '流名称不能为空');
    }
    if (!Number.isInteger(retention) || retention < 1) {
      throw new BrokerError('INVALID_RETENTION', 'retention 必须是 >= 1 的整数');
    }
    return this.serialize(() => {
      const existing = this.getStreamByName(name);
      if (existing) {
        if (existing.retention !== retention) {
          this.db
            .prepare('UPDATE streams SET retention = ? WHERE id = ?')
            .run(retention, existing.id);
          this.enforceRetention(existing.id);
        }
      } else {
        this.db
          .prepare('INSERT INTO streams(name, retention) VALUES(?, ?)')
          .run(name, retention);
      }
      return this.streamStat(this.getStreamByName(name)!);
    });
  }

  async listStreams(): Promise<StreamStat[]> {
    return this.serialize(() =>
      this.db
        .prepare('SELECT * FROM streams ORDER BY name')
        .all()
        .map((r) => this.streamStat(r as StreamRow)),
    );
  }

  // ---------------------------------------------------------------- 发布

  async publish(input: {
    stream: string;
    payload: unknown;
    prerequisites?: PrereqRef[];
  }): Promise<PublishedMessage> {
    const { stream, payload } = input;
    const prereqs = input.prerequisites ?? [];
    if (!stream || typeof stream !== 'string') {
      throw new BrokerError('INVALID_STREAM', 'stream 不能为空');
    }
    this.validatePrereqs(prereqs);

    return this.serialize(() => {
      const tx = this.db.prepare('SAVEPOINT publish');
      tx.run();
      try {
        const s = this.getStreamByName(stream);
        if (!s) {
          throw new BrokerError(
            'STREAM_NOT_FOUND',
            `流 ${stream} 不存在，请先创建并配置保留条数`,
            404,
          );
        }

        // 前置消息必须在本次发布“生效前”已提交且仍在保留范围内
        for (const p of prereqs) {
          if (p.stream === stream && p.seq > s.seq_counter) {
            throw new BrokerError(
              'PREREQ_NOT_COMMITTED',
              `前置消息 ${p.stream}#${p.seq} 尚未提交（不能引用同流未来消息）`,
              409,
            );
          }
          const target = this.findMessage(p.stream, p.seq);
          if (!target) {
            throw new BrokerError(
              'PREREQ_NOT_RETAINED',
              `前置消息 ${p.stream}#${p.seq} 不存在或已超出保留范围被清理`,
              409,
            );
          }
        }

        const nextSeq = s.seq_counter + 1;
        const payloadText = JSON.stringify(payload ?? null);
        const msgRes = this.db
          .prepare('INSERT INTO messages(stream_id, seq, payload) VALUES(?, ?, ?)')
          .run(s.id, nextSeq, payloadText);
        const messageId = Number(msgRes.lastInsertRowid);
        const insPrereq = this.db.prepare(
          'INSERT INTO prerequisites(message_id, target_stream, target_seq, position) VALUES(?, ?, ?, ?)',
        );
        prereqs.forEach((p, i) => insPrereq.run(messageId, p.stream, p.seq, i));

        this.db
          .prepare('UPDATE streams SET seq_counter = ? WHERE id = ?')
          .run(nextSeq, s.id);

        // 同事务内执行保留裁剪，保证发布成功后存储量只受 retention 约束
        this.enforceRetention(s.id);

        this.db.prepare('RELEASE SAVEPOINT publish').run();
        const retained = this.db
          .prepare('SELECT COUNT(*) AS c FROM messages WHERE stream_id = ?')
          .get(s.id) as { c: number };
        return {
          id: messageId,
          stream,
          seq: nextSeq,
          payload,
          prerequisites: prereqs.map((p) => ({ ...p })),
          retainedInStream: retained.c,
        };
      } catch (err) {
        this.db.prepare('ROLLBACK TO SAVEPOINT publish').run();
        this.db.prepare('RELEASE SAVEPOINT publish').run();
        throw err;
      }
    });
  }

  // ---------------------------------------------------------------- 订阅

  async ensureSubscription(name: string): Promise<{ name: string }> {
    if (!name || typeof name !== 'string') {
      throw new BrokerError('INVALID_SUBSCRIPTION', '订阅名不能为空');
    }
    return this.serialize(() => {
      const id = this.ensureSubscriptionRow(name);
      return { name: this.getSubscriptionName(id) };
    });
  }

  /**
   * 领取结果。
   * 规则：
   *  - 只考察每条流的队首（该订阅尚未产生结果的最小 seq）；队首被前置阻塞时，
   *    本流后续消息一律等待，其它流不受影响。
   *  - 前置全部“已被本订阅确认且仍在保留范围内” -> deliverable。
   *  - 存在已被清理、无法补齐的前置 -> undeliverable（可确认的不可交付结果）。
   *  - 前置都还在、但尚未全部确认 -> 暂不可领取，该流跳过。
   *  - 已领取未确认（in_flight）的结果可重领，attempt 递增。
   */
  async fetch(subscription: string, maxMessages = 1): Promise<DeliveryResult[]> {
    if (!subscription || typeof subscription !== 'string') {
      throw new BrokerError('INVALID_SUBSCRIPTION', '订阅名不能为空');
    }
    const limit = Math.max(1, Math.floor(Number(maxMessages) || 1));
    return this.serialize(() => {
      const subId = this.ensureSubscriptionRow(subscription);
      this.db.prepare('BEGIN IMMEDIATE').run();
      try {
        const out: DeliveryResult[] = [];
        const streams = this.db
          .prepare('SELECT * FROM streams ORDER BY id')
          .all() as StreamRow[];

        for (const s of streams) {
          if (out.length >= limit) break;
          const head = this.headMessageFor(subId, s.id);
          if (!head) continue; // 该流没有新消息

          const existing = this.getDelivery(subId, head.id);
          if (existing) {
            if (existing.state === 'in_flight') {
              // 断线/崩溃后重领
              this.db
                .prepare('UPDATE deliveries SET attempt = attempt + 1 WHERE id = ?')
                .run(existing.id);
              out.push(this.toDeliveryResult(subscription, existing, head, true));
            }
            // 已确认的不会成为队首（head 查询会跳过已产生结果的消息）
            continue;
          }

          const prereqViews = this.prereqViewsFor(head);
          const missing = prereqViews.filter((p) => p.state === 'missing');
          const unackedCommitted = prereqViews.some(
            (p) => p.state === 'committed' && !this.isPrereqAcked(subId, p),
          );

          if (missing.length > 0) {
            const delivery = this.insertDelivery(
              subId,
              head,
              'undeliverable',
              UNDELIVERABLE_STATUS,
              `前置消息已超出保留范围且本订阅未确认，无法补齐：${missing
                .map((m) => `${m.stream}#${m.seq}`)
                .join(', ')}`,
            );
            out.push(this.toDeliveryResult(subscription, delivery, head, false));
          } else if (!unackedCommitted) {
            const delivery = this.insertDelivery(subId, head, 'deliverable', null, null);
            out.push(this.toDeliveryResult(subscription, delivery, head, false));
          }
          // 否则前置尚在但未确认：该流队首等待，本流后续消息也等；其它流继续
        }

        this.db.prepare('COMMIT').run();
        return out;
      } catch (err) {
        this.db.prepare('ROLLBACK').run();
        throw err;
      }
    });
  }

  /**
   * 确认一个已领取且仍在保留范围内的结果。
   *  - 仅对该订阅、in_flight 的交付生效。
   *  - deliverable 的确认会推进该订阅在对应流上的水位，从而满足后续消息的前置。
   *  - undeliverable 的确认只让本流继续推进，绝不满足任何前置条件。
   */
  async acknowledge(
    subscription: string,
    deliveryId: number,
  ): Promise<AckResult> {
    if (!subscription || typeof subscription !== 'string') {
      throw new BrokerError('INVALID_SUBSCRIPTION', '订阅名不能为空');
    }
    if (!Number.isInteger(deliveryId)) {
      throw new BrokerError('INVALID_DELIVERY', 'deliveryId 必须是整数');
    }
    return this.serialize(() => {
      const subId = this.ensureSubscriptionRow(subscription);
      this.db.prepare('BEGIN IMMEDIATE').run();
      try {
        const d = this.db
          .prepare('SELECT * FROM deliveries WHERE id = ? AND subscription_id = ?')
          .get(deliveryId, subId) as DeliveryRow | undefined;
        if (!d) {
          throw new BrokerError(
            'DELIVERY_NOT_FOUND',
            `订阅 ${subscription} 没有编号为 ${deliveryId} 的领取记录`,
            404,
          );
        }
        if (d.state === 'acked') {
          throw new BrokerError(
            'ALREADY_ACKNOWLEDGED',
            `交付 ${deliveryId} 已经确认过，重复确认无效`,
            409,
          );
        }
        // 消息被保留裁剪时，其交付记录已由外键级联删除，
        // 因此“超出保留范围的确认”在上面的 DELIVERY_NOT_FOUND 处即被拒绝。
        const msg = this.db
          .prepare('SELECT * FROM messages WHERE id = ?')
          .get(d.message_id) as MessageRow | undefined;
        if (!msg) {
          throw new BrokerError(
            'DELIVERY_NOT_FOUND',
            `交付 ${deliveryId} 对应消息已超出保留范围，确认不再生效`,
            404,
          );
        }

        this.db
          .prepare("UPDATE deliveries SET state = 'acked' WHERE id = ?")
          .run(d.id);

        const satisfies = d.kind === 'deliverable';
        if (satisfies) {
          this.advanceProgress(subId, msg.stream_id, msg.seq);
        }
        // undeliverable：不推进水位 -> 它的确认不能满足任何前置

        this.db.prepare('COMMIT').run();
        const streamName = this.getStreamName(msg.stream_id);
        return {
          deliveryId: d.id,
          acknowledged: true,
          kind: d.kind,
          stream: streamName,
          seq: msg.seq,
          satisfiesPrerequisites: satisfies,
        };
      } catch (err) {
        this.db.prepare('ROLLBACK').run();
        throw err;
      }
    });
  }

  // ---------------------------------------------------------------- 统计

  async stats(): Promise<BrokerStats> {
    return this.serialize(() => {
      const streams = (this.db
        .prepare('SELECT * FROM streams ORDER BY name')
        .all() as StreamRow[]).map((s) => this.streamStat(s));
      const subscriptions = (this.db
        .prepare('SELECT * FROM subscriptions ORDER BY name')
        .all() as { id: number; name: string }[]).map((s) => {
          const agg = this.db
            .prepare(
              `SELECT
                 SUM(CASE WHEN state='in_flight' THEN 1 ELSE 0 END) AS in_flight,
                 SUM(CASE WHEN state='acked' THEN 1 ELSE 0 END) AS acked
               FROM deliveries WHERE subscription_id = ?`,
            )
            .get(s.id) as { in_flight: number | null; acked: number | null };
          const inFlight = agg.in_flight ?? 0;
          const acked = agg.acked ?? 0;
          return {
            name: s.name,
            pending: inFlight,
            inFlight,
            acked,
          } satisfies SubscriptionStat;
        });
      const totalMessages = (
        this.db.prepare('SELECT COUNT(*) AS c FROM messages').get() as { c: number }
      ).c;
      const totalDeliveries = (
        this.db.prepare('SELECT COUNT(*) AS c FROM deliveries').get() as {
          c: number;
        }
      ).c;
      return { streams, subscriptions, totalMessages, totalDeliveries };
    });
  }

  // ================================================================ 内部辅助

  private validatePrereqs(prereqs: PrereqRef[]): void {
    const seen = new Set<string>();
    for (const p of prereqs) {
      if (!p || typeof p.stream !== 'string' || !p.stream) {
        throw new BrokerError('INVALID_PREREQ', '前置引用的 stream 非法');
      }
      if (!Number.isInteger(p.seq) || p.seq < 1) {
        throw new BrokerError('INVALID_PREREQ', `前置 ${p.stream} 的 seq 非法`);
      }
      const key = `${p.stream}#${p.seq}`;
      if (seen.has(key)) {
        throw new BrokerError('DUPLICATE_PREREQ', `前置 ${key} 重复声明`);
      }
      seen.add(key);
    }
  }

  private getStreamByName(name: string): StreamRow | undefined {
    return this.db
      .prepare('SELECT * FROM streams WHERE name = ?')
      .get(name) as StreamRow | undefined;
  }

  private getStreamName(id: number): string {
    const row = this.db.prepare('SELECT name FROM streams WHERE id = ?').get(id) as
      | { name: string }
      | undefined;
    if (!row) throw new BrokerError('INTERNAL', `stream ${id} 缺失`);
    return row.name;
  }

  private getSubscriptionName(id: number): string {
    const row = this.db
      .prepare('SELECT name FROM subscriptions WHERE id = ?')
      .get(id) as { name: string } | undefined;
    if (!row) throw new BrokerError('INTERNAL', `subscription ${id} 缺失`);
    return row.name;
  }

  private ensureSubscriptionRow(name: string): number {
    const existing = this.db
      .prepare('SELECT id FROM subscriptions WHERE name = ?')
      .get(name) as { id: number } | undefined;
    if (existing) return existing.id;
    const res = this.db
      .prepare('INSERT INTO subscriptions(name) VALUES(?)')
      .run(name);
    return Number(res.lastInsertRowid);
  }

  private findMessage(streamName: string, seq: number): MessageRow | undefined {
    return this.db
      .prepare(
        `SELECT m.* FROM messages m
         JOIN streams s ON s.id = m.stream_id
         WHERE s.name = ? AND m.seq = ?`,
      )
      .get(streamName, seq) as MessageRow | undefined;
  }

  private getDelivery(subId: number, messageId: number): DeliveryRow | undefined {
    return this.db
      .prepare(
        'SELECT * FROM deliveries WHERE subscription_id = ? AND message_id = ?',
      )
      .get(subId, messageId) as DeliveryRow | undefined;
  }

  /**
   * 该订阅在某条流上的“队首”——尚未确认的最小 seq 消息。
   * 只排除已确认（存在 acked 交付）的消息；仍在 in_flight 的消息也算队首，
   * 这样断线/崩溃后再次 fetch 时可以重领。
   */
  private headMessageFor(subId: number, streamId: number): MessageRow | undefined {
    return this.db
      .prepare(
        `SELECT m.* FROM messages m
         WHERE m.stream_id = ?
           AND NOT EXISTS (
             SELECT 1 FROM deliveries d
             WHERE d.message_id = m.id AND d.subscription_id = ?
               AND d.state = 'acked'
           )
         ORDER BY m.seq ASC
         LIMIT 1`,
      )
      .get(streamId, subId) as MessageRow | undefined;
  }

  /**
   * 计算一条消息的前置视图（客观状态，与具体订阅无关）：
   *  - committed：目标消息仍在保留范围内
   *  - missing：目标已被清理（前置引用本身仍保留，但目标消息已不存在）
   */
  private prereqViewsFor(msg: MessageRow): PrereqView[] {
    const refs = this.db
      .prepare(
        'SELECT target_stream, target_seq, position FROM prerequisites WHERE message_id = ? ORDER BY position',
      )
      .all(msg.id) as { target_stream: string; target_seq: number; position: number }[];
    return refs.map((r) => {
      const target = this.findMessage(r.target_stream, r.target_seq);
      return {
        stream: r.target_stream,
        seq: r.target_seq,
        state: target ? 'committed' : 'missing',
      };
    });
  }

  /**
   * 前置是否已被该订阅确认。
   * 只有“仍在保留范围内 + 该订阅存在 acked 的 deliverable 交付”才算确认。
   * 不可交付结果的确认不会推进水位，因此这里天然返回 false。
   */
  private isPrereqAcked(subId: number, p: PrereqView): boolean {
    const target = this.findMessage(p.stream, p.seq);
    if (!target) return false;
    const row = this.db
      .prepare(
        `SELECT 1 FROM deliveries d
         WHERE d.subscription_id = ? AND d.message_id = ?
           AND d.state = 'acked' AND d.kind = 'deliverable'`,
      )
      .get(subId, target.id);
    return row !== undefined;
  }

  private advanceProgress(subId: number, streamId: number, seq: number): void {
    this.db
      .prepare(
        `INSERT INTO subscription_progress(subscription_id, stream_id, acked_seq)
         VALUES(?, ?, ?)
         ON CONFLICT(subscription_id, stream_id)
         DO UPDATE SET acked_seq = MAX(acked_seq, excluded.acked_seq)`,
      )
      .run(subId, streamId, seq);
  }

  private insertDelivery(
    subId: number,
    msg: MessageRow,
    kind: 'deliverable' | 'undeliverable',
    statusCode: string | null,
    reason: string | null,
  ): DeliveryRow {
    const res = this.db
      .prepare(
        `INSERT INTO deliveries(subscription_id, message_id, kind, status_code, reason, state)
         VALUES(?, ?, ?, ?, ?, 'in_flight')`,
      )
      .run(subId, msg.id, kind, statusCode, reason);
    return this.db
      .prepare('SELECT * FROM deliveries WHERE id = ?')
      .get(Number(res.lastInsertRowid)) as DeliveryRow;
  }

  private toDeliveryResult(
    subscription: string,
    d: DeliveryRow,
    msg: MessageRow,
    redelivery: boolean,
  ): DeliveryResult {
    const streamRow = this.db
      .prepare('SELECT * FROM streams WHERE id = ?')
      .get(msg.stream_id) as StreamRow;
    const prerequisites = this.prereqViewsFor(msg);
    return {
      deliveryId: d.id,
      subscription,
      kind: d.kind,
      ...(d.status_code ? { statusCode: d.status_code } : {}),
      ...(d.reason ? { reason: d.reason } : {}),
      stream: streamRow.name,
      seq: msg.seq,
      messageId: msg.id,
      payload: JSON.parse(msg.payload),
      prerequisites,
      redelivery,
      satisfiesPrerequisites: d.kind === 'deliverable',
    };
  }

  /**
   * 保留裁剪：流内只留最近 retention 条。
   * 被删消息的 prerequisites / deliveries 通过外键级联一并删除；
   * subscription_progress 水位保留，作为“清理前已确认到哪”的持久记忆。
   */
  private enforceRetention(streamId: number): void {
    const s = this.db
      .prepare('SELECT retention FROM streams WHERE id = ?')
      .get(streamId) as { retention: number };
    this.db
      .prepare(
        `DELETE FROM messages
         WHERE stream_id = ?
           AND id IN (
             SELECT id FROM messages
             WHERE stream_id = ?
             ORDER BY seq DESC
             LIMIT -1 OFFSET ?
           )`,
      )
      .run(streamId, streamId, s.retention);
  }

  private streamStat(s: StreamRow): StreamStat {
    const agg = this.db
      .prepare(
        'SELECT COUNT(*) AS c, MIN(seq) AS min_seq, MAX(seq) AS max_seq FROM messages WHERE stream_id = ?',
      )
      .get(s.id) as { c: number; min_seq: number | null; max_seq: number | null };
    return {
      name: s.name,
      retention: s.retention,
      retainedMessages: agg.c,
      minSeq: agg.min_seq,
      maxSeq: agg.max_seq,
    };
  }
}
