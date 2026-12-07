// 公共数据结构与错误类型

export class BrokerError extends Error {
  constructor(
    public readonly code: string,
    message: string,
    public readonly httpStatus = 400,
  ) {
    super(message);
    this.name = 'BrokerError';
  }
}

export interface PrereqRef {
  stream: string;
  seq: number;
}

export interface PublishInput {
  stream: string;
  payload: unknown;
  prerequisites?: PrereqRef[];
}

export interface PublishedMessage {
  id: number;
  stream: string;
  seq: number;
  payload: unknown;
  prerequisites: PrereqRef[];
  retainedInStream: number;
}

export interface PrereqView extends PrereqRef {
  /** committed = 仍在保留范围内；missing = 已被清理，无法补齐 */
  state: 'committed' | 'missing';
}

export type DeliveryKind = 'deliverable' | 'undeliverable';

export interface DeliveryResult {
  deliveryId: number;
  subscription: string;
  kind: DeliveryKind;
  /** 仅 undeliverable 存在：代理定义的不可交付状态码（非 HTTP 状态） */
  statusCode?: string;
  reason?: string;
  stream: string;
  seq: number;
  messageId: number;
  payload: unknown;
  prerequisites: PrereqView[];
  /** 此前已领取但未确认，本次为重领 */
  redelivery: boolean;
  /** 确认该结果是否能满足其它消息的前置条件（不可交付结果恒为 false） */
  satisfiesPrerequisites: boolean;
}

export interface AckResult {
  deliveryId: number;
  acknowledged: true;
  kind: DeliveryKind;
  stream: string;
  seq: number;
  /** 不可交付结果的确认不会满足任何其它消息的前置 */
  satisfiesPrerequisites: boolean;
}

export interface StreamStat {
  name: string;
  retention: number;
  retainedMessages: number;
  minSeq: number | null;
  maxSeq: number | null;
}

export interface SubscriptionStat {
  name: string;
  pending: number;
  inFlight: number;
  acked: number;
}

export interface BrokerStats {
  streams: StreamStat[];
  subscriptions: SubscriptionStat[];
  totalMessages: number;
  totalDeliveries: number;
}
