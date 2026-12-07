# map-broker —— 单机持久化消息代理

面向"底图 / 图层分进程发布版本、多台离线工作站订阅后本地组装地图"的场景，用
**TypeScript + Node.js + SQLite** 从零实现的单机消息代理。零运行时第三方依赖，
存储只用 Node 22 内置的 `node:sqlite`，HTTP 用内置 `node:http`。

## 它解决什么问题

- 多个生产者**并发发布**，同一条流严格按**成功提交的顺序**交付。
- 每条流可单独配置**保留条数**，只留最近 N 条，存储量与累计发布量无关。
- 发布时可声明多条**前置消息，允许跨流引用**；前置必须已提交且仍在保留范围内。
- 各**订阅独立推进**：只有该订阅确认了一条消息的全部前置，才能领取它。
- 队首在等前置时，本流后续消息一起等，**其它流照常交付**。
- 前置已被清理、无法补齐时，按流内顺序下发一个**可确认的不可交付结果**；
  确认后本流可继续，但该确认**不能满足**任何其它消息的前置。
- 工作站断线或代理崩溃重启后，**同名订阅从持久化进度接续**；未确认且仍可领取
  的结果可以**重领**。

## 环境要求

- Node.js **>= 22.5**（用到内置 `node:sqlite`；本项目在 22.23 上开发验证）
- 无需任何数据库服务、无需原生编译。依赖安装只装 TypeScript 类型与编译器。

## 一分钟上手

```bash
npm install        # 仅安装 typescript / @types/node（依赖安装时间另计）

npm test           # 一条命令：编译 + 跑全部 16 个测试，约 0.3 秒（远低于 80 秒）

npm run seed       # 生成自带本地测试数据到 ./data/demo.sqlite（幂等，每次重建）
npm start          # 启动服务，默认 http://127.0.0.1:8080，数据文件 ./data/broker.sqlite
```

指定数据文件与端口：

```bash
node --no-warnings dist/src/main.js --db ./data/demo.sqlite --port 18080
# 或用环境变量：BROKER_DB=./data/demo.sqlite BROKER_PORT=18080 npm start
# 启动时顺手写测试数据：加 --seed（BROKER_SEED=1）
node --no-warnings dist/src/main.js --help
```

## HTTP 接口

所有请求 / 响应均为 JSON。错误响应形如
`{"error":"<错误码>","message":"<可读说明>"}`，并带合适的 HTTP 状态码。

### 1. `GET /health`
健康检查。返回 `{"status":"ok","service":"map-broker"}`。

### 2. `POST /streets` —— 创建 / 更新流与保留条数
```json
{ "name": "base-map", "retention": 3 }
```
同名流重复调用即更新 retention，并立即按新值裁剪。`retention` 必须是 >= 1 的整数。

### 3. `GET /streets` —— 查看所有流及保留状态
返回每条流的 `retention`、当前保留条数、最小 / 最大 seq。

### 4. `POST /publish` —— 发布消息
```json
{
  "stream": "layer-road",
  "payload": { "version": "v2", "segments": 540 },
  "prerequisites": [
    { "stream": "base-map", "seq": 3 }
  ]
}
```
- `prerequisites` 可省略或为空数组；可跨流引用，不可重复。
- 每条前置必须**已提交且仍在保留范围内**，否则返回
  `PREREQ_NOT_RETAINED`(409) / `PREREQ_NOT_COMMITTED`(409)，本次发布整体失败、不留痕迹。
- 成功返回分配到的流内 `seq`、入库后的前置列表与当前流内保留条数。

### 5. `POST /subscriptions` —— 登记订阅
```json
{ "name": "station-A" }
```
同名订阅即同一份持久化进度。登记是幂等的；`/fetch`、`/ack` 遇到新名字也会自动登记。

### 6. `POST /fetch` —— 领取结果
```json
{ "subscription": "station-A", "maxMessages": 10 }
```
按流逐条考察**队首**，返回 0..maxMessages 条结果。两种 `kind`：

- `deliverable`：全部前置已被本订阅确认（且仍在保留范围内），可处理。
- `undeliverable`：存在已被清理、无法补齐的前置。带
  `statusCode:"PRECONDITION_LOST"`、可读 `reason`，以及 `prerequisites` 中
  `state:"missing"` 的条目。

每条结果含 `deliveryId`（确认时用）、`redelivery`（是否重领）、
`satisfiesPrerequisites`（不可交付结果恒为 `false`）。

队首前置尚在但未确认时，该流本次跳过（本流后续消息也等），其它流不受影响。
已领取未确认（`in_flight`）的结果再次 fetch 会以 `redelivery:true` 重领，
`deliveryId` 不变、`attempt` 递增。

### 7. `POST /ack` —— 确认一条结果
```json
{ "subscription": "station-A", "deliveryId": 12 }
```
- 仅对**该订阅自己、已领取且对应消息仍在保留范围内**的结果生效。
- `deliverable` 的确认会推进该订阅在该流上的水位，从而满足后续消息的前置。
- `undeliverable` 的确认只让本流队首继续推进，**不推进水位**，因此不能满足任何前置。
- 跨订阅确认、消息已被裁剪、不存在的交付号 → `DELIVERY_NOT_FOUND`(404)；
  重复确认 → `ALREADY_ACKNOWLEDGED`(409)。

### 8. `GET /stats` —— 存储与订阅统计
返回各流保留情况、各订阅的在途 / 已确认计数，以及消息与交付总数。

## 端到端调用示例

```bash
B=http://127.0.0.1:8080
curl -s -X POST $B/streets      -H 'content-type: application/json' -d '{"name":"base-map","retention":3}'
curl -s -X POST $B/streets      -H 'content-type: application/json' -d '{"name":"layer-road","retention":2}'
curl -s -X POST $B/publish      -H 'content-type: application/json' -d '{"stream":"base-map","payload":{"v":1}}'
curl -s -X POST $B/publish      -H 'content-type: application/json' \
  -d '{"stream":"layer-road","payload":{"v":1},"prerequisites":[{"stream":"base-map","seq":1}]}'
curl -s -X POST $B/subscriptions -H 'content-type: application/json' -d '{"name":"station-A"}'
curl -s -X POST $B/fetch        -H 'content-type: application/json' -d '{"subscription":"station-A"}'
# 前置 base-map#1 未确认前，layer-road#1 不会被交付；先领到 base-map#1，确认后再 fetch 才开门
```

## 数据模型（SQLite）

| 表 | 作用 | 裁剪行为 |
| --- | --- | --- |
| `streams` | 流、保留条数、单调 `seq_counter` | 常驻 |
| `messages` | 流内消息，`(stream_id, seq)` 唯一 | 只留最近 retention 条 |
| `prerequisites` | 前置引用（可跨流） | **跟随"声明它的消息"级联删除，不随目标消息删除**——目标被清理后引用保留，用于判定不可交付 |
| `subscriptions` | 订阅登记 | 常驻 |
| `subscription_progress` | 每订阅每流的确认水位 | 消息删了水位仍保留，重启 / 清理后仍能判断前置是否已确认 |
| `deliveries` | 每订阅每消息至多一条结果（in_flight / acked） | 随消息级联删除 |

关键设计点：

1. **写串行化**：`node:sqlite` 是同步驱动，所有写操作经一个 Promise 互斥链串行，
   配合 `BEGIN IMMEDIATE` 事务，保证并发发布时同流 seq 无空洞、无重复、按提交顺序。
2. **保留即裁剪**：发布在同一事务内裁剪，成功后存储量立即只受 retention 约束。
3. **前置生命周期**：引用挂在声明者上而非目标上，所以"目标已丢失"可被识别，
   进而生成不可交付结果；而引用总数仍只由保留消息决定，保持有界。
4. **崩溃安全**：WAL 日志 + 同步落盘，全部进度在一个 SQLite 文件里，重启即恢复；
   未确认结果靠持久化的 `in_flight` 状态实现重领。
5. **存储有界**：清理后行数只受 `当前保留消息数 + 这些消息的前置数 + 订阅数`
   约束，与累计发布量无关（测试 13/14 用 500 次发布验证）。

## 目录结构

```
map-broker/
├── package.json          # 脚本与引擎要求
├── tsconfig.json
├── src/
│   ├── types.ts          # 数据结构与错误码
│   ├── db.ts             # 打开 SQLite、建表、PRAGMA
│   ├── broker.ts         # 核心：发布/保留/前置/领取/不可交付/确认/统计
│   ├── http.ts           # 内置 http 的路由与 JSON 协议
│   ├── main.ts           # 服务入口与 CLI 参数
│   └── seed.ts           # 自带本地测试数据（也可独立运行）
└── test/
    ├── harness.ts        # 零依赖测试框架
    └── run-tests.ts      # 16 个测试，覆盖全部需求点含崩溃重启与存储有界
```

## 自带测试覆盖（`npm test`）

发布顺序与保留、并发发布无空洞、前置校验、前置门控与队首阻塞、多订阅独立、
不可交付结果、不可交付确认不满足前置、确认边界、重复确认、**崩溃重启接续与重领**、
**海量发布下存储有界**、前置引用有界、HTTP 端到端、结构化错误码。
