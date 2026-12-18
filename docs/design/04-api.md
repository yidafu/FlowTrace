# 04 API 设计

> 上游：[02-协议与编码](02-protocol.md)、[03-存储](03-storage.md)｜ 落地位置：flowtrace-upload / flowtrace-query / realtime(并入 query) / flowtrace-admin

## 1. 通用约定

| 项 | 约定 |
|---|---|
| Base path | `/v1`（破坏性变更升 `/v2`，`/v1` 至少保留 2 个大版本周期） |
| 鉴权 | **前置网关负责**：验证 `Authorization: Bearer <JWT>`（RS256，claims `sub`/`did`/`scope`，`exp ≤ 24h`）、校验 scope、剥离客户端同名头后注入 `X-User-Id`（= `sub`，字符串）/ `X-Device-Id`（= `did`）。后端服务不解析 JWT、不缓存 JWKS，只信任来自网关的这两个头 |
| 安全前提 | 网关必须覆盖客户端自带的 `X-User-Id` / `X-Device-Id`；后端端口不对公网暴露（NetworkPolicy/安全组，见 07 §2）。否则身份可伪造 |
| 内容类型 | 上报：`application/x-protobuf`（二进制）或 `application/json`（proto JSON 映射）；其余 `application/json; charset=utf-8` |
| 传输压缩 | `Content-Encoding: gzip` **可选**：有头则解压（解压后 ≤2MB），无头按明文处理。SDK 默认仍用 gzip（05 §6），服务端不强制 |
| 时间参数 | 查询参数 ISO-8601 UTC（`2026-11-17T00:00:00Z`）；`end` **独占**；响应时间戳一律 epoch 毫秒 |
| 分页 | 游标式：响应 `nextCursor`（base64url，不透明），请求传回 `cursor`；默认 `limit=1000`（各接口上限见下） |
| 请求追踪 | 服务端回 `X-FlowTrace-Trace-Id`（W3C traceparent 派生），信封 `traceId` 携带同值 |
| 幂等 | `POST /v1/traces/batch` 幂等（batchId）；`DELETE` 作业幂等（重复触发返回进行中/已完成作业）；其余 GET 天然幂等 |
| 响应信封 | 所有响应（含 2xx）统一为 `{code, message, data, traceId, retryAfterSec?, details?}`；`code=OK` 表示成功，业务 DTO 在 `data` |

### 1.4 统一响应信封

成功：

```json
{
  "code": "OK",
  "message": "ok",
  "data": { "...": "业务 DTO" },
  "traceId": "00-4bf9...-01"
}
```

失败：

```json
{
  "code": "RATE_LIMITED",
  "message": "设备批次数超限",
  "data": null,
  "traceId": "00-4bf9...-01",
  "retryAfterSec": 60,
  "details": { "nextUploadIntervalSec": 300 }
}
```

`retryAfterSec` / `details` **始终出现**，不适用时值为 `null`（`data` 在失败路径同样恒为 `null`）；HTTP 状态码与响应头（如 `Retry-After`、`X-FlowTrace-Degraded`）照常保留。下文示例中除显式给出完整信封外，JSON 块均指 `data` 字段内容。

错误码全集：`UNAUTHORIZED`、`FORBIDDEN`（含身份头与 body 不一致）、`DEVICE_DISABLED`、`INVALID_GZIP`（带 gzip 头但解压失败）、`INVALID_PROTOBUF`、`INVALID_SCHEMA_VERSION`、`TS_OUT_OF_WINDOW`、`INVALID_COORD`、`TS_NOT_SORTED`、`PROTOCOL_ERROR`、`PAYLOAD_TOO_LARGE`、`RATE_LIMITED`、`NOT_FOUND`、`VALIDATION_ERROR`、`CONFLICT`、`INTERNAL`。

错误响应同时落服务端日志：4xx 打 WARN、5xx 打 ERROR，附带**入参（请求体）与出参（响应体）**及根因，按 `traceId` 关联；载荷中坐标一律脱敏（07 §5.1），故排障看到的是「哪一批、多少点、哪个错误码」，不是点位。

### 1.5 权限矩阵

scope 由网关校验后放行；服务端只做身份头与 body 的一致性比对（防串号，非鉴权）。

| 接口组 | 网关 scope 要求 | 服务端一致性校验 |
|---|---|---|
| `POST /v1/traces/batch` | `trace:write` | `X-Device-Id` == body `device_id`；`X-User-Id` == body `user_id` |
| 查询组（`/v1/traces*`、`/v1/users/{id}/location`） | `trace:read` | `X-User-Id` == path/query `userId`；服务身份需网关放行 `trace:read:any` |
| 在线用户清单（`GET /v1/users/online`） | `trace:admin` | 无逐人一致性校验（跨用户枚举）；网关须对该路径单独放行，`trace:read` 不得访问 |
| `DELETE /v1/users/{id}/traces` | `trace:admin` | — |
| `/v1/admin/*` | `trace:admin` | — |

## 2. 上报

### `POST /v1/traces/batch`

请求（ Protobuf 定义见 02 §3，此处只列 HTTP 层）：

| 头 | 值 |
|---|---|
| `Authorization` | `Bearer <JWT>`（客户端 → 网关，网关验证后不透传给后端） |
| `X-User-Id` | 网关注入，= JWT `sub`（字符串）；后端不信任客户端自带同名头 |
| `X-Device-Id` | 网关注入，= JWT `did`；后端不信任客户端自带同名头 |
| `Content-Type` | `application/x-protobuf` 或 `application/json`（proto JSON 映射） |
| `Content-Encoding` | `gzip`（可选；有头才解压，解压后 ≤2MB；无头按明文处理） |
| `Content-Length` | ≤ 256KB（网关层） |

服务端处理链（细节见 06 §2.2）：身份头一致性校验 → 设备状态 → 解压/解码 → 字段校验 → 限流 → 批内折叠 → 幂等 → Kafka → 异步写 `trace_batch` → 响应。

**200 响应**：

```json
{
  "batchId": "018f3a2e-...",
  "accepted": 50,
  "deduplicated": false,
  "nextUploadIntervalSec": 30,
  "serverTsMs": 1763376000000
}
```

- `deduplicated=true`：batchId 命中幂等（未重写 Kafka），SDK 按成功处理。
- `accepted`：进入 Kafka 的点数（批内折叠的完全重复点不计）。
- 422 = 确定性失败（编码/校验错误），SDK **不重试**，整批丢弃并计指标（02 §9）；信封顶层 `details.rejectedPoints: [{idx, reason}]` 尽力给出。
- 429：`Retry-After` 头 + 信封顶层 `retryAfterSec` / `details.nextUploadIntervalSec=300`。

### 2.3 动态调速算法（`nextUploadIntervalSec`）

服务端无状态计算（输入为 Redis 限流计数，不引入新存储）：

```text
if cfg:upint:{deviceId} 存在        -> 返回该值（运维覆盖，07 配置项 UPLOAD_INTERVAL_OVERRIDE）【未实现：admin 侧暂无写入方】
p = rl:pc:{deviceId} 当前分钟点数（扣减本批后口径，限流计数时顺带返回）
base = 30
if  p >= 0.9 * pointsPerMinLimit    -> 120      # interval-veryhigh-sec；默认 6000 点/分钟 -> p >= 5400【已实现】
elif p >= 0.7 * pointsPerMinLimit   -> 60       # interval-high-sec【已实现】
if 本次触发限流 (429)               -> 300      # interval-limited-sec【已实现】
clamp [10, 300]
```

**实现状态（2026-11-28）**：占比降速三档（base/60/120）与 429 档已实现；`cfg:upint` 运维覆盖档未实现（admin 无写入方），接入后响应字段不变。

SDK 侧同样钳制 `[10, 300]` 并在每次 200 响应后更新本地值（05 §6.2）。

## 3. 查询组（flowtrace-query）

### `GET /v1/traces` — 轨迹点查询（默认简化）

参数：`userId`(必填)、`start`/`end`(必填，跨度 ≤ 7 天)、`simplify=true`(默认；`false` 返回原始点)、`zoom`(0..21，默认 15，简化 LUT 见 06 §5.3)、`maxPoints`(默认 2000，简化后仍超则等距抽取)、`format=geojson|compact`(默认 `geojson`)、`limit`(默认 2000，≤5000)、`cursor`。

响应（geojson）：

```json
{
  "userId": "u-10001",
  "start": "2026-11-17T00:00:00Z", "end": "2026-11-18T00:00:00Z",
  "simplify": true, "zoom": 15, "format": "geojson",
  "geometry": { "type": "LineString", "coordinates": [[116.1234567, 39.1234567], ...] },
  "timestampsMs": [1763376000000, ...],
  "returnedPoints": 1820, "originalPoints": 2000,
  "nextCursor": "bGltaXQ9MjAwMCZ0cz0xNzY...", "hasMore": true
}
```

- `compact` 格式：`"points": [[tsMs, latE7, lngE7], ...]`（整数三元组，客户端按 `/1e7` 还原；省流量场景推荐）。
- `simplify=false` 时忽略 `zoom/maxPoints`，返回原始点（仍受 `limit` 分页约束）。
- `returnedPoints`/`originalPoints` 均为**单页口径**（简化前后各本页的点数；`originalPoints` 单页上限 `limit+1`——回放端点的是整窗口径，两者不可混读）。
- 游标内嵌签发时的 `userId`：解码后与请求 `userId` 不一致返回 400 `VALIDATION_ERROR`（跨用户复用的游标会静默缺数据）。
- 坐标输出十进制度 double，精度由量化决定（≤7 位小数语义）。

### `GET /v1/trace-segments` — 轨迹段/停留点

参数：`userId`(必填)、`start`/`end`(必填，跨度 ≤ 31 天)、`kind=move|stay|all`(默认 all)、`sessionId`/`taskId`(可选过滤)、`format=wkt|geojson`(默认 wkt)、`limit`(默认 500)、`cursor`。

```json
{
  "segments": [
    {
      "segmentId": "9af0...", "kind": "MOVE", "moveMode": "WALK",
      "startTsMs": 1763376000000, "endTsMs": 1763379600000, "durationSec": 3600,
      "pointCount": 612, "distanceM": 4213.5,
      "geometry": "LINESTRING(116.1234567 39.1234567, ...)",
      "bbox": { "minLat": 39.12, "minLng": 116.12, "maxLat": 39.13, "maxLng": 116.14 },
      "status": "FINALIZED"
    },
    {
      "segmentId": "5c31...", "kind": "STAY",
      "startTsMs": 1763379600000, "endTsMs": 1763381400000, "durationSec": 1800,
      "pointCount": 4, "distanceM": 0,
      "geometry": "POINT(116.125 39.125)", "stayLat": 39.125, "stayLng": 116.125
    }
  ],
  "nextCursor": null
}
```

### `GET /v1/traces/playback` — 回放（按缩放级别取点）

参数：`userId`、`start`/`end`（跨度 ≤ 24h）、`zoom`（默认 15）、`maxPoints`（默认 500）。等价于 `GET /v1/traces` 的简化管道 + 回放专用 LUT（06 §5.4），返回 `compact` 数组 + 每点 `speed/bearing` 可选字段（`withAttrs=true`）。

### `GET /v1/traces/distance` — 里程

参数：`userId`、`start`/`end`（跨度 ≤ 31 天）、`byMode=true`(默认)。

```json
{ "totalM": 18342.7, "byMode": { "WALK": 4213.5, "VEHICLE": 14129.2 }, "source": "segments" }
```

口径：段表求和（`kind=MOVE`）；目标范围内存在 `status=OPEN` 或缺失段（如早期数据）时回退为该范围原始点逐段 haversine 计算，`source="points"`，响应头 `X-FlowTrace-Degraded: true`。

### `GET /v1/users/{userId}/location` — 最新位置（Redis）

```json
{
  "userId": "u-10001", "deviceId": "dev-abc", "tsMs": 1763375999123,
  "lat": 39.1234567, "lng": 116.1234567,
  "accuracyCm": 800, "speedMps": 1.3, "bearingDeg": 45,
  "updatedAtMs": 1763375999900, "stale": false
}
```

`stale = updatedAt 距服务端当前时间 > 5min`（`STALE_MS=300000`）。无数据 → 404 `NOT_FOUND`。

### `GET /v1/users/online` — 在线用户清单（Redis）

> scope=`trace:admin`（跨用户枚举，见 §1.5）。面向调度台/管理后台的总览，非巡检业务接口。服务端最近一次收到该用户上报点的写入时刻 `lastSeenMs` 落在 `[now - onlineWindowMs, now]` 即判定为在线。

参数：`limit`（默认 100，≤1000）、`cursor`（不透明游标）、`includeLocation`（默认 `false`；`true` 时每项附 `position`，坐标为整数 ×1e7）。不接收 `userId`/`start`/`end`。

```json
{
  "users": [
    { "userId": "u-10001", "deviceId": "dev-abc", "lastSeenMs": 1763375999900 },
    { "userId": "u-10002", "deviceId": "dev-xyz", "lastSeenMs": 1763375950000,
      "position": { "tsMs": 1763375949123, "latE7": 391234567, "lngE7": 1161234567,
                    "accuracyCm": 800, "speedMps": 1.3, "bearingDeg": 45 } }
  ],
  "totalOnline": 18432,
  "onlineWindowMs": 600000,
  "serverTsMs": 1763376000000,
  "nextCursor": "eyJ0IjoxNzYz...",
  "hasMore": true
}
```

- `onlineWindowMs` 默认 `600000`（10min），由 `flowtrace.query.online-window-ms` 配置；须大于端侧静止降频间隔（5min），否则静止设备被误判离线。
- 该窗口与 `/location` 的 `STALE_MS=5min` **相互独立**：用户可能出现在清单里，但其 `/location` 返回 `stale=true`。客户端按 `lastSeenMs` 判断新鲜度，勿混用两个阈值。
- 排序：`lastSeenMs` 降序；同毫秒按 `userId` 字符串倒序（与 Redis 有序集合同分成员排序一致）。
- `totalOnline` 为窗口内总数，不受分页影响；`nextCursor=null` 表示末页；空清单返回 200 + 空数组，不返回 404。
- `position` 仅 `includeLocation=true` 时出现；默认关闭以控制响应体与隐私暴露面。
- 实时视图：分页边界随上报/淘汰变化，不保证跨页快照一致；按「当前总览」使用，不做精确分页报表。
- 错误：400 `VALIDATION_ERROR`（`limit` 越界/游标非法）、401/403（scope 不足）、500 `INTERNAL`。

## 4. 删除与作业

### `DELETE /v1/users/{userId}/traces`

参数：`start`/`end`（可选，缺省向回删除 365 天——与归档保留窗口对齐，Parquet 冷数据腿接入前不做真全量；跨度 ≤400 天）。→ `202 {"jobId": "j-...", "status": "QUEUED"}`。执行内容与覆盖矩阵见 03 §10；重复触发幂等（同用户存在运行中作业则返回该 jobId；启动期恢复会把中断作业置 FAILED，不会误复用死作业）。

### `GET /v1/jobs/{jobId}`

```json
{
  "jobId": "j-...", "type": "USER_TRACES_DELETE", "status": "RUNNING",
  "progress": { "totalDays": 30, "doneDays": 12, "deletedPoints": 1284503 },
  "createdAtMs": 1763376000000, "updatedAtMs": 1763376300000, "error": null
}
```

- `progress` 以**天**为粒度（删除作业逐天块执行，03 §10）；`deletedPoints` 为累计值。
- `updatedAtMs` 即最近一次进度/状态写入时刻（末次更新的权威来源，不设独立 finishedAtMs——终态后 `updatedAtMs` 不再变化）。
- status：`QUEUED / RUNNING / DONE / FAILED(可重跑)`。type 还包括 `REPROCESS`、`ARCHIVE_RUN`。进程重启中断的 QUEUED/RUNNING 作业在启动期置 FAILED（error 带「进程重启中断，可重跑」）。

## 5. 管理组（flowtrace-admin，scope=`trace:admin`）

| 接口 | 说明 |
|---|---|
| `POST /v1/admin/devices` | 预注册设备 `{deviceId, userId, platform}`（可选流程；未注册设备首次合法上报自动注册为 ACTIVE） |
| `GET /v1/admin/devices?userId=&status=&cursor=` | 设备列表 |
| `PATCH /v1/admin/devices/{deviceId}` | `{status}`：`SUSPENDED`/`DISABLED` 后 upload 拒收（设备状态缓存 TTL 60s，见 06 §3.2）；恢复 `ACTIVE` |
| `GET /v1/admin/retention-policies` / `PUT`（同 body） | 查询/更新保留策略（scope=GLOBAL 或 USER 覆盖，结构见 03 §5） |
| `POST /v1/admin/reprocess` | `{type: "user-day", userId, day}` 或 `{type: "dlq", batchIds: [...]}`：**同步执行**，返回 200 + 终态结果（status/jobId/replayed；dlq 重放逐条 send 确认，batchIds 上限 500，语义见 06 §4.6/§8） |
| `GET /v1/admin/dlq/batches?cursor=&reason=` | 死信批列表（batchId、device、错误、时间） |
| `GET /v1/admin/audit?actor=&action=&start=&end=&cursor=` | 审计查询 |

## 6. 一致性与边界语义（对业务方承诺）

| 场景 | 行为 |
|---|---|
| 点可查延迟 | 上报成功后 ≤ 1min（正常网络）；最新位置走 `/location`，秒级 |
| 在线清单与 `/location` | 在线窗口（默认 10min）与 stale 阈值（5min）独立：清单用户可能 `stale=true` |
| 实时与历史一致性 | `GET /v1/traces` 可能暂缺最后 ≤1min 的点；回放请结合 `/location` 补最新点 |
| 段与点不一致窗口 | 段由异步管道产出：点的 `status=OPEN` 段边界可能随后续点变化（05/06 水位机制），`FINALIZED` 段不再变化 |
| 删除期间查询 | 删除作业进行中数据逐步消失，不保证原子；作业完成后 7 天内 Parquet 副本清理完成 |
| 补传历史数据 | 入库后立即可查（点）；段按 `dirty_day` 重算后更新（分钟级延迟） |
