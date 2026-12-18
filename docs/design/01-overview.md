# 01 总体设计

> 上游：[AGENTS.md](../../AGENTS.md)（硬性约束）｜ 本文档目录：[README.md](README.md)

## 1. 系统概述

FlowTrace 是轨迹采集与回溯平台：App 端（React Native SDK）采集定位点 → SQLite 本地队列缓存 → 双通道批量压缩上报（Protobuf + Delta + GZIP）→ flowtrace-upload 接入 → Kafka → flowtrace-processor 异步处理 → PostgreSQL / Redis / 对象存储 → flowtrace-query 查询与回放。为巡检等业务提供轨迹佐证，**不承担巡检业务逻辑**。

技术基线（已由仓库构建骨架确定，设计文档全部以此为前提）：

| 项 | 基线 |
|---|---|
| 后端语言/运行时 | Kotlin 2.3.21，Java 21 toolchain，虚拟线程（`spring.threads.virtual.enabled=true`） |
| 应用框架 | Spring Boot 4.1.2，`spring-boot-starter-webmvc` + `starter-validation`（Jackson 3 / tools.jackson） |
| ORM / DB | Exposed 1.0.0-beta-4（含 exposed-migration）+ PostgreSQL 16（普通表，无 PostGIS）；DDL 变更由 Exposed migration 管理（表定义为唯一事实源，决策 D16） |
| 消息 | Kafka 3.x + spring-kafka（`shared/messaging` 模块封装） |
| 缓存 / 最新位置 | Redis 7（Lettuce，`storage-redis` 模块封装） |
| 空间计算 | JTS 1.20（应用层抽稀/拓扑）+ 自研 GeoMath（haversine 里程/方位，见决策 D7） |
| SDK | React Native 标准库工程（create-react-native-library / bob + codegen，turbo-module），TypeScript 源码 + Android(Kotlin/Room) + iOS(Objective-C/sqlite3) |

## 2. 目标指标（验收口径）

| 指标 | 目标 | 测量点 |
|---|---|---|
| 有网上报成功率 | > 99%（滚动日） | SDK 上报计数（成功批 / 尝试批）与服务端 `trace_batch` 对账 |
| 实时通道最新点端到端 | ≤ 30s（网络正常） | 点 `ts` → Redis `rt:pos` 写入时刻 |
| 整体端到端（点可查询） | < 1min | 点 `ts` → `trace_point` 可查 |
| 查询 P95 | < 500ms | flowtrace-query 接口耗时（不含业务侧网络） |
| 管道容量 | 10 亿点/天设计上限 | Kafka 入流 + processor 落库速率（见 §8 容量估算） |
| 单批接入耗时 | flowtrace-upload p99 < 50ms（不含网络） | 服务端内部计时 |

非目标（明确不做）：

- 不做巡检业务逻辑（打卡判定、任务流转等），只提供 `taskId/sessionId` 关联与查询。
- 不引入 ClickHouse、不启用 PostGIS（已决策，不再评估）。
- 不做实时推送（WebSocket/SSE 推最新位置）——P2 再议，当前最新位置走轮询 `GET /v1/users/{userId}/location`。
- 不做端到端加密，传输层安全由 TLS 保证。
- 不做多租户计费/配额体系（保留策略按用户/全局配置即可）。

## 3. 总体架构

```mermaid
flowchart LR
  subgraph APP["App（RN + FlowTrace SDK）"]
    direction LR
    LOC["原生定位模块<br/>CoreLocation / FusedLocation"] --> INBOX["原生采集 inbox<br/>（崩溃安全，直接落库）"]
    INBOX --> SAM["core/Sampler（TS）<br/>动态采样决策"]
    SAM --> Q[("storage/Queue<br/>本地队列 SQLite（Room / sqlite3）")]
    Q --> ENC["transport/Encoder（TS）<br/>Protobuf + Delta + GZIP"]
    ENC --> RT["实时通道<br/>≤50 点，任意网络"]
    ENC --> BF["补传通道<br/>≤500 点 / ≤256KB<br/>WiFi+充电"]
  end
  RT --> GW["API 网关<br/>TLS / JWT 验证 + 注入身份头"]
  BF --> GW
  GW --> UP["flowtrace-upload<br/>校验 / 幂等 / 限流 / 写 Kafka"]
  UP --> K[("Kafka<br/>topic: trace.batch.v1<br/>key=deviceId")]
  K --> PR["flowtrace-processor<br/>清洗 / 去重 / 抽稀 / 分段 / 停留点"]
  K --> RLT["flowtrace-realtime<br/>消费同一 topic（独立消费组）"]
  PR --> PG[("PostgreSQL<br/>trace_point / trace_segment / trace_batch")]
  PR --> ARC[("对象存储<br/>Parquet 冷数据")]
  RLT --> RD[("Redis<br/>rt:pos:* 最新位置")]
  PG --> QS["flowtrace-query<br/>回放 / 里程 / 简化轨迹 / 停留点"]
  RD --> QS
  QS --> BIZ["巡检等业务系统"]
  subgraph ADMIN["flowtrace-admin"]
    ADM["设备 / 保留策略 / 审计<br/>分区维护 / 归档 / 删除 / 重处理"]
  end
  ADM -.管理.-> PG
  ADM -.归档/删除.-> ARC
  ADM -.删除墓碑.-> RD
  UP -.限流计数/幂等.-> RD
```

主链路（只做轨迹的采集、上报、处理、查询）：

```
采集 → 本地队列 → 批量上报 → 接入 → Kafka → 处理 → 存储 → 查询
```

三条铁律（源自 AGENTS.md，任何实现不得违背）：

1. `flowtrace-upload` 只做校验、幂等、限流、写 Kafka 后快速返回；重处理逻辑一律在 `flowtrace-processor`。
2. 巡检业务通过 `taskId/sessionId` 关联和消费轨迹结果，不得侵入上报主链路。
3. 空间计算全部在应用层（JTS + GeoMath），不在数据库做地理查询。

## 4. 模块清单与职责边界

| 模块 | 职责 | 明确不负责 | 部署形态 |
|---|---|---|---|
| `proto/` | 上报协议 `trace.proto` + 内部消息 `trace_message.proto` + 一致性测试向量 | — | 源码目录（后端/SDK 共用） |
| `shared/web` | 通用能力四合一：配置装载、错误码、ID 生成（UUIDv5/v7）、时间工具 + MVC 基座（鉴权过滤器、全局异常→错误体、指标、日志 traceId、健康检查）+ 网关注入身份头（X-User-Id/X-Device-Id）一致性校验 + Micrometer/OTel/结构化日志规范 | 业务逻辑、用户体系与 JWT 验证（均在前置网关） | `flowtrace-infra` 模块 |
| `shared/model` | 领域对象（TracePoint/Segment/Batch…）+ GeoMath（量化、haversine、方位、局部投影） | 编解码 | `flowtrace-domain` 模块 |
| `shared/protocol` | 上报批解码（Delta→绝对值）、校验、内部消息编解码、golden vector 测试 | 存储/消息 | `flowtrace-domain` 模块 |
| `shared/messaging` | topic 常量、幂等 producer 封装、消费者配置模板、DLQ 封装 | 业务处理 | `flowtrace-infra` 模块 |
| `shared/persistence` | Exposed 表定义、PartitionManager、批量写入封装 | 业务语义 | `flowtrace-infra` 模块 |
| `shared/cache/impl` | key 规范、幂等 SETNX、限流 Lua、最新位置读写封装 | — | `flowtrace-infra` 模块 |
| `ingest` | 批量上报接入：身份头校验→解码→字段校验→限流→批内折叠→幂等→Kafka→异步写 trace_batch→响应（含调速） | 落库轨迹数据 | `flowtrace-app` 模块内业务包 |
| `process` | 消费 Kafka：清洗、去重、写点、分段、停留点、抽稀；DLQ；补录重算 | 对外 API | `flowtrace-app` 模块内业务包 |
| `query` | 轨迹/段/停留点/里程/回放查询，简化 LUT | 写路径 | `flowtrace-app` 模块内业务包 |
| `realtime` | 消费 Kafka 更新 Redis 最新位置 | 历史查询 | `flowtrace-app` 模块内业务包 |
| `admin` | 设备管理、保留策略、分区维护、归档、删除作业、重处理、审计 | 主链路写入 | `flowtrace-app` 模块内业务包 |
| `sdk/flowtrace-kmp`（KMP 核心）+ `sdk/react-native-flowtrace`（RN 接入壳） | 采集、采样、队列、编码、双通道上报、地理围栏、隐私 | 服务端任何逻辑 | Kotlin Multiplatform 库 + npm 接入壳（D21~D24） |

当前部署形态为**单体应用（决策 D15）**：`backend/flowtrace-app` 是唯一启动模块与构建产物，内含 ingest / process / query / realtime / admin 五个业务包，同进程运行。**包边界即业务边界**（包名与模块名无关，禁止跨包 import 实现类，只允许依赖 `shared.cache` / `shared.persistence` 等契约）。**不预留微服务拆分**：不做 RPC 或独立部署抽象；确需拆分时按包整体移出成新模块。

## 5. 关键技术决策记录（ADR）

> 已由 AGENTS.md 锁定、不再讨论的：不引入 ClickHouse；P 阶段不启用 PostGIS；DDL 变更用 Exposed migration 管理（不引入 Flyway/Liquibase）；部署形态为单体应用三层模块（原 `platform` 四模块现为 `shared.web` / `shared.cache`）；SDK 为 KMP 核心库 + RN 接入壳（D21~D24，2026-11-28 重构）；上报编码 Protobuf+Delta+GZIP。下表是详细设计阶段补充的决策。

| # | 决策 | 理由 | 影响面 |
|---|---|---|---|
| D1 | 坐标全链路整数量化 ×10⁷（`lat_q/lng_q` int32） | 与协议一致省一半空间；精度 ≈1.1cm 足够；应用层与 JTS 交互时临时转 double | 协议/存储/SDK/JTS 调用点 |
| D2 | Delta 采用「批内链式增量」：`header.base = 首点绝对值`，`point[i] = point[i-1] + delta[i]`，首点 delta 全 0（proto3 自动省略字段） | 相邻点差值小，varint 编码最省；批自包含，服务端无状态解码；重试安全 | proto 定义、编解码实现 |
| D3 | `pointId = UUIDv5(ns=FLOWTRACE_NS, "{batchId}:{idx}")`，不上线传输 | 0 字节开销获得稳定点身份；批分配在端侧持久化后不变（见 05 §4.3），保证重试同 ID | 幂等、去重、删除 |
| D4 | Kafka 内部消息（`TraceBatchMessage`）用**绝对值**独立 schema，不复用上报 schema | 消费端免二次 Delta 解码；对外协议与内部流可独立演进 | `proto/trace_message.proto` |
| D5 | 批幂等主路径 = Redis `SETNX idem:batch:{batchId}`（TTL 7d），`trace_batch` 异步落库作审计与兜底；点级唯一键 `(ts, point_id)` 为最终防线 | 热路径只碰 Redis，满足 p99<50ms；Redis 故障降级为 DB 唯一索引判重 | upload/processor |
| D6 | 停留点并入 `trace_segment`（`kind=STAY`，geometry 为 POINT），不建第四张核心表 | 「三张核心表」约束；段表即完整叙事（移动+停留），查询一次取全 | 表结构、查询 API |
| D7 | 距离/里程/方位一律 GeoMath haversine（R=6,371,008.8m）；JTS 只负责拓扑、抽稀、交叠判断；DP 抽稀前先做局部等距圆柱投影（米制） | JTS Length 是平面长度，直接用量化坐标会得出无意义数值 | `shared/model`、`process`、`query` |
| D8 | `segment_id = UUIDv5(ns, "{userId}:{sessionId}:{start_ts_ms}")`，段写入为幂等 upsert | 段重算/补录/消费重放不产生重复段 | processor、query |
| D9 | 分区主表初始 DDL 由 `storage-postgres` 的 `PartitionedSchema` 生成（复用 Exposed `Table` 列定义 + 补 `PARTITION BY RANGE`，`ddl-auto=create` 时启动执行，含当期分区与 `*_default`）；运行期按天/按月分区由 flowtrace-admin `PartitionManager` 预建（`CREATE TABLE ... PARTITION OF`），并负责过期分区 drop/归档 | Exposed 建不出分区表，交给 `SchemaUtils` 会退化为普通表；不引入 pg_partman 等扩展；结构演进仍走 exposed-migration | storage-postgres、admin |
| D10 | **已废弃（2026-11-28，由 D22 取代）**：原决策——SDK 采集策略（动态采样判定）在 TS 层；原生层只做「可靠采集 inbox + 队列存储 + 后台调度 + 地理围栏事件」 | 原理由是策略随 JS bundle 热更、原生薄；策略/编排/编码下沉 KMP 后 JS 挂起不再影响主链路，TS + 双原生三份实现的维护成本不再值得 | SDK 架构（05 §3） |
| D11 | **已废弃（2026-11-28，由 D22 取代）**：原决策——Protobuf+Delta+GZIP 编码只在 TS 实现（`@bufbuild/protobuf` codegen + pako），原生上传器复用其字节输出 | 单一编码实现的意图保留，载体改为 KMP commonMain（Wire）；漂移风险仍由 golden vector 三端对拍控制（02 §8） | SDK transport（05 §6.3） |
| D12 | Web 栈 Spring Boot MVC + 虚拟线程（构建骨架已钉），upload 二进制端点用流式读 body | 基线已定；虚拟线程足以支撑接入 QPS（见 §8） | 全部服务 |
| D13 | 超过乱序窗口（10min）的迟到数据：点正常入库（幂等），不在线合并段；将受影响 `(userId, day)` 标记脏，由重算任务离线重建段 | 避免为极端场景维护复杂的在线段合并状态机；段可由点全量重导（幂等） | processor 管道（06 §4.6） |
| D14 | 用户删除写 Redis 墓碑 `tomb:u:{userId}`（TTL 24h），processor 写入前检查墓碑 | 防止删除作业执行期间 Kafka 在途消息把已删数据「复活」 | admin/processor（06 §7.4） |
| D15 | 部署形态为**单体应用**（2026-11-20 由 12 个模块合并为 3 个）：`backend/{flowtrace-domain,flowtrace-infra,flowtrace-app}`，依赖方向 `flowtrace-app → flowtrace-infra → flowtrace-domain`；ingest / process / query / realtime / admin 是 `flowtrace-app` 内的五个包 | MVP 运维最简，构建与开发体感最轻；模块合并保留包边界，将来按包整体移出即可 | backend 全部模块结构（01 §4、06 §8、07 §1） |
| D16 | DDL 变更用 **Exposed migration**（`exposed-migration`，1.0.0-beta 线）：表定义 `Table` 对象为唯一事实源，migration 脚本由差异生成、随代码入库 review；不引入 Flyway/Liquibase；分区子表运行时 DDL 仍归 PartitionManager（D9） | DDL 演进可审计可重放；避免 Flyway 双事实源 | storage-postgres（03 §1/§5/§7）、01 §9 R7 |
| D17 | 鉴权在**前置网关**完成（验 JWT、校 scope、剥离同名头后注入 `X-User-Id`/`X-Device-Id`）；后端服务不解析 JWT、不缓存 JWKS，仅做身份头与 body 一致性校验 | 唯一信任边界在网关；后端省去 JWKS 依赖与缓存，服务间不再传递 token | 04 §1/§1.5/§2、06 §2.2/§2.3、网关配置（07） |
| D18 | 上报限流**后置**于解码与字段校验（channel 来自解码后的 `header.channel`，无法前置）；非法请求不消耗配额 | 限流按通道区分阈值，必须解码后才知道通道；顺带避免脏请求占配额 | 06 §2.2/§2.4、04 §2 |
| D19 | 幂等 key 在 Kafka 发送失败/超时时**回滚删除**；SDK 重放同 batchId 可重走完整链路，不引入 pending 状态 | 防止「幂等已占、Kafka 未写」导致重放被误判为重复批而永久丢数据 | 06 §2.2/§2.6 |
| D20 | **实时位置改由 ingest 侧异步投影**（有界 Channel(4096) + 2 条专用协程 → `writeIfNewer`），并**删除 `realtime-group` 消费组**（2026-11-22 已删除 `RealtimeKafkaConfig`/`RealtimeBatchListener`/`RealtimeMetrics`） | 消费组按 offset 顺序追，topic 积压时位置按积压时长整体滞后；而本链路每批只留最新点，中间批写了也会被覆盖，顺序追是纯浪费。位置是上报批的函数，接入处已有全部入参。丢弃语义（`skipped/failed/dropped`）都不反压受理。少 8 个消费线程与一份 topic 读放大 | 06 §2.2/§4、07 §4 |
| D21 | SDK 桥最小面：主链路数据面（定位点流、批字节）**永不过桥**；桥上只有生命周期控制、状态事件、只读诊断查询与 token 请求/响应 | JS 挂起不影响采集与上报；桥带宽与 ObjC 互操作面最小化（复杂类型一律 JSON 过边界） | SDK 架构（05 §1.1/§2.4） |
| D22 | SDK 重构为 **KMP 核心 + RN 接入壳**（2026-11-28，废弃 D10/D11）：采集/采样/队列/调度/编码/上报在 `sdk/flowtrace-kmp` commonMain 单实现双端运行（Kotlin 2.2.21，SQLDelight/Wire/Ktor），RN 包只做桥面转发与 UI 页面 | 单实现双端消除三份实现漂移；后台主链路不依赖 JS；同一核心产出原生 App 可用的库（05 §12） | SDK 全部（05）、AGENTS.md SDK 约定 |
| D23 | 定位引擎构建时可插拔：commonMain `LocationEngine` 接口，`flowtrace-location-{gms,baidu,amap,huawei}` 适配模块**选装其一**（App Startup 自注册 + `locationProvider` 显式配置 + FallbackLocationEngine 降级链）；core 零 vendor 依赖 | vendor SDK 各 2~8MB，依赖选装使宿主产物最小化；不用 flavor（污染宿主维度匹配）；策略归 core、机制归适配器 | SDK（05 §8） |
| D24 | 坐标系归一化：端侧引擎输出（GCJ-02/BD-09/WGS-84）在**写入本地队列前**统一为 WGS-84（纯 Kotlin 转换器，大陆范围外直通）；协议/存储/服务端零改动，全链路单坐标系 | 高德/百度输出加密坐标系，不归一化会使轨迹与巡检半径判定出现百米级漂移；协议条款见 02 §2 | SDK（05 §8.2）、02 §2 |

## 6. 端到端流程

### 6.1 实时上报链路（正常路径）

```mermaid
sequenceDiagram
  autonumber
  participant L as 原生定位
  participant S as Sampler(KMP)
  participant Q as 本地队列
  participant U as Uploader(KMP)
  participant GW as 网关
  participant UP as flowtrace-ingest
  participant K as Kafka
  participant P as flowtrace-process
  participant PG as PostgreSQL
  participant RD as Redis

  L->>S: 定位修复 + 运动状态
  S->>S: 动态采样判定（保留/丢弃）
  S->>Q: 保留点写入（status=PENDING）
  Note over U: 触发：≥30s 且有新点 / ≥20 点 /<br/>运动切换 / 进入巡检点半径
  U->>Q: 取最老 ≤50 点，分配 batchId+idx（持久化）
  U->>U: Delta+Protobuf+GZIP 编码
  U->>GW: POST /v1/traces/batch（Bearer；protobuf/json，可选 gzip）
  GW->>GW: JWT 验证 + scope 校验 + 注入 X-User-Id/X-Device-Id
  GW->>UP: 转发（剥离客户端同名头）
  UP->>UP: 身份头校验→解压解码→字段校验→限流→批内折叠
  UP->>RD: SETNX idem:batch:{batchId}
  UP->>K: send(trace.batch.v1, key=deviceId, 绝对值消息)
  UP->>RD: HSET rt:pos:u:{userId}（最新点，异步投影，D20）
  UP-->>U: 200 {code:OK, data:{accepted, nextUploadIntervalSec}}
  U->>Q: 批内点标记 SENT（保留展示窗口）
  K->>P: 消费（processor-group）
  P->>PG: 清洗→去重批量写 trace_point / trace_segment
```

### 6.2 补传链路（弱网/离线积压恢复）

```mermaid
sequenceDiagram
  autonumber
  participant Q as 本地队列
  participant WS as 原生调度器
  participant BF as 补传上传器
  participant UP as flowtrace-upload
  Note over Q: 积压判定：pending>200 或 最老 pending>10min
  WS->>WS: 约束满足（WiFi 且充电，可配）
  WS->>BF: 唤醒补传任务（Android WorkManager / iOS BGTask）
  BF->>Q: 取最老 ≤500 点（跳过实时通道 in-flight 区间）
  BF->>BF: 编码（同 D11 单一编码器）
  BF->>UP: POST（channel=BACKFILL）
  UP-->>BF: 200（逐批直到清空或任务超时）
  BF->>Q: 删除已发送行
  Note over BF,UP: 与实时通道互斥：补传进行中实时触发只排队不抢批
```

### 6.3 迟到数据补录

```mermaid
sequenceDiagram
  autonumber
  participant K as Kafka
  participant P as flowtrace-process
  participant PG as PostgreSQL
  K->>P: 补传批（含数小时/数天前的点）
  P->>P: 点 ts < 设备水位(已见最大ts−10min)?
  P->>PG: 是：点照常幂等入库
  P->>PG: 标记 (userId, day) 进重算队列 dirty_day
  Note over P: 离线重算任务：按天重读全量点→重建段/停留点（幂等 upsert，D8）
  P->>PG: 常规点：走在线管道（分段/停留点）
```

### 6.4 用户删除（覆盖所有落盘）

```mermaid
sequenceDiagram
  autonumber
  participant A as flowtrace-admin
  participant RD as Redis
  participant PG as PostgreSQL
  participant OS as 对象存储
  participant P as flowtrace-process
  A->>RD: SET tomb:u:{userId} TTL 24h
  A->>PG: 作业1：按天分区删除 trace_point / trace_segment / trace_batch
  A->>OS: 作业2：Parquet 前缀删除（manifest 级）
  A->>RD: 作业3：DEL rt:pos:u:{userId} 等
  P->>P: 作业期间消费到该用户在途消息→命中墓碑→丢弃
  A->>PG: 全部完成→写审计 audit_log
```

## 7. 阶段划分（里程碑与验收）

| 阶段 | 内容 | 验收标准 |
|---|---|---|
| M0 协议冻结 | `proto/` 落地 `trace.proto` + `trace_message.proto` + golden vectors；后端 `shared/protocol` 编解码 + 一致性测试全绿 | 编解码往返/向量测试通过；文档 02 与 proto 一致 |
| M1 MVP | SDK（采集 inbox、动态采样、队列、实时通道、编码）；ingest / process（清洗+去重+写点+基础分段）/ query（轨迹+段）/ admin（设备+删除）；flowtrace-app 单体启动模块 + podman compose（Kafka/Redis，PG 本地安装） | 100 台设备试点 1 周：上报成功率 ≥99%，端到端 <1min，查询 P95 <500ms |
| M2 完整管道 | 补传通道、停留点、抽稀存储、flowtrace-realtime、动态调速、限流、DLQ、保留策略 + Parquet 归档、补录重算 | 实时通道端到端 ≤30s；模拟弱网/离线 24h 恢复零丢失；删除作业覆盖矩阵全绿 |
| M3 容量与生产化 | k8s 部署、压测到设计容量、告警、多分区扩容演练 | 压测：入流 12k 点/s 持续 1h（≈10 亿/天均值），Kafka lag < 5min，无数据丢失 |

## 8. 容量估算（10 亿点/天设计上限）

| 项 | 估算 | 说明 |
|---|---|---|
| 平均入流 | 1e9 / 86400 ≈ **11.6k 点/s**，峰值按 ×5 ≈ 58k 点/s | 动态采样下现实持续负载远低于此（如 100 万设备 × 平均 1 点/90s ≈ 11k/s） |
| 批流量 | 平均 50 点/批 → 20M 批/天 ≈ 231 msg/s，峰值 ~1.2k msg/s | Kafka 32 分区富余；单条内部消息 ≤ ~80KB |
| flowtrace-upload | 峰值 1.2k req/s，p99 <50ms | 虚拟线程 MVC 单实例可承；限流挡异常设备 |
| processor 落库 | 峰值 58k 行/s 批量 INSERT（JDBC batch 1000 + `reWriteBatchedInserts`） | 单消费者 3~5k 行/s → 峰值需 12~16 实例（分区数上限内），常驻 4~8 |
| trace_point 空间 | 行 ≈ 100B 数据 + 索引 ≈ 120B → **≈220B/点，满负荷 ≈220GB/天** | 这是**管道上限代价**，非默认存储承诺：热保留默认 30 天，靠动态采样现实负载 ≪ 上限；容量规划按实际负载滚动评估 |
| trace_batch 空间 | 20M 行/天 × ~150B ≈ 3GB/天，保留 7 天 | 幂等窗口仅需 ≥30min，7 天为审计余量 |
| Redis | 最新位置 ~200B × 活跃设备数 + 幂等键 16M/天（TTL 7d）≈ 幾百MB~2GB | 单实例 + 副本足够 |
| 查询 | `(user_id, ts)` 索引点查 + 段表小结果集 | P95 <500ms 见 06 §5.5 预算分解 |

扩容路径：加 Kafka 分区（分区扩容只影响新批次哈希，配合消费组再平衡，运维手册见 07 §6）→ processor 水平扩（≤分区数）→ PG 按天分区天然分裁、历史分区归档后 drop。

## 9. 风险与开放问题

| # | 风险/问题 | 影响 | 对策 |
|---|---|---|---|
| R1 | iOS 后台补传受限（BGTaskScheduler 调度时机不可控） | 积压恢复慢 | 05 §5.3 后台执行矩阵：iOS 补传以前台/后台短窗口为主，明示为产品约束；监控 `queueDepth` 告警 |
| R2 | 编码实现漂移（TS 编码 vs Kotlin 解码） | 上报失败 | golden vectors 双端一致性测试进 CI（02 §8） |
| R3 | 设备热点（单设备异常高频）挤占分区 | 处理延迟 | 按设备限流 + `trace.batch.v1` 按 deviceId 分区天然隔离 + DLQ 兜底 |
| R4 | trace_batch 幂等键依赖 Redis，故障窗口可能重复写 Kafka | 重复消息 | 点级唯一键 `(ts, point_id)` 兜底（D5），重复消息只浪费不损坏 |
| R5 | 段重算任务与在线管道并发写同段 | 段抖动 | 重算走 upsert（D8 确定性 ID）+ 重算期间该用户段写互斥（06 §4.6） |
| R6 | PG 单实例写满负荷（220GB/天）不可持续 | 容量 | 该值为管道上限非承诺；靠保留策略/归档 + 实际负载评估；分区 drop 是 O(1) |
| R7 | exposed-migration 处于 beta（1.0.0-beta-4），API/生成行为可能变动 | 运维 | 锁定版本，升级看 changelog 并全量回归；保留「只加列不改列；删除列先弃用后清理」约定；生成脚本一律入库 review，结构变更伴随重放友好的幂等设计 |
| R8 | UUIDv5 派生 pointId 依赖端侧批分配不变式 | 幂等 | 05 §4.3 批分配不变式（batchId 持久化于行）；SDK 本地库丢失的残余重复由 `(device_id, ts, 坐标)` 清洗规则吸收 |
