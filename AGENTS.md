# FlowTrace

轨迹采集与回溯平台：App 端采集定位点 → 本地队列缓存 → 批量压缩上报 → Kafka → 异步处理 → 存储 → 查询/回放。为巡检等业务提供轨迹佐证，但**不承担巡检业务逻辑**。

工程骨架已于 2026-11-17 初始化：`backend/` 为 Spring Boot 4.1.2 **单体应用**（三层 Gradle 模块 `flowtrace-domain` / `flowtrace-infra` / `flowtrace-app`，由 Spring Initializr 官方种子重构，2026-11-20 由 12 个模块合并），`sdk/` 为 **KMP 核心 SDK**（`sdk/flowtrace-kmp/`，Kotlin 2.2.21；2026-11-28 由「策略在 TS」重构下沉为单实现双端，决策 D21~D24，见 docs/design/05-sdk.md）+ RN 接入壳（`sdk/react-native-flowtrace/`，create-react-native-library 0.64 turbo-module 薄壳）。构建/测试/Lint 命令见下文「构建命令」。

## 硬性约束（优先级最高）

- **除非用户明确指示，不要动手写代码**：不创建代码文件、不生成脚手架、不初始化工程。默认工作方式是讨论、方案设计、权衡评估和更新本文档/文档类文件；仅当用户明确说「写代码 / 实现 / 生成」后才进入编码。

## 目录结构（已初始化）

```
proto/                              # 轨迹上报协议（Protobuf + Delta 编码）
backend/                            # 单体应用：三层 Gradle 模块，依赖方向 flowtrace-domain <- flowtrace-infra <- flowtrace-app
├── flowtrace-domain/               # 领域层：不得依赖 Spring / 存储 / 消息
│   └── …/flowtrace/shared/
│       ├── model/                  # 轨迹点/段/批次、GeoMath、ID 生成
│       └── protocol/               # Delta 解码、批校验（proto 生成物在 build/generated/）
├── flowtrace-infra/                # 基础设施层：Web 通用件 + 存储 + 消息
│   └── …/flowtrace/shared/
│       ├── web/                    # traceId、请求日志、全局异常、载荷脱敏
│       ├── cache/                  # 缓存抽象接口（Redis 实现的契约）
│       ├── cache/impl/             # Redis 实现：幂等 SETNX、水位、墓碑、重算锁
│       ├── persistence/            # Exposed 表定义 + migration 脚本 + 仓储
│       └── messaging/              # topic 常量 + Kafka producer
└── flowtrace-app/                  # 唯一启动模块（bootRun / bootJar）
    └── …/flowtrace/
        ├── FlowtraceApplication.kt # 启动类（根包）
        ├── ingest/                 # 轨迹接入：校验、幂等、限流、写 Kafka（原 upload）
        ├── process/                # 轨迹处理：清洗、去重、抽稀、分段、停留点（原 processor）
        ├── query/                  # 轨迹查询：回放、里程、简化轨迹
        ├── realtime/               # 最新位置（Redis）
        └── admin/                  # 设备/保留策略/审计

（`…` = `src/main/kotlin/dev/yidafu`；包名按业务能力命名，与 Gradle 模块不强制一一对应，
 分层由模块依赖方向约束。`flowtrace.upload.*` 是**配置键**命名空间，不随包改名）

sdk/flowtrace-kmp/                  # KMP 核心 SDK（Kotlin 2.2.21，独立 Gradle 工程）：采样/队列/编码/双通道调度/上报/Inspector
├── flowtrace-sdk/                  # 核心模块：commonMain（单实现双端）+ androidMain + iosMain；Wire 直接吃根目录 proto/
└── flowtrace-location-{gms,baidu,amap,huawei}/   # 定位引擎适配模块，构建时选装一（D23，core 零 vendor 依赖）
sdk/react-native-flowtrace/         # RN 接入壳（turbo-module 薄壳：Kotlin + ObjC 纯转发，bob 构建）
├── src/index.tsx / native.ts       # JS 契约 + TurboModule spec（05 §2）
├── src/ui/                         # 轨迹管理页面（可选子入口 ./ui，MapLibre；peer 依赖不进主入口）
├── android/                        # Kotlin 薄壳（依赖 flowtrace-sdk-android AAR）
├── ios/                            # ObjC 薄壳 + vendored FlowtraceKit.xcframework（ios/Frameworks/ gitignore，构建产出）
├── lib/                            # bob 构建产物（gitignore，不手改）
├── package.json / tsconfig.json / Flowtrace.podspec
examples/                           # 示例 App（含 RN 示例工程）
deploy/
```

## 构建命令

### 后端（backend/，Gradle Kotlin DSL + 版本目录 libs.versions.toml）

- 构建：`cd backend && ./gradlew build`
- 测试：`./gradlew test`
- Lint / 格式化：`./gradlew ktlintCheck` / `./gradlew ktlintFormat`
- 本地运行（唯一启动模块）：`./gradlew :flowtrace-app:bootRun`
- 单模块构建 / 编译：`./gradlew :flowtrace-app:bootJar`、`./gradlew compileKotlin`
- Protobuf 生成：随 `./gradlew build` 自动执行（`flowtrace-domain` 模块，协议事实源在仓库根目录 `proto/`；protoc/运行时版本统一在 `gradle/libs.versions.toml`）
- 上报联调 / 造数据：`python3 scripts/gen-and-upload.py`（生成模拟轨迹 → Protobuf + Delta + GZIP → `POST /v1/traces/batch`；`--dry-run` 只做编码自检不发请求，`--help` 看通道/点数/批次/JSON 调试等参数）
- 真实轨迹重放：`python3 scripts/replay-track.py`（把原生 PostGIS 存档 `track_point_obf.jsonl` 适配成上报协议后重放：单位换算、按设备排序去重、会话切分、切批、限流排队；`--dry-run` 只做适配与编解码自检，`--time-mode rebase` 应对数据超出 48h/7d 窗口，`--list-devices` 先看分布）
- 上报压测：`python3 scripts/upload-loadtest.py`（设备舰队模型：N 台虚拟设备各按真实节奏上报——动态采样、30s 定时触发、攒点触发、补传 500 点大批、失败退避、honoring 服务端下发间隔；`--mode encode` 先测压测机自身天花板，`--with-server-metrics` 拉 actuator 对齐「客户端 2xx」与「服务端 accepted」，报告默认落 `scripts/.gen/loadtest-<runId>.json`）

技术栈：Spring Boot 4.1.2 / Kotlin 2.3.21 / Java 21 工具链 / Gradle 9.9.1（wrapper）。Boot 4 注意：starter 命名为 `spring-boot-starter-webmvc`，Jackson 3 坐标在 `tools.jackson`。Gradle 发行版与依赖仓库均走腾讯云镜像（wrapper `distributionUrl` + `pluginManagement`/`repositories`），换回官方源需同步改这三处。

### KMP 核心 SDK（sdk/flowtrace-kmp/，独立 Gradle 工程 + libs.versions.toml）

- 构建 / 测试：`cd sdk/flowtrace-kmp && ./gradlew build` / `./gradlew allTests`（golden vectors 读仓库根目录 `proto/testdata/`）
- Lint / 格式化：`./gradlew ktlintCheck` / `./gradlew ktlintFormat`
- Protobuf 生成：Wire 随 `./gradlew build` 自动执行（sourcePath 指向仓库根目录 `proto/`，`yarn proto:generate`/protobuf-es 路线已废弃）
- iOS 产物（RN podspec vendored / 原生 iOS 集成）：`./gradlew :flowtrace-sdk:assembleFlowtraceKitXCFramework`
- Android 产物发布（RN android 模块联调走 mavenLocal）：`./gradlew publishToMavenLocal`

### RN SDK（sdk/react-native-flowtrace/，yarn 4 workspace + bob）

- 安装依赖：`yarn install`
- 构建（bob → lib/）：`yarn prepare`
- 类型检查：`yarn typecheck`
- Lint：`yarn lint`
- 测试：`yarn test`
- 依赖产物：Android 依赖 `flowtrace-sdk-android`（mavenLocal/私仓）；iOS podspec vendored `ios/Frameworks/FlowtraceKit.xcframework`，缺件时由 prepare 脚本从 `sdk/flowtrace-kmp` 构建
- 示例 App：`yarn example ios` / `yarn example android`

## 架构边界（编辑代码前必读）

- 主链路：`采集 -> 本地队列 -> 批量上报 -> 接入 -> Kafka -> 处理 -> 存储 -> 查询`。主链路只做轨迹的采集、上报、处理、查询。
- 巡检业务通过 `taskId/sessionId` 关联和消费轨迹结果，**不得侵入上报主链路**。
- `ingest` 包只做校验、幂等、写 Kafka 后快速返回；重处理逻辑放 `process` 包。**两条例外旁路**（都不反压受理、满了就丢）：`trace_batch` 台账落库与实时位置投影（`LatestPositionWriter`，D20），它们是有界 Channel + 专用协程的旁路写，不属于主链路职责。
- **单体应用，三层模块**：依赖方向 `flowtrace-domain <- flowtrace-infra <- flowtrace-app`，不可反向。`flowtrace-app` 是唯一启动模块（bootRun / bootJar），内含 `ingest` / `process` / `query` / `realtime` / `admin` 五个**业务包**作为边界（包名 `dev.yidafu.flowtrace.{ingest,process,query,realtime,admin}`），禁止跨包直接引用对方实现类（走包内 service 或 `shared.cache` / `shared.persistence` 等契约）。`flowtrace-domain` 不得依赖 Spring / 存储 / 消息，其内容只在 `shared.model` / `shared.protocol` 两个包下。
- **不预留微服务拆分**：不做 RPC、消息网关、独立部署等分布式抽象；将来真要拆，按包整体移出到新模块即可（包结构已隔离）。
- 存储分工（P 阶段）：轨迹点存 PostgreSQL **普通表**，查询走 `(user_id, ts)` 索引；轨迹段 geometry 以 WKT/GeoJSON **文本列**存储；最新位置 → Redis；冷数据 → 对象存储 Parquet。原始点与轨迹段分表。
- 空间计算全部在应用层：`process`、`query` 包用 **JTS** 做抽稀、里程、分段、点到巡检点距离计算，不在数据库做地理查询。
- **明确决策：不引入 ClickHouse，P 阶段不启用 PostGIS 扩展**（复杂度/运维负担过高）。高容量靠动态采样、按天分区、冷数据归档解决，而不是加存储引擎或扩展；后续不要在方案中再提议这两者。

## 关键设计约定

- **端侧采样**：动态采样（静止 5min 降频、步行 20s/20m、骑行 10s/10m、驾车 5-10s/30m、低电量降频）；SQLite 本地队列上限 7 天/10 万点 FIFO 淘汰。采集与上报解耦：采集器只写本地队列，上报器独立调度。
- **端侧上报（双通道，保证实时性）**：
  - **实时通道**：满足任一条件即触发小批上报——距上次成功上报 ≥30s 且有新点 / 攒够 ~20 点 / 运动状态切换 / 进入巡检点半径（关键点优先）。小批（≤50 点）、任意可用网络即发（弱网也保发），节奏由服务端信封 `data.nextUploadIntervalSec` 动态调节。
  - **补传通道**：历史积压点在 WiFi/充电时大批上传（≤500 点或 ≤256KB），不与实时通道竞争。
  - 重试指数退避加抖动（5s/30s/2min/10min/30min）；实时通道失败不阻塞补传通道。
- **编码链路（统一约定）**：上报只用 Protobuf + Delta + GZIP，不用 JSON。批头放基准值（base ts/lat/lng），批内点字段做增量编码，坐标整数量化（如 ×1e7），Protobuf 序列化后整体 GZIP。SDK（KMP commonMain）与服务端解码保持同一约定。
- **幂等**：`batchId` 全局唯一由 Redis `idem:batch:{batchId}` SETNX 保证（`trace_batch` 是分区表，PG 不允许不含分区键的唯一索引，故该表只有 `(received_at, batch_id)` 主键 + `batch_id` 普通索引），点级 `pointId` 去重由 `trace_point` 主键 `(ts, point_id)` 保证。任何写入路径都要保持这一语义。
- **`userId` 类型（后端硬约定）**：全链路一律 `String`——Kotlin `String`、Protobuf `string`、PostgreSQL `varchar(64)`、Redis key 中的 `{userId}` 原样拼接；不做数值化、不转 `Long/Int`。网关注入的 `X-User-Id`（JWT `sub`）、上报 `header.user_id`、Kafka 消息、API 路径/查询参数、DTO、仓储参数及响应 JSON 中的 `userId` 都必须是字符串，字符串相等即同一用户。代码中出现 `userId: Long`、JSON 示例中出现数字 `userId` 均为待修缺陷。详见 06 §2.3、02 §3、03 §1。
- **顺序**：Kafka 按 `userId/deviceId` 分区保证同设备有序；允许 10 分钟乱序窗口，超迟数据走补录通道；消费端幂等写。
- **API**：所有响应统一信封 `{code,message,data,traceId,...}`（成功 `code=OK`，失败 `code` 为错误码、`data=null`）；上报 `POST /v1/traces/batch`（Bearer token，gzip，`data.nextUploadIntervalSec` 供端侧动态调速）；查询默认返回简化轨迹（`simplify=true`），回放按缩放级别取点。
- **限流**：按设备限批次数/点数，异常设备降级或拒绝。
- **隐私**：撤回授权后停止采集并清理未上报数据；删除用户轨迹 `DELETE /v1/users/{userId}/traces` 必须覆盖所有存储（含 Kafka 之后的全部落盘）。
- **目标指标**：上报成功率 >99%，实时通道最新点端到端 ≤30s（网络正常时），整体端到端 <1 分钟，查询 P95 <500ms。容量按 10 亿点/天设计，任何设计不得假设全量高频存储。

## 数据模型

三张核心表：`trace_point`（原始点，`(user_id, ts)` 索引）、`trace_segment`（轨迹段，geometry 存 WKT/GeoJSON 文本列）、`trace_batch`（上报批次）。字段以项目 spec 为准；改动字段需同步 proto/、Exposed 表定义与 SDK 序列化。

## 约定

- 本地依赖：Kafka（KRaft 单节点，`localhost:9092`）与 Redis 7（`localhost:6379`）用 `podman compose up -d` 拉起，见 `deploy/`；PostgreSQL 另行本地安装。
- 后端技术栈：Kotlin + Spring Boot + Exposed ORM（普通 PostgreSQL，无 PostGIS 扩展；版本集中在 `backend/gradle/libs.versions.toml`）。**DDL 变更用 Exposed migration（exposed-migration 模块，1.0.0-beta 线）管理**：表定义（Exposed Table 对象）仍是唯一事实源，migration 脚本由表定义与库结构差异生成后随代码入库；不引入 Flyway/Liquibase。
- 几何一律「文本序列化（WKT/GeoJSON 字符串列）+ 应用层 JTS 计算」；不要引入 PostGIS，也不要为 Exposed 写自定义几何列类型。
- SDK 采用 **KMP 核心 + RN 接入壳** 两层形态（决策 D21~D24，见 docs/design/05-sdk.md）：核心（采样/队列/双通道调度/编码/上报/定位引擎抽象）在 `sdk/flowtrace-kmp` 的 commonMain **单实现双端运行**（Kotlin 2.2.21，SQLDelight/Wire/Ktor），RN 包 `sdk/react-native-flowtrace` 是接入薄壳（JS 契约 + turbo-module 转发 + ui/ 页面），**桥面只走控制面与事件，轨迹点流与批字节不过桥**。定位引擎构建时选装：`flowtrace-location-{gms,baidu,amap,huawei}` 选一依赖，core 零 vendor 依赖；坐标在入队前归一化为 WGS-84（D24）。RN 壳工程保持标准 RN 库形态（create-react-native-library / react-native-builder-bob + codegen），构建产物 `lib/` 与 `ios/Frameworks/` 不入库；iOS 用 ObjC 转发薄壳 + vendored XCFramework（不引入 SPM），Android 用 Kotlin 薄壳（codegen 包名 `dev.yidafu.flowtrace`）。
- **并发一律用 Kotlin 协程，不用 Java 线程原语**：新代码用 `suspend` 函数 / `Flow` 表达异步，禁止 `new Thread`、`Executors` / `ExecutorService` 自建线程池、`CompletableFuture` 编排、`@Async`；需要并行时用 `coroutineScope` + `async/awaitAll`（结构化并发）。只有真正阻塞的 IO（JDBC/Exposed、Redis 客户端、对象存储 SDK）用 `withContext(Dispatchers.IO)` 包裹，不要在 `Dispatchers.Default` 里直接阻塞；`runBlocking` 仅限 `main` / 测试等程序边界，不得出现在业务代码或 Controller 里。线程池参数不手写，统一由协程调度器 + `application.yml` 中的 `spring.task.execution` 配置决定；需要取消/超时（Kafka 消费、上报处理、查询）用 `withTimeout` / `coroutineScope` 的结构化传播，不要用 `Thread.interrupt` 兜底。
- 代码注释与文档使用中文（与现有 spec 一致）。
- **后端不引入 `spring-boot-starter-security`**（`flowtrace-infra` 的 `shared` 包已于 2026-11-18 移除该依赖）：鉴权在前置网关（04 §1），后端不解析 JWT、不持会话，只信任网关注入的 `X-User-Id` / `X-Device-Id`。引入该 starter 而无自建 `SecurityFilterChain` 时会启用 `UserDetailsServiceAutoConfiguration`，生成内存用户并对**全站**挂 Basic 认证（接口一律 401，启动日志出现随机密码），与网关鉴权模型冲突。若将来确需方法级鉴权，用 `spring-security-core` 等细粒度依赖，不要整包 starter。
- HTTP 入口日志与统一响应信封（`ApiResponse`）/ 异常出口统一在 `flowtrace-infra` 的 `shared.web` 包（`TraceIdFilter` / `HttpRequestLoggingFilter` / `GlobalExceptionHandler` / `ApiResponse`，见 07 §5.1）：正常请求一行 access 日志，4xx/5xx 追加**入参 + 出参**；载荷落日志前必经 `PayloadMasking`（**日志不出坐标**），二进制体（Protobuf）通过 `RequestPayloadRenderer` 扩展点输出摘要。新接口不要再自建 `@ControllerAdvice` 或打印裸请求体。
- 涉及协议（proto/）或数据模型改动的 PR，需同时考虑服务端、SDK、存储三端的兼容性。
