# 05 SDK 详细设计（KMP 核心 + RN 接入壳）

> 上游：[01-总体设计](01-overview.md)（决策 D21~D24，风险 R1/R8）、[02-协议与编码](02-protocol.md)｜ 落地位置：`sdk/flowtrace-kmp/`（KMP 核心 SDK）+ `sdk/react-native-flowtrace/`（RN 接入壳）
>
> **变更记录（2026-11-28）**：由「策略在 TS、原生薄（旧 D10）/ 编码只在 TS（旧 D11）」重构为 **KMP 单实现双端运行（D22，D10/D11 废弃）**：采集、采样、队列、双通道调度、编码、上报全部下沉 Kotlin Multiplatform `commonMain`；RN 包收缩为接入壳，桥面最小化（D21）。新增定位引擎构建时可选（D23，百度/高德/华为/GMS 四选一）与坐标系归一化（D24）。业务语义（采样规则 §3.2、队列 schema §4.1、批不变式 §4.3、双通道调度 §5、隐私 §7、管理页面 §9、iOS 专项语义 §10）自旧版原样保留，仅实现载体变更。iOS 分发采用 podspec vendored XCFramework（不引入 SPM）。

## 1. 工程形态

### 1.1 三层结构

```text
┌──────────────────────────────────────────────────────────────┐
│ 宿主 App（RN 0.88 / 新架构；原生 App 走 §12 直连路径）          │
│   JS 公开契约（§2）：createFlowTrace + inspect + ui/ 管理页面   │
├────────────────────── 桥：仅控制面（D21）──────────────────────┤
│ RN 接入层 sdk/react-native-flowtrace（薄壳）                   │
│   TS：API 门面、类型、默认值镜像、权限 UX、事件订阅、ui/ 页面    │
│   TurboModule：Android Kotlin / iOS ObjC —— 纯转发委托          │
├──────────────────────────────────────────────────────────────┤
│ KMP 核心 SDK sdk/flowtrace-kmp（Kotlin 2.2.21）                │
│   commonMain：采样/队列/组批/编码/双通道调度/上报/诊断/Inspector │
│   androidMain：缺省定位引擎/前台服务/WorkManager/网络电量        │
│   iosMain：CoreLocation/CoreMotion/BGTask/后台URLSession/NWPath │
└──────────────────────────────────────────────────────────────┘
```

- **【决策 D21】桥最小面**：主链路数据面（定位点流、批字节）全程原生，永不过桥；桥上只有生命周期控制 + 状态事件 + 只读诊断查询（§2.3，≤1000 行 JSON，属管理面而非主链路）+ token 请求/响应（§2.5）。JS 挂起不影响采集与上报主链路。
- **【决策 D22】KMP 下沉（废弃旧 D10/D11）**：策略与编排从 JS 下沉 `commonMain`，编码随主链路下沉；「JS bundle 热更策略」的收益不再抵得过 TS/双原生三份实现的维护成本，漂移风险改由 golden vectors 三端对拍控制（§6.3）。旧设计的「INBOX 回放」机制保留，但只覆盖宿主进程重启场景（§3.3）。
- RN 侧 TS 的 `core/`、`storage/`、`transport/` 全部删除；`@bufbuild/protobuf`、`pako` 依赖移除，`yarn proto:generate`（buf + protobuf-es）废弃。proto 事实源仍只有仓库根目录 `proto/`，新增 Wire 一条消费方（§6.1）。

### 1.2 模块布局

```text
sdk/flowtrace-kmp/                      # 独立 Gradle 工程（自带 wrapper + libs.versions.toml，走腾讯镜像）
├── settings.gradle.kts / gradle/libs.versions.toml
├── flowtrace-sdk/                      # 核心模块（单模块，内部包隔离，不预拆）
│   └── src/
│       ├── commonMain/kotlin/dev/yidafu/flowtrace/sdk/
│       │   ├── FlowtraceClient.kt      # 门面（唯一 ObjC/Swift/JVM 导出面，§2.4）
│       │   ├── config/                 # 配置模型 + 默认值唯一事实源（§2.2）
│       │   ├── sampling/               # Sampler 状态机（§3.2）
│       │   ├── queue/                  # QueueRepository 接口 + SQLDelight 实现 + InMemory 测试实现（§4）
│       │   ├── batch/                  # BatchAssembler（§4.3 批不变式）
│       │   ├── scheduler/              # DualChannelScheduler（§5，虚假时钟可测）
│       │   ├── transport/              # DeltaCodec / Uploader(Ktor) / AuthTokenGateway（§6）
│       │   ├── protocol/               # Wire 生成（sourcePath=../../proto/）+ GzipCodec expect/actual
│       │   ├── location/               # 定位引擎抽象 + 坐标系归一化（§8，D23/D24）
│       │   ├── system/                 # expect：NetworkMonitor / PowerMonitor / DeviceEnv / AppLifecycle
│       │   └── inspect/                # TraceInspector 只读查询（§2.3）
│       ├── androidMain/                # LocationManager 缺省引擎、前台服务（FGS）、WorkManager worker、网络/电量 actual、GzipCodec(java.util.zip)
│       ├── iosMain/                    # CLLocation/CMMotion/CLCircularRegion、BGTask、后台 URLSession、GzipCodec(platform.zlib)
│       └── commonTest/                 # InMemory 全套 + golden vectors + LocationEngine 合同测试基类
├── flowtrace-location-gms/             # 定位引擎适配模块（§8，纯 Android library，AGP 模块，非 KMP）
├── flowtrace-location-baidu/           # 以下四个同构：实现 commonMain LocationEngine 接口 + vendor SDK 依赖
├── flowtrace-location-amap/
└── flowtrace-location-huawei/
```

RN 接入壳（瘦身后的目标结构，`src/` 仅保留 JS 门面与 UI）：

```text
sdk/react-native-flowtrace/
├── src/
│   ├── index.tsx              # createFlowTrace 门面 + 事件订阅 + token 桥消费方 + 默认值镜像（§2）
│   ├── NativeFlowtrace.ts     # TurboModule codegen spec + native 模块获取（codegen 要求 Native* 文件名）
│   └── ui/                    # 轨迹管理页面（可选子入口 "./ui"，MapLibre，§9，不变）
├── android/                   # Kotlin turbo-module：纯转发（依赖 core AAR，零 vendor 依赖）
├── ios/                       # ObjC turbo-module：纯转发；FlowtraceKit.xcframework vendored（§10.8）
├── lib/                       # bob 构建产物（gitignore，不手改）
└── package.json / tsconfig.json / Flowtrace.podspec
```

依赖关系：RN android 模块 → `dev.yidafu.flowtrace:flowtrace-sdk-android`（mavenLocal 联调 / 私仓发布）+ 宿主选装一个 `flowtrace-location-<vendor>`；RN ios pod → vendored `FlowtraceKit.xcframework`（与 Android 产物同一 Gradle 构建产出）。RN 壳保持标准 RN 库工程形态（create-react-native-library / bob + codegen；Android Kotlin、iOS ObjC 仅作转发薄壳）。

### 1.3 版本清单

| 依赖 | 版本 | 用途 |
|---|---|---|
| Kotlin / KMP | **2.2.21**（指定） | 核心 |
| kotlinx-coroutines | 1.10.x | 并发（结构化协程，无线程原语） |
| kotlinx-datetime | 0.7.x | `Clock.System`（多平台，免 expect） |
| kotlinx-serialization-json | 1.9.x | 配置解析 / 事件 / Inspector 行过桥 |
| **Wire** | 5.x | `proto/` → KMP Kotlin（runtime 多平台） |
| **SQLDelight** | 2.x | 队列存储（android-driver / native-driver + coroutines 扩展） |
| Ktor Client | 3.x | okhttp(Android) / darwin(iOS) 引擎 |
| androidx.startup | 2.x | 定位引擎自注册（§8.3） |
| androidx.work / play-services-location | 仅 gms 适配模块 | §8.3 |
| 百度 / 高德 / HMS 定位 SDK | 各官方 maven 坐标 | 仅对应适配模块 |

各依赖与 Kotlin 2.2.21 的兼容矩阵在 P0 用空工程验证（§11、§13）。

## 2. 公开 API

JS 公开契约保持旧版 §2 不变，仅一处增项（`locationProvider`，D23）；类型与默认值在 TS 层保留镜像（仅类型提示，缺省值由 KMP 侧兜底），宿主与 example 无感。

### 2.1 配置与门面

```ts
export interface FlowTraceConfig {
  endpoint: string                       // https://…/v1
  tokenProvider: () => string | Promise<string>   // JWT 获取/刷新（401 时重新调用，§2.5）；只存 JS 侧，永不过桥
  deviceId: string                       // 安装级稳定 ID（首启生成并持久化）
  userId: string                         // 批头 user_id 必填，须与网关注入 X-User-Id（JWT sub）一致；全链路 String
                                         // （2026-11-30 P3 落地补：KMP FlowtraceConfig 必填字段，原契约漏列）
  locationProvider?: 'auto' | 'baidu' | 'amap' | 'huawei' | 'gms'  // 【D23】默认 'auto'（§8.3）
  sampling?: Partial<SamplingConfig>
  realtime?: Partial<RealtimeConfig>
  backfill?: Partial<BackfillConfig>
  queue?: Partial<QueueConfig>
  purgeOnRevoke?: boolean                // 默认 true：撤回授权即清未上报数据
}

export interface FlowTrace {
  start(opts?: { sessionId?: string; taskId?: string }): Promise<void>
  stop(): Promise<void>                  // 停采集与上报，队列保留
  addGeofence(g: { id: string; lat: number; lng: number; radiusM: number }): Promise<void>
    // 门面做度坐标 → ×1e7 量化（02 §2）后过桥
  removeGeofence(id: string): Promise<void>
  flush(channel?: 'realtime' | 'backfill', opts?: { force?: boolean }): Promise<void>
    // 立即组批上传一轮。force=true：补传通道跳过 WiFi/充电与积压准入（单批上限不变），
    // 并唤醒退避静默（ABANDONED）中的批、复位 attempt —— 管理页面「立即补传」按钮（§9.2）
  purgePending(): Promise<number>        // 隐私：清空未上报数据（INBOX/PENDING/INFLIGHT）；返回清除行数
  purgeAll(): Promise<number>            // 清空本地全部数据（含 SENT 历史与 batch 台账）；返回清除行数
  getDiagnostics(): Promise<Diagnostics>
  on(event: FlowTraceEventType, listener: (e: FlowTraceEvent) => void): () => void
    // 订阅任意对外事件类型（2026-11-30 P3 落地放宽：原只列 status|error，§9.3 概览卡需
    // queue-depth/upload/mode/error 实时刷新；token-request 仍为桥内部事件不透出）
  readonly inspect: TraceInspector       // 只读查询（管理页面/宿主自定义 UI 用，§2.3）
}
```

`FlowTraceEvent`：`{ type: 'status', started, authorization } | { type: 'queue-depth', depth, oldestPendingMs } | { type: 'upload', channel, ok, points, attempts, nextIntervalSec? } | { type: 'mode', mode, reason } | { type: 'geofence', id, event: 'enter'|'exit', tsMs } | { type: 'error', code, message, fatal? }`。
（`status` 变体 2026-11-30 P3 落地补：与 KMP `FlowtraceEvent.Status`（采集启停 + 授权态变化）对齐，原 union 漏列。）

### 2.2 默认配置（commonMain 唯一事实源）

配置默认值定义在 KMP `commonMain/config/`（与 01/04 文档参数一致）；TS 层镜像仅作类型提示，缺省字段由 KMP 兜底，双份常量静态且极小，漂移风险可接受：

```ts
const DEFAULT_SAMPLING: SamplingConfig = {
  modes: {
    STILL:   { intervalMs: 300_000, minDistM: 0   },
    WALK:    { intervalMs:  20_000, minDistM: 20  },
    RUN:     { intervalMs:  10_000, minDistM: 15  },
    BICYCLE: { intervalMs:  10_000, minDistM: 10  },
    VEHICLE: { intervalMs:   5_000, minDistM: 30  },   // 服务端可调 5~10s（data.nextUploadIntervalSec 间接调节）
  },
  lowBattery: { thresholdPct: 20, multiplier: 3, maxIntervalMs: 60_000 },
  accuracyDropM: 100,        // 精度劣于此值丢弃（例外：超过 10min 无保留点则收纳）
  motionConfirmCount: 2,     // 运动状态切换需连续 N 次原生信号确认（防抖）
  geofenceBoostRadiusM: 300, // 进入该半径提前提频（驾车档）
}
const DEFAULT_REALTIME: RealtimeConfig = {
  minIntervalSec: 30,        // 初始值；被服务端 data.nextUploadIntervalSec 覆盖，clamp [10,300]
  triggerPoints: 20,
  maxBatchPoints: 50,
  requestTimeoutMs: 10_000,
  backoffMs: [5_000, 30_000, 120_000, 600_000, 1_800_000],   // 指数退避 + ±20% 抖动
}
const DEFAULT_BACKFILL: BackfillConfig = {
  requireWifi: true, requireCharging: true,   // 与 AGENTS「WiFi/充电」一致，二者同时满足
  minBacklogPoints: 200, minBacklogAgeMs: 600_000,
  maxBatchPoints: 500, maxBatchBytes: 262_144,
}
const DEFAULT_QUEUE: QueueConfig = {
  maxAgeDays: 7, maxPoints: 100_000,     // 未上报行：7 天 / 10 万点 FIFO
  sentKeepHours: 72, sentMaxRows: 20_000 // SENT 历史行：72h / 2 万行（供管理页面查看，§4.2）
}
```

### 2.3 本地数据查询（TraceInspector，轨迹管理页面数据源）

```ts
export type LocalPointStatus = 'inbox' | 'pending' | 'inflight' | 'sent'
export interface LocalPointRow {
  id: string; sessionId?: string; taskId?: string
  tsMs: number; latE7: number; lngE7: number          // 量化整数，展示层 /1e7
  accuracyCm?: number; speedMps?: number; bearingDeg?: number; altitudeCm?: number
  source: number; flags: number
  status: LocalPointStatus
  batchId?: string; batchIdx?: number; sentAtMs?: number
}
export interface LocalBatchRow {
  batchId: string; channel: 'realtime' | 'backfill'
  status: 'open' | 'succeeded' | 'abandoned' | 'discarded'
  pointCount: number; attempts: number; lastError?: string   // "HTTP_429" / "NETWORK" / "HTTP_422"…
  createdAtMs: number; updatedAtMs: number
}
export interface QueueStats {
  inbox: number; pending: number; inflight: number; sent: number   // sent = 保留窗口内计数
  oldestPendingMs?: number; dbBytes: number
  mode: string; nextIntervalSec?: number
  lastSuccessAtMs?: number; lastError?: string
}
export interface TraceInspector {
  queryPoints(f?: { status?: LocalPointStatus[]; fromTsMs?: number; toTsMs?: number;
                    limit?: number; cursor?: string }): Promise<{ rows: LocalPointRow[]; nextCursor?: string }>
  getPoint(id: string): Promise<LocalPointRow | null>
  getBatch(batchId: string): Promise<LocalBatchRow | null>
  getQueueStats(): Promise<QueueStats>
}
```

查询走原生（SQLDelight，索引 `idx_point_status_ts`），`limit` 默认 200、上限 1000；**只读**，永不修改队列状态。结果行以 JSON 序列化过桥（§2.4）。

### 2.4 TurboModule 桥面（【决策 D21】）

TurboModule spec（codegen，`EventEmitter` 新架构直出）。方法全部 Promise；**复杂类型一律 JSON 字符串过边界**，K/N 导出头只出现「字符串/原语入参 + 回调协议」，ObjC/Swift 互操作面最小（该窄门面同时服务 §12 的原生 App 直连）：

```text
方法：
  initialize(configJson)  start(sessionId?,taskId?)  stop()
  addGeofence(json)  removeGeofence(fenceId)
  flush(channel?,force?)  purgePending():number  purgeAll():number
  getDiagnostics():string          inspectQueryPoints(f):string  getPoint(pointId):string
  getBatch(batchId):string         getQueueStats():string        // "null" 字面量 = 无此行
  resolveToken(requestId, token?)                                // 回应 token 请求（§2.5）
  iosRegisterBackgroundTasks():boolean   // 仅 iOS：宿主 AppDelegate 启动期调用（§10.6）；返回注册结果
  iosHandleLaunchOptions(json):boolean   // 仅 iOS：围栏冷启动交付（§10.4）；返回是否 location 触发拉起
                                         //（围栏事件由 CLLocationManager 自动重投，无需壳层二次投递）
事件：
  status / upload / mode / geofence / queue-depth / error / token-request
```

落地注记（2026-11-30 P3）：codegen 不对 ObjC 保留字改名，spec 参数避开 `id`（`fenceId`/`pointId`/`batchId`）；
事件载荷统一 `{type, payload}`（type 快筛 + 变体字段 JSON 字符串），Kotlin 侧 `emitOnEvent(ReadableMap)`、
ObjC 侧 `emitOnEvent:(NSDictionary *)`（codegen 基类提供回调机制，模块须继承 `NativeFlowtraceSpecBase`）。
JSON 序列化统一走 KMP 侧助手（`inspect/InspectJson.kt` 的成员扩展，K/N 导出为 ObjC 实例方法）——壳层不展开 K/N 集合类型。

`token-request` 为桥内部事件，由 JS 门面（`index.tsx`）消费并转调宿主 `tokenProvider`，不透出给宿主代码。JS 挂起期间事件丢弃——数据已落库，恢复后由 INBOX 回放补齐（无丢失语义，同旧设计）。

### 2.5 Token 桥

旧设计的 `tokenProvider` 是 JS 回调，原生侧无法直接调用 JS；改为**请求/响应桥**：

```text
KMP 上报需 token → AuthTokenGateway（commonMain 接口，RN 模块桥接实现）：
  缓存有效 → 直接用；
  否则 → 发 token-request(requestId) 桥事件
    → JS tokenProvider() → nativeModule.resolveToken(requestId, token)
    → suspendCancellableCoroutine 恢复；15s 超时按上报失败进退避
边界：JS 挂起（iOS 后台）退化为缓存 token；401 且无 JS 可响应 → 该批进退避等前台（§10.6）。
```

## 3. 分层与职责矩阵（【决策 D22】）

### 3.1 职责矩阵

| 能力 | KMP commonMain | androidMain | iosMain | RN(JS) |
|---|---|---|---|---|
| 定位流 | LocationEngine 接口 + 归一化（§8） | 缺省 LocationManager 引擎 | CoreLocation 引擎 | — |
| 运动状态 | 确认（迟滞）、速度推断兜底 | vendor 引擎 capability（如 GMS ActivityRecognition） | CoreMotion | — |
| 地理围栏 | PollingGeofenceSource 兜底 | vendor capability / GeofencingClient | CLCircularRegion | — |
| 采集落库 | **修复直接写 INBOX**（SQLDelight） | （驱动） | （驱动） | — |
| 采样判定 | Sampler 状态机（§3.2） | — | — | — |
| 组批/编码/上报 | BatchAssembler + Wire/Delta/GZIP + Ktor | — | — | — |
| 双通道调度 | DualChannelScheduler（§5） | — | — | — |
| 后台调度 | `runBackfillRound()` 入口 | 前台服务 + WorkManager（**进程内直调，不再 headless JS**） | BGTask + 后台 URLSession | — |
| 队列存储 | SQLDelight（§4） | android-driver | native-driver | — |
| token | AuthTokenGateway 接口 | 桥实现 | 桥实现 | tokenProvider 回调（§2.5） |
| 权限 UX | 状态检查与降级 | 状态查询 | 状态查询 | 授权请求 UX（不变） |
| 管理页面 | — | — | — | `./ui`（§9，不变） |

旧组件 → 新归属对照：`core/Sampler.ts` → `commonMain/sampling/`；`core/UploadScheduler.ts` → `commonMain/scheduler/`；`storage/Queue.ts + InMemoryQueue` → `commonMain/queue/`；`transport/Encoder.ts` → `commonMain/protocol/`（Wire+Delta）+ GzipCodec；`transport/Uploader.ts` → `commonMain/transport/`（Ktor）；`location/*` → §8；Android Room 队列与 iOS sqlite3 手封 → SQLDelight 单实现（**两大块双实现删除**）。

### 3.2 Sampler 判定规则（core 逻辑，commonMain）

对每个 INBOX 点 `p`（按 ts 升序，维护 `lastKept`）：

```text
if p.accuracy > accuracyDropM and (lastKept 距 p < 10min):  DROP            # 精度差且不缺点
if p.flags 有 FORCED/ENTER_RADIUS/EXIT_RADIUS:              KEEP, flags 透传
mode = 确认后的当前运动模式（连续 motionConfirmCount 次一致才切换）
prof = modes[mode]（低电量: interval = min(interval × multiplier, maxIntervalMs)）
if lastKept == null:                                        KEEP
if p.ts - lastKept.ts >= prof.intervalMs
   and distM(p, lastKept) >= prof.minDistM:                 KEEP
else:                                                       DROP
KEEP 后: lastKept = p; 若本次为模式切换后首点 → flags |= MOTION_CHANGE
```

- `distM` 用 haversine（本地实现，与后端 GeoMath 同公式）。
- 围栏事件（enter/exit）：引擎事件直达 commonMain，**对应时刻最近的 INBOX 点强制 KEEP 并打 flag**（无 INBOX 点则触发一次引擎 `singleFix()` 补点）；enter 同时触发实时上报（关键点优先）与提频（`geofenceBoostRadiusM` 内切 VEHICLE 档、退出恢复）。

### 3.3 关键机制：采集 inbox 与 INBOX 回放

定位修复由引擎（§8）直接写队列表（`status=INBOX`），并节流（≤1 次/秒）通知 JS（仅状态展示用，不承载数据）。相对旧设计（D10），JS 挂起**不再影响主链路**：采样、组批、编码、上报全部在原生进程内运行。INBOX 回放规则保留，用于**宿主进程重启**场景：恢复后对积压 INBOX 按同一规则回放判定（以 `lastKept` 虚拟游标顺序扫描），采样语义与在线时一致。模式切换由 commonMain Sampler 直接驱动引擎 `applyProfile()`，无跨语言同步。

### 3.4 并发模型

- 单进程单例 `FlowtraceClient`，内部 scope = `SupervisorJob + Dispatchers.Default`；真正阻塞的 IO（SQLDelight 调用）走其 coroutines 扩展（天然 suspend）。
- iOS `CLLocationManager` 等主线程框架固定在 `Dispatchers.Main`（K/N Apple 目标开箱即用）调度回调。
- 取消/超时用 `withTimeout` / `coroutineScope` 结构化传播；后台入口（FGS/WorkManager/BGTask）在各自协程内调 `runBackfillRound()`，不新建线程原语（AGENTS 并发约定同样适用于 SDK）。

## 4. 本地队列（commonMain queue/，SQLDelight）

### 4.1 Schema（`.sq` 文件，单实现双端；列名即 DDL）

```sql
CREATE TABLE point (
  id          TEXT PRIMARY KEY,      -- 本地 UUIDv7（仅行标识，不参与服务端身份）
  session_id  TEXT, task_id TEXT,
  ts          INTEGER NOT NULL,      -- epoch ms
  lat_q       INTEGER NOT NULL, lng_q INTEGER NOT NULL,
  accuracy_cm INTEGER, speed_mps REAL, bearing_deg INTEGER, altitude_cm INTEGER,
  source      INTEGER NOT NULL DEFAULT 3,   -- LocationSource
  flags       INTEGER NOT NULL DEFAULT 0,
  status      INTEGER NOT NULL DEFAULT 0,   -- 0 INBOX / 1 PENDING / 2 INFLIGHT / 3 SENT
  batch_id    TEXT, batch_idx INTEGER,
  sent_at     INTEGER,                      -- status=SENT 时写（上报成功时刻）
  created_at  INTEGER NOT NULL
);
CREATE INDEX idx_point_status_ts ON point(status, ts);
CREATE INDEX idx_point_batch     ON point(batch_id);
CREATE INDEX idx_point_sent_at   ON point(sent_at) WHERE status = 3;   -- SENT 淘汰扫描（partial index 为 SQLite 原生能力）

-- 本地批台账（§4.3 维护；轨迹管理页面「补报诊断」数据源）
CREATE TABLE batch (
  batch_id    TEXT PRIMARY KEY,
  channel     INTEGER NOT NULL,             -- 1 realtime / 2 backfill
  status      INTEGER NOT NULL,             -- 1 OPEN(组批/重试中) / 2 SUCCEEDED / 3 ABANDONED(退避耗尽静默) / 4 DISCARDED(422 毒丸)
  point_count INTEGER NOT NULL,
  attempts    INTEGER NOT NULL DEFAULT 0,
  last_error  TEXT,
  created_at  INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
CREATE INDEX idx_batch_status ON batch(status, updated_at);

CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
-- meta keys: lastSuccessTsMs, nextIntervalSec, motionMode, sessionId, schemaVersion, bootedAtMs
```

存储统一为 **SQLDelight**（旧设计的 Android Room + iOS sqlite3 C API 双实现删除）：`android-driver` / `native-driver` 双驱动、同一 `.sq` schema；迁移按 `meta.schemaVersion` 编号迁移（SQLDelight migrations）执行。

### 4.2 FIFO 淘汰

淘汰跑在 commonMain（批处理事务内），三类行各自独立：

- **未上报行（INBOX/PENDING）**：`DELETE WHERE created_at < now − maxAgeDays×86400e3` → 若 `COUNT > maxPoints` 按最老超额删除（`status=INFLIGHT` 的行**豁免**，防止删掉传输中的批成员破坏批不变式）。
- **已上报行（SENT）**：更短的独立窗口——`sent_at < now − sentKeepHours×3600e3` 删除；SENT 行数超 `sentMaxRows` 按最老超额删除。**成功不立即删行**是为了轨迹管理页面能展示「是否已上报」（§9）；SENT 行不参与上报路径（组批只取 `status=1`），无性能影响。
- **batch 台账行**：`updated_at < now − 7×86400e3` 删除。

### 4.3 批分配不变式（幂等根基，02 §7）

```text
组批（事务）:
  rows = SELECT * FROM point WHERE status=1 ORDER BY ts ASC LIMIT N      -- N=通道批上限
  对 rows 按 ts 顺序赋 batch_idx = 0..n-1，batch_id = 新 UUIDv7（若行已带 batch_id 则复用：重试场景）
  UPDATE rows SET status=2
  UPSERT batch(batch_id, channel, status=1 OPEN, point_count=n)          -- 本地批台账
编码: BatchEncoder(rows 按 batch_idx 排序)      # 重试输出与首次完全一致的字节
成功: UPDATE rows SET status=3 SENT, sent_at=now；batch.status=SUCCEEDED
失败: UPDATE rows SET status=1（batch_id/idx 保留）；batch.attempts+=1、last_error，回 OPEN 待退避重试
退避耗尽: batch.status=ABANDONED（点行保持 PENDING，等网络变化/前台/手动 flush 唤醒后回 OPEN）
确定性失败(422): 点行删除；batch.status=DISCARDED、last_error=HTTP_422（不再重试）
崩溃恢复（启动时）: UPDATE point SET status=1 WHERE status=2（batch_id 保留）；batch OPEN 行同步复位
```

该不变式保证：同一批字节重试可重放（服务端幂等零副作用）；崩溃后重组批沿用原 batch_id（pointId 派生稳定，D3）。仅当本地库整体丢失（卸载重装/清数据）才可能产生跨 ID 重复，由服务端清洗规则吸收（01 §9 R8）。SENT 行仅作展示保留，组批只取 `status=1`，不影响不变式与上报行为。

## 5. 双通道调度（commonMain scheduler/）

### 5.1 实时通道

触发条件（任一，去抖 1s）：

| # | 条件 | 说明 |
|---|---|---|
| T1 | `now − lastSuccess ≥ 当前 intervalSec` 且有 PENDING 新点 | intervalSec 初值 30，被 200 响应的 `data.nextUploadIntervalSec` 覆盖（clamp [10,300]） |
| T2 | 新 PENDING 点数 ≥ `triggerPoints`（20） | |
| T3 | 模式切换（确认后） | 该点已带 MOTION_CHANGE |
| T4 | 围栏 enter 事件 | 立即（关键点优先） |

执行：取最老 ≤50 点组批 → 编码 → `POST`（timeout 10s）→ 成功将批内点标 `SENT`（§4.3）、更新 `lastSuccess`/`intervalSec`、事件上报；失败按 `backoffMs[attempt] × (1±0.2 jitter)` 退避，**attempt 计数与补传通道相互独立**（实时失败不阻塞补传，反之亦然）。退避耗尽（5 次）批置 `ABANDONED` 静默：等待网络变化/前台切换/手动 `flush()` 唤醒并复位 attempt。

### 5.2 补传通道

准入：`requireWifi && requireCharging`（NetworkMonitor/PowerMonitor expect/actual，§5.3）且（`backlog ≥ minBacklogPoints` 或 `最老 PENDING ≥ minBacklogAgeMs`）。循环：每次取最老 ≤500 点 / ≤256KB（编码后断言）组批上传，串行直至清空或被实时通道触发抢占（补传批完成当前批后让路，两通道对队列的取数区间天然不重叠——实时通道只取它自己组的新批，补传从最老开始）。

手动补报：`flush('backfill', { force: true })` 跳过 WiFi/充电与积压准入（用户明确要求时立即补传），保持单批上限与串行节奏；网络不可用时照常失败进退避。管理页面「立即补传」即走此路径（§9.2）。

### 5.3 后台执行矩阵（风险 R1）

| 能力 | Android | iOS |
|---|---|---|
| 持续采集 | 前台服务（`foregroundServiceType=location`，常驻通知，androidMain 独占持有） | `UIBackgroundModes=location`（需 Always 授权；WhenInUse 时后台采集受限，SDK 发 `error(fatal=false)` 提示；§10.2/§10.3） |
| 实时上报 | FGS 进程内协程持续有效 | 前台有效；进入后台用一次 ~30s 的后台任务尽量完成在途批，未完成按失败退避（§10.6） |
| 补传 | 路径 A：FGS 存活时进程内循环直接跑；路径 B：WorkManager worker（约束 WiFi+充电，周期 ≥15min）进程内直调 `runBackfillRound()`——**不再经 headless JS**（相对旧设计的简化） | 前台/后台短窗口每轮 ≤2 批；`BGProcessing`（WiFi+充电约束）+ `BGAppRefresh` 机会性补跑；**残余积压待下次前台会话清空**（产品约束，明示；§10.6） |
| 围栏 | vendor capability（HMS/GMS）或 PollingGeofenceSource（§8.5） | CLCircularRegion（§10.4） |

## 6. 传输与上报

### 6.1 Uploader（commonMain transport/）

- Ktor Client（Android okhttp 引擎 / iOS darwin 引擎）+ `Authorization: Bearer(await tokenGateway.token())`（§2.5）；401 → 重新取 token 重试一次；403(`DEVICE_DISABLED`) → 停通道、事件 `error(fatal=true)`；429 → 按 `Retry-After` 挂起实时通道；422 → 整批放弃（点行删除、batch 标 `DISCARDED` + 指标，02 §9 语义，管理页面标红展示）；网络异常/5xx → 退避。
- 请求体 = GZIP 编码后的批字节，手动设置 `Content-Encoding: gzip` 头（**不经** Ktor ContentEncoding 插件，字节可控、三端可测）；服务端有头即解压（04 §1，可选项）。
- 每次结果发 `upload` 事件并累计到 `Diagnostics`（成功率、attempt 分布、字节数）——用于运营对账「上报成功率 >99%」。

### 6.2 动态调速

每次 200 响应解析信封 `data.nextUploadIntervalSec`，clamp [10,300] 后覆盖本地 `intervalSec` 并持久化到 `meta`（§4.1）；实时通道 T1 触发条件随之调节（04 §2 语义对齐）。

### 6.3 编码链与三端一致性

- **Protobuf**：Wire gradle 插件 `sourcePath { srcDir("../../proto/") }` 直接消费 `proto/trace.proto`（`sint64` zigzag / `uint32` flags 均支持；`java_multiple_files` 等 JVM option 被忽略，无影响）；生成代码在 `build/`，不入库。
- **Delta**：`DeltaCodec` commonMain 纯 Kotlin，逐条实现 02 §4 规范（首点 delta 全 0、链式增量、排序前置断言）。
- **GZIP**：`GzipCodec` expect/actual——Android `java.util.zip` / iOS K/N `platform.zlib` cinterop（备选：korlibs 纯 K deflate，若 cinterop 受阻）。
- **一致性口径**：以 `proto/testdata/v1` golden vectors（02 §8）为锚，SDK commonTest 直接读取；一致性断言落在 **pre-gzip protobuf 字节**（`sha256ProtobufRaw`）+ 解码语义 + pointId，**不比对 gzip 字节**（各 GZIP 实现的 OS 字节/压缩级别不同，属传输层兼容而非一致性，RFC 1952 兼容即可）。三方对拍：KMP 编码器 / 后端 Kotlin 解码器 / python 工具（`gen-and-upload.py --dry-run` 同源逻辑）。

## 7. 隐私与权限

| 场景 | 行为 |
|---|---|
| 初始化 | `start()` 检查定位授权；iOS 后台采集需 `Always`（`WhenInUse` 时正常前台采集，后台受限并明确事件告知；§10.2） |
| 撤回授权（系统事件） | commonMain 监听平台授权变更 → 立即 `stop()`；`purgeOnRevoke=true` 时调 `purgePending()`（删队列表全部未上报行），已上报数据由服务端 `DELETE /v1/users/{id}/traces` 负责（宿主 App 触发） |
| 本地 SENT 历史 | 已上报数据的本地副本（72h/2 万行窗口自动淘汰，§4.2）；`purgeAll()` 立即清除；宿主调用服务端删除 API 后可自行决定是否 `purgeAll()` |
| 业务删除 | 宿主 App 调服务端删除 API；SDK 无需参与 |
| 诊断数据 | `getDiagnostics()` 只含计数与状态，不含坐标 |

权限请求 UX 仍在 JS/宿主层（§3.1）；KMP 侧只做状态检查、降级与撤回监听。

## 8. 定位引擎抽象（【决策 D23/D24】）

### 8.1 接口与数据契约（commonMain）

```kotlin
interface LocationEngine {
  val id: String                          // "location-manager"（缺省）/ "gms" / "baidu" / "amap" / "huawei" / "corelocation"
  val coordSystem: CoordSystem            // 引擎原生输出坐标系（§8.2）
  val capabilities: Set<Capability>       // GEOFENCE（是否自带围栏能力，§8.5）
  fun fixes(profile: SamplingProfile): Flow<LocationFix>
  suspend fun singleFix(): LocationFix?   // 围栏触发补点（§3.2）
  fun applyProfile(profile: SamplingProfile)  // 运行中随运动模式切换调参
}

enum class CoordSystem { WGS84, GCJ02, BD09LL }
enum class Capability { GEOFENCE }

data class SamplingProfile(intervalMs: Long, minDistM: Int, accuracyTier: AccuracyTier)
data class LocationFix(ts, latQ, lngQ, accuracyCm, speedMps?, bearingDeg?, altitudeCm?,
                       source: LocationSource, sourceCoordSystem: CoordSystem)
```

分层原则：**core 持有全部策略**（动态采样/低电量倍率/模式切换后算出最终 interval/dist，传入引擎），vendor 适配器只做机制映射——原 D10「策略可独立于平台机制演进」的意图在 KMP 中保留。通用装饰器也在 commonMain：`MinDistanceFilter(engine, minDistM)`（百度/高德无原生距离过滤，§8.4）、`FallbackLocationEngine(primary, secondary)`（§8.3 降级链）。

### 8.2 坐标系归一化（【决策 D24】）

| 引擎 | 原生输出 | 归一化 |
|---|---|---|
| 高德（Android） | **GCJ-02**（合规，无 WGS84 输出选项） | GCJ-02 → WGS-84 |
| 百度 | BD-09（可请求 gcj02 输出） | 选 gcj02 输出 → 一跳转换 |
| GMS / HMS / LocationManager / CoreLocation | WGS-84 | 不转换 |

- 归一化器在 **commonMain 纯 Kotlin**（公开算法：GCJ-02↔WGS-84 迭代反算，误差 1~2m；BD-09 经 GCJ-02 两跳）；内置中国大陆范围判定，界外坐标直通（界外引擎输出本就是 WGS-84）。采样最小距离 ≥10m，转换误差可接受。
- **在写 INBOX 队列之前归一化** → 队列 schema、proto、golden vectors、服务端全部零改动；轨迹全程单一坐标系，巡检点半径判定不出现百米级漂移。协议条款见 02 §2（本次同步增补）：「上报坐标一律 WGS-84 ×1e7；端侧坐标系由 SDK 归一化，业务侧不感知」。

### 8.3 模块布局与注册/解析/降级链

**不用 flavor / missingDimensionStrategy**（污染宿主维度匹配、多库冲突），用**依赖倒置 + 按需选装模块**实现「构建时选择、产物最小化」：

```text
flowtrace-sdk/                # core：接口 + 归一化器 + 降级链；零 vendor 依赖（play-services-location 也不进 core）
├── androidMain 缺省引擎       # LocationManagerEngine（系统 API，零第三方依赖，全设备可用）
└── iosMain 缺省引擎           # CoreLocationEngine
flowtrace-location-gms/       # FusedLocationProvider + ActivityRecognition + GeofencingClient
flowtrace-location-baidu/     # BaiduLocSDK
flowtrace-location-amap/      # AMapLocationClient
flowtrace-location-huawei/    # com.huawei.hms:location（FusedLocation + Geofence capability）
```

宿主构建时选装 = 依赖声明，最终 App 只打进一个 vendor SDK（各 2~8MB 的大头全部可选）：

```kotlin
// 宿主 android build.gradle 选一
implementation("dev.yidafu.flowtrace:flowtrace-location-amap:0.1.0")
```

注册与解析：

- **自注册**：vendor 模块经 Jetpack App Startup `Initializer`（manifest provider 声明）在启动时向 `LocationEngineRegistry` 注册引擎工厂，宿主零代码接入。
- **解析顺序**：`config.locationProvider` 显式指定 > Registry 首个自注册引擎 > 平台缺省引擎（Android LocationManager / iOS CoreLocation）。
- **降级链**：`FallbackLocationEngine` 统一实现——主引擎初始化失败/持续无定位 → 回退缺省引擎，恢复后切回。典型组合：华为设备 `huawei → LocationManager`；选装高德的三星设备 `amap → LocationManager`。
- **配置错误可诊断**：`locationProvider` 指向未选装引擎 → 启动发 `error(fatal=false)` 事件并走降级链。

### 8.4 适配器职责矩阵

| 引擎模块 | SDK 坐标系输出 | interval 映射 | 距离过滤 | 后台约束 | 围栏能力 |
|---|---|---|---|---|---|
| `flowtrace-location-gms` | WGS-84 | FusedLocationProviderCallback（随模式 interval/优先级） | `setSmallestDisplacement` | 运行于 core FGS 内 | GeofencingClient（上限 100） |
| `flowtrace-location-baidu` | 请求 gcj02 输出 | `setScanSpan` | 无原生 → `MinDistanceFilter` | 关闭自带 service/通知，运行于 core FGS | 无 → §8.5 解析 |
| `flowtrace-location-amap` | GCJ-02 | `setInterval` | 无原生 → `MinDistanceFilter` | 关闭 `enableForegroundService`，运行于 core FGS | 无 → §8.5 解析 |
| `flowtrace-location-huawei` | WGS-84 | `LocationRequest.setIntervalMillis` | `setMinUpdateDistanceMeters` | `setForegroundMode` 于 core FGS 内 | HMS Geofence capability（上限以 HMS 文档为准） |

- **API key 归宿主**：manifest meta-data（百度 AK / 高德 key）、`agconnect-services.json`（HMS）；SDK 不碰密钥。
- **前台服务归 core 独占**：所有适配器必须运行在 androidMain FGS 内，禁用 vendor SDK 自带的 service/通知（各 SDK 均有开关）。

### 8.5 运动识别与地理围栏的能力注册

vendor SDK 只替换**定位修复流**；运动与围栏走能力注册（Registry 同构三张表）：

- **MotionSource 解析链**：vendor capability（gms 模块 ActivityRecognition）> 平台 actual（iOS CoreMotion）> `SpeedInferenceMotionSource`（commonMain 速度分档推断，阈值与 §10.3 降级规则对齐；无 GMS 设备即走此路）。
- **GeofenceSource 解析链**：vendor capability（HMS/GMS 围栏）> 平台 actual（iOS CLCircularRegion）> `PollingGeofenceSource`（commonMain 软件围栏：基于定位流判距，兜底无 GMS 设备；enter/exit 语义同 §5.1-T4，建议上限 ≤20）。
- 事件语义不变：运动过渡作为 §3.2 `motionConfirmCount` 确认源；围栏 enter 强制 KEEP + FLAG_ENTER_RADIUS + 实时上报。

### 8.6 iOS 范围

P 阶段 iOS 仅 CoreLocation（CLLocationManager 输出 WGS-84，偏移只存在于地图显示层）。`LocationEngine` 为 common 接口，高德/百度 iOS 定位 SDK（AMapLocationKit 等，需 cinterop/ObjC 桥接）作为后续按需扩展；HMS 无 iOS SDK。

## 9. 轨迹管理页面（FlowTraceManagerScreen，可选 UI 子入口）

面向巡检员/运维的本地轨迹管理页面：查看本地点及其**上报状态**、手动补报、点详情、MapLibre 地图展示。**纯本地**——只读本地队列 + 触发既有动作 API，不发网络请求、不引入任何服务端改动。本节自旧版原样保留（实现载体不变，仍为 TS）。

### 9.1 构建隔离与集成方式

- 独立子入口：`import { FlowTraceManagerScreen } from 'react-native-flowtrace/ui'`（package.json `exports` 分离），主入口零 UI 依赖；`@maplibre/maplibre-react-native` 为 peerDependency，宿主集成 UI 时自行安装。
- 定位为调试/运维工具：建议宿主仅在 debug 构建、或生产 feature flag + 门禁（密码/生物识别，宿主实现）下挂载（如 `navigation.navigate('FlowTraceManager')`）。
- Props：

```ts
export interface FlowTraceManagerScreenProps {
  mapStyle?: string | object      // MapLibre style URL/JSON；默认 OSM raster demo 样式
  defaultRangeMs?: number         // 列表/地图默认时间窗，默认 24h
  maxMapPoints?: number           // 地图单窗口点数上限，默认 5000（超出提示收窄时间窗）
  header?: React.ReactNode        // 宿主自定义头部（标题/返回按钮）
}
```

### 9.2 页面结构（三 Tab）

**概览**（数据：`inspect.getQueueStats()` + 事件流实时刷新）

- 统计卡：INBOX / PENDING / INFLIGHT / SENT（窗口内）计数、最老积压时长、库体积、当前采样模式、`nextIntervalSec`、最近上报结果（成功时间/错误摘要）。
- 动作按钮：
  - 「立即上报」→ `flush('realtime')`
  - 「立即补传」→ `flush('backfill', { force: true })`（跳过 WiFi/充电准入；进行中显示进度 = 已完成批数 / 剩余 PENDING 点数）
  - 「清空本地数据」→ `purgeAll()`，二次确认（不可恢复）
- 失败批摘要（`batch.status = ABANDONED / DISCARDED`）：批数、最近 `last_error`；点击跳列表按状态过滤。

**列表**（数据：`inspect.queryPoints()`，FlatList + 游标分页，`limit=200`）

- 过滤：状态 chips（全部 / 未上报=INBOX+PENDING / 上报中=INFLIGHT / 已上报=SENT）+ 时间范围（1h / 24h / 7d / 自定义，与地图共享）。
- 行摘要：时间 `HH:mm:ss`、坐标（度，6 位小数）、状态徽标、来源/精度/速度；`flags` 非零时角标图标（围栏进/出、运动切换）。
- 点击行 → **详情弹层**（PointDetailSheet）：全字段表——本地 id、ts（毫秒+本地时区）、量化坐标与度坐标、accuracy/speed/bearing/altitude、source、`flags` 逐位解析徽标、sessionId/taskId、`batchId` + `batchIdx`、`sentAtMs`；所属批信息（`inspect.getBatch()`）：通道、`attempts`、`last_error`、批状态（SUCCEEDED/ABANDONED/DISCARDED 着色）；「在地图上查看」→ 切地图 Tab 并 `flyTo`。

**地图**（TraceMapView，MapLibre）

- 数据：当前过滤条件下的点 → 内存构建 GeoJSON `FeatureCollection` → `ShapeSource`；`CircleLayer` + 聚合（点数 > 1000 时 `cluster: true`、clusterRadius 40px，点击聚合数字展开）。
- 状态配色（图例常驻）：INBOX `#9E9E9E` 灰 / PENDING `#F57C00` 橙 / INFLIGHT `#1976D2` 蓝 / SENT `#388E3C` 绿。
- 可选轨迹连线：按 `sessionId` 分组、时间序连接窗口内 SENT+PENDING 点的 `LineLayer`（开关，默认关）。
- 交互：点击 marker → 详情弹层；与列表共享过滤状态。
- 性能：单窗口 ≤ `maxMapPoints`（默认 5000），超出截断并提示收窄时间范围。

### 9.3 数据流与性能

- UI **只经** `ft.inspect`（只读）与 `flush/purgeAll`（动作），不触碰队列内部状态机；查询走 SQLDelight 索引 `idx_point_status_ts`（200 行 < 10ms），结果一次序列化过 bridge（D21 管理面例外，§2.3）。
- 概览卡订阅 `queue-depth` / `upload` / `mode` / `error` 事件实时更新，无需轮询；列表与地图共享同一查询结果缓存（UI 层，TTL 5s + 下拉强制刷新）。
- 页面卸载即停查询；不持有任何写锁，不影响上报链路。

### 9.4 隐私与安全

- 页面所有坐标均来自本地队列；不新增采集、不上传任何页面数据。
- 生产集成建议：feature flag 控制入口 + 宿主门禁；「清空本地数据」双确认；详情支持一键复制量化坐标（调试排障）。
- 页面不请求定位授权（采集授权仍由 `start()` 流程管理）。

## 10. iOS 平台专项

> 业务语义自旧版 §10 原样保留；实现载体从 ObjC 类改为 **iosMain Kotlin**（平台框架经 K/N interop 调用），ObjC 只剩 turbo-module 转发薄壳。KMP framework 静态导出（§10.8）。

### 10.1 模块结构（iosMain Kotlin + ObjC 薄壳）

| iosMain 类 | 职责 |
|---|---|
| `FlowtraceLocationEngineIos` | `CLLocationManager` 生命周期与随模式参数切换（§10.3）、单次定位、采集 inbox 直接落库（§3.3） |
| `FlowtraceMotionIos` | `CMMotionActivityManager` 过渡事件（confidence < medium 不计数，§10.3） |
| `FlowtraceGeofenceIos` | `CLCircularRegion` 注册与事件（§10.4） |
| `FlowtraceBackgroundIos` | `BGTaskScheduler` 注册/提交、后台窗口、后台 URLSession（§10.6） |
| `FlowtraceNetworkIos` / `FlowtracePowerIos` | `NWPathMonitor` / `UIDevice` battery（§5.2 准入，§10.7） |
| `ios/Flowtrace.mm`（ObjC 薄壳） | TurboModule spec 转发 + 事件桥 + token 桥；零业务逻辑 |

事件回 JS：经桥面 emitter 推采集入库通知（节流 ≤1 次/秒，§3.3）、`geofence`、`mode`、`error` 等；JS 挂起期间通知丢弃——数据已落库，恢复后由 INBOX 回放补齐。

### 10.2 权限、授权与系统能力降级

宿主 `Info.plist` 清单（SDK README 提供集成说明）：

| Key | 用途 |
|---|---|
| `NSLocationWhenInUseUsageDescription` | 前台采集必需 |
| `NSLocationAlwaysAndWhenInUseUsageDescription` | 后台连续采集 + 围栏 |
| `NSMotionUsageDescription` | `CMMotionActivityManager` 运动识别（被拒时降级为速度推断，§8.5/§10.3） |
| `UIBackgroundModes` | `location` / `fetch` / `processing` |
| `BGTaskSchedulerPermittedIdentifiers` | `dev.yidafu.flowtrace.refresh`、`dev.yidafu.flowtrace.backfill`（§10.6） |

授权流程（`start()` 内）与降级规则：

- **两段式 Always**：先 `requestWhenInUseAuthorization` 保证前台采集可用；后台采集再 `requestAlwaysAuthorization`。iOS 常以「暂定 Always」授予（行为等同 WhenInUse，系统稍后引导用户确认升级）——SDK 以 `authorizationStatus` 为准动态切换，不假设一次到位。
- `allowsBackgroundLocationUpdates` **仅在 Always + `UIBackgroundModes: location` 齐备时置 YES**，否则置 NO（条件不满足时置 YES 会直接 crash）。
- **围栏仅 Always 可用**：未授权时 `addGeofence` 返回 `GEOFENCE_UNAVAILABLE`；WhenInUse → Always 升级后自动补注册。
- **「精确位置」开关关闭**（系统 reduced accuracy）：回调精度劣化至公里级，持续命中 `accuracyDropM` 丢弃规则（仅 10min 兜底例外留极稀疏点）；发一次性 `error(fatal=false)` 事件提示宿主引导开启。
- **低功耗模式**（`isLowPowerModeEnabled`）：等同 `lowBattery` 分支（间隔 ×3），与电池电量阈值取更严者。
- 授权变更监听（`didChangeAuthorizationStatus`）：被拒/受限 → 立即 `stop()` + `purgePending()`（§7 撤回授权语义）；升级 Always → 自动启用后台采集与围栏。

### 10.3 定位与运动映射（CLLocationManager 随模式切换）

iOS 无「每 N 秒回调」语义：采样 interval 映射为 `distanceFilter` + `pausesLocationUpdatesAutomatically`，`activityType` 供系统省电优化：

| 模式 | desiredAccuracy | distanceFilter | activityType | 备注 |
|---|---|---|---|---|
| STILL | HundredMeters | — | Other | 停用连续定位，改 `startMonitoringSignificantLocationChanges`（百米级、极省电；回调后临时起一次精确定位补点） |
| WALK | NearestTenMeters | 20m | Fitness | |
| RUN | NearestTenMeters | 15m | Fitness | |
| BICYCLE | NearestTenMeters | 10m | Fitness | |
| VEHICLE | Best | 30m | AutomotiveNavigation | |

- `showsBackgroundLocationIndicator = YES`（状态栏蓝胶囊，合规要求）；STILL ↔ 其他模式互切即 SLC/连续定位切换，由 commonMain Sampler 经 `applyProfile()` 驱动（§3.3）。
- **运动识别**：`CMMotionActivityManager.startActivityUpdates` 过渡事件作为 §3.2 `motionConfirmCount` 确认源，**confidence < medium 的过渡不计数**（防误抖）。权限被拒时降级：按 `speedMps` 分档推断模式（阈值常量与 Android ActivityRecognition 过渡语义对齐），并发一次性 `error` 事件告知。

### 10.4 地理围栏（CLCircularRegion）

- **上限 20 个/App**（GMS GeofencingClient 为 100，§8.4）：`addGeofence` 超限返回 `GEOFENCE_LIMIT_EXCEEDED`，P 阶段以「巡检点 ≤20」为产品约束明示，不做静默淘汰。
- 半径经验上 ≥100m 才可靠（系统不承诺过小半径的触发）；`notifyOnEntry/Exit` 双向注册，事件语义与 §3.2 / §5.1-T4 不变。
- 进程被杀/系统重启后区域监控由系统恢复；围栏触发可**拉起被杀的 App**（launchOptions 冷启动交付）——宿主 AppDelegate 调 `iosHandleLaunchOptions(json)` 桥方法转发（README 集成项），走「INBOX 回放 + 实时上报」标准路径。

### 10.5 本地队列（SQLDelight native driver）

- `native-driver`（底层系统 sqlite3）：单连接 + 专用协程调度（替代旧「串行 dispatch queue」设计）；WAL/journal 由 driver 配置。
- Schema 与 §4.1 完全同构（同一 `.sq`，partial index 原生支持）；迁移按 `meta.schemaVersion` 编号迁移执行，与 Android driver 共用同一套迁移脚本。
- 事务边界与 §4.3 一致（SQLDelight `transaction {}` 对应写事务串行化）；预编译语句由生成代码内置复用。
- 崩溃恢复 = WAL 自愈 + §4.3 `status=2` 复位语句启动时执行一次，无平台差异。

### 10.6 后台调度与补传（BGTask + 后台 URLSession）

- **`BGAppRefreshTask`**（`…refresh`）：机会性唤醒，跑一轮「实时通道补投 + INBOX 回放」，完成即 `setTaskCompleted`；预算由系统控制（典型每日数十次），不做重补传。
- **`BGProcessingTask`**（`…backfill`，`requiresNetworkConnectivity + requiresExternalPower`）：与补传准入（WiFi+充电）**语义天然一致**；唤醒后 iosMain 进程内直调 `runBackfillRound(maxBatches=2)`（不再经 bridge/headless JS），**每次任务 ≤2 批**（预算友好，§5.3 约束）。
- **注册时序硬约束**：BGTask launch handler 必须在宿主 `didFinishLaunching` 返回前注册——turbo-module 按需初始化无法自行满足 → `iosRegisterBackgroundTasks()` 由宿主 AppDelegate 显式调用（README 集成项）。未注册时后台补传不可用，仅剩前台路径，启动时发 `error(fatal=false)` 告知。
- **进入后台**：监听 `applicationDidEnterBackground` → `beginBackgroundTask`（~30s）尽力完成在途批；未完成按失败退避。
- **后台 URLSession 限用于补传通道**（§5.3）：后台窗口大批传输用 background `NSURLSession`（iosMain Kotlin 经 K/N Foundation interop 持有）；批字节由 commonMain 编码产出（D22 单一编码实现）。后台会话回调时 JS 可能已挂起 → **原生按 §4.3 不变式直接收尾**（点行标 SENT、batch 台账更新），事件缓存待 JS 恢复补发；`data.nextUploadIntervalSec` 解析与 clamp（[10,300]，§6.2）同在该回调完成。App 冷启动时 `handleEventsForBackgroundURLSession` 需宿主转发给 SDK（README 集成项）。token 不可用时该批进退避（§2.5 边界）。

### 10.7 平台差异对照（产品与测试口径）

| 维度 | Android | iOS |
|---|---|---|
| 持续采集 | 前台服务（常驻通知） | 后台 location 模式（Always，状态栏胶囊） |
| 实时上报（后台） | FGS 协程持续有效 | 仅 ~30s 后台短窗口，未完成进退避 |
| 补传 | WorkManager 周期 ≥15min（可预期，进程内直调） | BGTask 机会性（时机不可承诺，R1） |
| 围栏上限 | GMS 100 / HMS 以文档为准 / 软件围栏建议 ≤20 | 20 |
| 运动识别 | GMS ActivityRecognition（无 GMS → 速度推断，§8.5） | CMMotionActivityManager（可被拒 → 速度推断降级） |
| WiFi 判定 | 可区分计费/非计费 | NWPathMonitor 仅接口类型，粒度粗 |
| 积压恢复 | 离线 24h 恢复零丢失（§11） | 后台 8h 基线（§11），残余待前台清空（R1） |

### 10.8 podspec 与工程配置（vendored XCFramework）

- `FlowtraceKit.xcframework` 由 `./gradlew :flowtrace-sdk:assembleFlowtraceKitXCFramework` 产出（**static framework**，`isStatic = true`，`export(dev.yidafu.flowtrace.sdk)` 仅导出门面包），拷入 `sdk/react-native-flowtrace/ios/Frameworks/`（gitignore，不入库）；缺失时由 podspec `prepare_command` 预构建脚本触发（需本机 gradle），或宿主 Podfile `pre_install` 钩子兜底。
- `Flowtrace.podspec`：`vendored_frameworks "ios/Frameworks/FlowtraceKit.xcframework"` + ObjC 转发薄壳 source_files；deployment target 跟随 RN（`min_ios_version_supported`）。系统框架（CoreLocation/CoreMotion/BackgroundTasks/Foundation）由 KMP framework 构建配置链接（gradle linkerOpts），podspec 不再手列原生实现。
- **不引入 SPM**（2026-11-28 决策）：pod target 无法声明 SPM 依赖；原生 iOS App 集成同一 xcframework（手工嵌入或宿主自包 Package.swift，§12）。
- 模拟器限制：`CMMotionActivityManager` 在模拟器无数据（运动识别仅真机可测）、BGTask 调度时机不可控——集成回归（§11）用真机。

## 11. 测试策略

| 层 | 内容 |
|---|---|
| 坐标归一化 | GCJ-02/BD-09→WGS-84 公开对照点（如天安门）+ 随机点往返误差断言（§8.2） |
| 编码 | `proto/testdata/v1` golden vectors 全量断言（`sha256ProtobufRaw` pre-gzip 字节 + 解码语义 + pointId，02 §8；§6.3 口径） |
| Sampler | 表驱动用例：各模式 interval/dist、迟滞确认、低电量、精度丢弃例外、围栏强制、崩溃回放（INBOX 积压一次性回放结果 = 在线逐点一致）（commonTest） |
| Queue | InMemoryQueue 与 SQLDelight 内存 driver 跑同一套件（FIFO 淘汰、批不变式、崩溃恢复）（commonTest） |
| Scheduler | 虚假时钟 + FakeLocationEngine：T1~T4 触发矩阵、退避序列与抖动边界、双通道互不阻塞（commonTest） |
| Uploader | Ktor MockEngine：401 刷新、429 挂起、422 毒丸放弃、断网恢复 |
| LocationEngine 合同 | commonMain `LocationEngineContract` 测试基类，各适配器跑同一套断言（profile 映射、单次定位、生命周期、错误码映射、自带 service 关闭）——vendor 真机/模拟器 androidTest |
| Inspector | `queryPoints` 过滤/游标分页正确性；`getQueueStats` 与实际行数一致；SENT 淘汰窗口边界（72h/2 万行） |
| 管理页面 | 组件冒烟（examples App）：三 Tab 渲染、状态过滤联动、「立即补传」走 `flush('backfill',{force})` 路径、地图点着色/聚合/详情跳转正确 |
| 兼容矩阵 | P0 用空工程验证 Wire 5 / SQLDelight 2 / Ktor 3 × Kotlin 2.2.21（含 Wire gradle 插件） |
| 集成 | examples/ RN 示例 App 手工回归（Android 真机后台杀进程 24h、iOS 后台 8h） |

## 12. 构建与发布矩阵

| 产物 | 命令 | 消费方 |
|---|---|---|
| `flowtrace-sdk-android` AAR | `./gradlew publishToMavenLocal`（联调）/ 私仓 | RN android 模块 / 原生 Android App |
| `flowtrace-location-{gms,baidu,amap,huawei}` AAR（选一） | 同上 | 同上 |
| `FlowtraceKit.xcframework` | `./gradlew :flowtrace-sdk:assembleFlowtraceKitXCFramework` | RN podspec vendored（§10.8）/ 原生 iOS App |

原生 App 直连（不承诺 API 稳定，发 0.x 版本号）：Android = `implementation` core + vendor 模块后 Kotlin 直调 `FlowtraceClient`；iOS = 嵌入 xcframework（或宿主自包 Package.swift binaryTarget 引用），Swift 侧只见窄门面（JSON 入参 + 回调协议，§2.4）。两个平台产物 + RN 包三个构建系统，CI 在协议/SDK 变更时统一串行出件。

## 13. 实施路线

- **P0**：KMP 工程骨架（2.2.21）+ Wire 接 `proto/` + DeltaCodec/GzipCodec/UUIDv7 + golden vectors 三端对拍 + 兼容矩阵 spike（§11）。纯 Kotlin，可先行。
- **P1**：commonMain 业务核心（Sampler / SQLDelight 队列 / BatchAssembler / DualChannelScheduler / Uploader / AuthTokenGateway）+ InMemory 全套 commonTest。
- **P1.5 vendor 打样**：先接一家（建议高德，GCJ-02 归一化路径最有代表性）跑通抽象层（注册/降级/归一化/合同测试），复制到其余三家（gms/baidu/huawei）。
- **P2**：androidMain/iosMain actuals（定位/运动/围栏/网络/电量/FGS/WorkManager/BGTask/后台 URLSession）+ AAR/XCFramework 出件流水线。
- **P3**：RN 薄壳改造（spec + JS 门面 + token 桥 + 事件）+ example 回归 + ui/ 复查；本轮文档同步（01 决策表、02 §2/§8、README 文档地图、AGENTS.md）。
