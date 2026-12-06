# FlowTrace KMP 核心 SDK

轨迹采集与上报的核心实现（docs/design/05-sdk.md，决策 D21~D24）：`commonMain` 单实现双端运行
（Kotlin 2.2.21），RN 包 `sdk/react-native-flowtrace` 是接入薄壳，**桥面只走控制面与事件，
轨迹点流与批字节不过桥**。

## 模块结构

```
flowtrace-sdk/                 # 核心（单 KMP 模块，内部包隔离）
├── commonMain/
│   ├── FlowtraceClient.kt     # 门面（唯一导出面）
│   ├── config/                # 配置模型 + 默认值唯一事实源（05 §2.2）
│   ├── sampling/              # Sampler 状态机 + SpeedInferenceMotionSource
│   ├── queue/                 # QueueRepository + SQLDelight/InMemory 实现（.sq schema）
│   ├── scheduler/             # DualChannelScheduler（实时 T1~T4 / 补传准入 / 退避）
│   ├── transport/             # BatchEncoder(Protobuf+Delta) / Uploader(Ktor) / AuthTokenGateway
│   ├── protocol/              # Ids(UUIDv7/v5) / GzipCodec expect / flags / Wire 生成物
│   ├── location/              # LocationEngine 契约 / CoordConverter(D24) / 围栏 / 降级链
│   ├── system/                # 网络电量/生命周期/授权 接口 + ioDispatcher expect
│   └── inspect/               # TraceInspector 只读查询（管理页面数据源）
├── androidMain/               # LocationManagerEngine / FGS / WorkManager / 探针 actual
└── iosMain/                   # CoreLocationEngine / CLCircularRegion / BGTask / 探针 actual
```

## 构建命令

```bash
cd sdk/flowtrace-kmp
./gradlew build                                  # 全目标编译 + 检查（无模拟器 runtime 时加 -x iosSimulatorArm64Test -x iosX64Test）
./gradlew allTests                               # android 单测 + iosSimulatorArm64Test（需装模拟器 runtime；无 runtime 时 iOS 测试只编译不执行）
./gradlew ktlintFormat                           # 格式化（与 ktlintCheck 分开跑）
./gradlew :flowtrace-sdk:assembleFlowtraceKitXCFramework   # iOS 出件 → build/XCFrameworks/
./gradlew publishToMavenLocal                    # Android AAR 出件（dev.yidafu.flowtrace:flowtrace-sdk-android）
```

- Protobuf：Wire 随 build 自动生成，`sourcePath` 直读仓库根 `proto/`（只含 `trace.proto`；
  internal 的 `trace_message.proto` 不进 SDK）。生成物在 `build/`，不入库。
- 测试一致性锚：`proto/testdata/v1/` golden vectors（`scripts/gen-golden-vectors.py` 生成，
  与后端解码器、python 上报工具三方对拍；断言锚 `sha256ProtobufRaw` pre-gzip 字节，
  不比 gzip 字节）。android 单测从仓库路径读向量；iOS 模拟器环境自动跳过（对拍由 android 侧覆盖）。

## Android 集成（原生 / RN 壳共用）

```kotlin
// 宿主 build.gradle 选装定位引擎（本轮未含 vendor 模块，缺省引擎 LocationManager 全设备可用）
implementation("dev.yidafu.flowtrace:flowtrace-sdk-android:<version>")
```

```kotlin
val client = FlowtraceClientFactory.create(context, config, tokenGateway)
FlowtraceClientFactory.startForeground(context)   // FGS location 常驻通知（core 独占持有）
FlowtraceClientFactory.scheduleBackfill(context)  // WorkManager 补传（WiFi+充电，≥15min）
client.start(FlowtraceClient.StartOpts(sessionId, taskId))
```

宿主自行引导 `ACCESS_FINE_LOCATION` / `ACCESS_BACKGROUND_LOCATION` 授权；SDK 只做状态检查与撤回监听
（撤回 → stop + purgePending，§7）。

## iOS 集成（vendored FlowtraceKit.xcframework，不用 SPM）

宿主 `Info.plist` 必需项（05 §10.2）：

| Key | 用途 |
|---|---|
| `NSLocationWhenInUseUsageDescription` | 前台采集 |
| `NSLocationAlwaysAndWhenInUseUsageDescription` | 后台连续采集 + 围栏 |
| `NSMotionUsageDescription` | 运动识别（被拒降级速度推断） |
| `UIBackgroundModes` | `location` / `fetch` / `processing` |
| `BGTaskSchedulerPermittedIdentifiers` | `dev.yidafu.flowtrace.refresh`、`dev.yidafu.flowtrace.backfill` |

宿主 AppDelegate 集成点（2026-11-30 P3 更新工厂签名）：

1. `didFinishLaunching`（BGTask 注册时序硬约束）：

```kotlin
// 自建 lifecycle 传入工厂（缺省时工厂内部创建，宿主拿不到引用）
val lifecycle = IosAppLifecycle().also { it.attach() }
val client = FlowtraceClientFactory.create(config, tokenGateway, dbName = "flowtrace.db", lifecycle = lifecycle)
// BGTask 注册：工厂预接线标准闭包（宿主无需实现 suspend 函数协议）
FlowtraceClientFactory.backgroundTasks(client).registerTasks { event -> /* 注册失败等事件 */ }
// 围栏冷启动交付：RN 壳走 iosHandleLaunchOptions 桥方法；原生宿主自行读 launchOptions 标记
```

2. `applicationDidEnterBackground / WillEnterForeground`：`lifecycle.mark(AppState.BACKGROUND / FOREGROUND)`
   （宿主转发驱动前台唤醒/补传窗口；RN 壳的 ObjC 层已用 UIApplication 通知自动兜底）。
3. `handleEventsForBackgroundURLSession`：转发给 SDK（后台 URLSession 补传，§10.6，当前未实现）。

桥面 JSON 助手：`inspect/InspectJson.kt`（`PointQueryFilter.fromJson` / 各行模型 `toJson`）与
`Diagnostics.toJson`——K/N 导出为 ObjC 实例方法/companion category，宿主壳层不展开 Kotlin 集合类型。

## 已知缺口（P2 遗留，后续轮次补）

- **vendor 引擎模块**（flowtrace-location-{gms,baidu,amap,huawei}）：P1.5 打样未做；
  `LocationEngineRegistry` 自注册链路就绪，App Startup Initializer 随 vendor 模块交付。
- **iOS `NSProcessInfo.lowPowerModeEnabled`**：本 K/N 平台 klib 的 Kotlin 面未导出该属性，
  `IosPowerMonitor.isLowPowerMode()` 暂以 false 兜底；低电场景由电池阈值分支等价覆盖。
- **iOS 前后台通知自注册**：UIKit 通知常量在 Kotlin 面解析不可见——RN 壳 ObjC 层已自动兜底
  （UIApplication 通知 → `markState:`）；纯原生宿主仍需自行转发 `mark()`。
- **后台 URLSession 补传**（§10.6）：commonMain 编码产出就绪，iosMain 的原生 URLSession
  直传收尾路径未实现；当前 iOS 补传走前台/BGTask 短窗口路径。
- ~~`status` 事件变体与 TS 契约缺 `userId`~~：已随 2026-11-30 P3 落地对齐（05 §2.1 已更新）。
