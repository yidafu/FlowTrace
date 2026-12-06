# react-native-flowtrace

FlowTrace 轨迹采集与上报 React Native 接入壳（docs/design/05-sdk.md，决策 D21~D24）。

**架构**：KMP 核心（`sdk/flowtrace-kmp`，采集/采样/队列/双通道调度/编码/上报全在其中）+ RN 薄壳。
桥面按 D21 只走**控制面 + 事件 + 只读诊断查询 + token 请求/响应桥**，轨迹点流与批字节全程原生，
**永不过桥**；JS 挂起不影响采集与上报主链路。

> 2026-11-30 P3 落地：旧「策略在 TS」路线（buf + protobuf-es）已废弃删除；JS 契约/TurboModule/双端壳全部对接 KMP core。
> 轨迹管理页面（`./ui` 子入口，05 §9）未含，按路线单独轮次交付。

## 安装

```sh
yarn add react-native-flowtrace
```

包尚未发布 npm，monorepo 内通过 workspace 引用（见 `example/`）。

### Android

- KMP core AAR 走 mavenLocal 联调（私仓发布后换坐标）：

```bash
cd sdk/flowtrace-kmp && ./gradlew publishToMavenLocal   # 出件 dev.yidafu.flowtrace:flowtrace-sdk-android:0.1.0
```

- 壳依赖 `flowtrace-sdk-android:0.1.0`；KMP AAR 的 manifest 自带 FGS/定位权限声明（merge 进宿主）。
- 宿主自行引导 `ACCESS_FINE_LOCATION` / `ACCESS_BACKGROUND_LOCATION` 运行时授权。

### iOS

- podspec vendored `ios/Frameworks/FlowtraceKit.xcframework`（gitignore，不入库）：
  `pod install` 时若缺件，`prepare_command` 自动从 `sdk/flowtrace-kmp/flowtrace-sdk/build/XCFrameworks/release/` 拷入；
  两处皆缺则报错并给出构建命令（不在 pod install 里隐式跑 gradle）：

```bash
cd sdk/flowtrace-kmp && DEVELOPER_DIR=/应用程序/Xcode.app ./gradlew :flowtrace-sdk:assembleFlowtraceKitXCFramework
```

- 宿主 `Info.plist` 必需项（05 §10.2）：`NSLocationWhenInUseUsageDescription`、
  `NSLocationAlwaysAndWhenInUseUsageDescription`、`NSMotionUsageDescription`、
  `UIBackgroundModes`（`location`/`fetch`/`processing`）、`BGTaskSchedulerPermittedIdentifiers`
  （`dev.yidafu.flowtrace.refresh`、`dev.yidafu.flowtrace.backfill`）。

## 用法

```ts
import { createFlowTrace } from 'react-native-flowtrace';

const ft = createFlowTrace({
  endpoint: 'https://api.example.com/v1',
  deviceId: '…',               // 安装级稳定 ID
  userId: 'user-123',          // 批头必填，须与网关注入 X-User-Id（JWT sub）一致；全链路 String
  tokenProvider: async () => getTokenFromLoginState(), // JWT 获取/刷新；只存 JS 侧，永不过桥
  // sampling/realtime/backfill/queue 可选部分覆盖；缺省由 KMP 兜底（05 §2.2）
});

await ft.start({ sessionId: '…', taskId: '…' });
const off = ft.on('error', (e) => console.warn(e));
const page = await ft.inspect.queryPoints({ status: ['PENDING'], limit: 50 });
await ft.flush('backfill', { force: true });  // 跳过 WiFi/充电准入（管理动作）
await ft.stop();                              // 队列保留
```

事件 6 类透出宿主：`status / queue-depth / upload / mode / geofence / error`；
`token-request` 为桥内部事件（门面消费 tokenProvider 后经 `resolveToken` 回应），不透出。

## 宿主 AppDelegate（仅 iOS）

BGTask 注册有 `didFinishLaunching` **时序硬约束**，必须原生早期调用（JS 侧调用已过晚）：

```objc
#import <Flowtrace/FlowtraceBootstrap.h>

- (BOOL)application:(UIApplication *)app
    didFinishLaunchingWithOptions:(NSDictionary *)launchOptions {
  [[FlowtraceBootstrap shared] registerBackgroundTasks];           // BGAppRefresh + BGProcessing
  [[FlowtraceBootstrap shared] handleLaunchOptions:launchOptions]; // 围栏冷启动交付
  return YES;
}
```

前后台生命周期由壳层 UIApplication 通知自动转发 SDK `mark()`，宿主无需处理；
原生（非 RN）宿主集成直接用 KMP 工厂，见 `sdk/flowtrace-kmp/README.md`。

## 开发

```sh
yarn install && yarn prepare   # bob 出 lib/
yarn typecheck / lint / test   # 门面单测 mock 原生桥
cd example/android && ./gradlew assembleDebug   # 原生编译级验证（codegen + AAR 链接 + Kotlin 壳）
```

TurboModule spec 在 `src/NativeFlowtrace.ts`（桥面方法表 05 §2.4；codegen 的 filterJSFile
要求 spec 文件名以 `Native` 开头）；codegen 配置在 `package.json`
（`FlowtraceSpec`，jsSrcsDir `src`，Android 包名 `dev.yidafu.flowtrace`）。
