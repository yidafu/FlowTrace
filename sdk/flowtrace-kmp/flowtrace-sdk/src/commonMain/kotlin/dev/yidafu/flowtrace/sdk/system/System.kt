package dev.yidafu.flowtrace.sdk.system

import kotlinx.coroutines.flow.StateFlow

/**
 * 系统探针契约（05 §3.1/§5.3）。
 *
 * 以 common 接口 + 平台默认实现（androidMain/iosMain）交付，宿主经平台工厂注入
 * FlowtraceClient；语义等价于文档的 expect 划分，但构造参数（Android Context 等）
 * 只存在于平台侧，接口+工厂比 expect class 更贴合依赖注入。
 */
interface NetworkMonitor {
    suspend fun isOnline(): Boolean

    /** 非计费网络判定（WiFi；iOS NWPathMonitor 仅接口类型，粒度粗，§10.7）。 */
    suspend fun isUnmetered(): Boolean
}

interface PowerMonitor {
    suspend fun isCharging(): Boolean

    suspend fun batteryPct(): Int?

    /** 低功耗模式（iOS isLowPowerModeEnabled；等同 lowBattery 分支，§10.2）。 */
    suspend fun isLowPowerMode(): Boolean
}

interface DeviceEnv {
    val platform: String // "android" | "ios"
    val osVersion: String
    val model: String
    val appVersion: String
}

enum class AppState { FOREGROUND, BACKGROUND }

interface AppLifecycle {
    val state: StateFlow<AppState>
}

enum class AuthorizationState {
    /** iOS Always（后台采集 + 围栏可用）。 */
    GRANTED_ALWAYS,

    /** iOS WhenInUse / Android 前台授权。 */
    GRANTED_WHEN_IN_USE,

    DENIED,

    NOT_DETERMINED,
    UNKNOWN,
}

/** 定位授权状态与撤回监听（§7：撤回 → stop() + purgePending()）。 */
interface PermissionMonitor {
    val authorization: StateFlow<AuthorizationState>
}
