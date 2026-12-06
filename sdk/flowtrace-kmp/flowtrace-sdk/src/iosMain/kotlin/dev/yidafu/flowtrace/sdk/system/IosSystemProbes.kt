package dev.yidafu.flowtrace.sdk.system

import kotlinx.cinterop.ExperimentalForeignApi
import kotlinx.cinterop.alloc
import kotlinx.cinterop.memScoped
import kotlinx.cinterop.ptr
import kotlinx.cinterop.value
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import platform.Foundation.NSBundle
import platform.SystemConfiguration.SCNetworkReachabilityCreateWithName
import platform.SystemConfiguration.SCNetworkReachabilityGetFlags
import platform.SystemConfiguration.kSCNetworkReachabilityFlagsIsWWAN
import platform.SystemConfiguration.kSCNetworkReachabilityFlagsReachable
import platform.UIKit.UIDevice
import platform.UIKit.UIDeviceBatteryState

/**
 * iOS 系统探针 actual（05 §5.3/§10.7）。
 *
 * 网络判定用 SystemConfiguration reachability（K/N 的 Network 平台库只暴露 C 级 nw_* API，
 * ObjC/Swift 的 NWPathMonitor 不可用；§10.7「WiFi 判定粒度粗」语义以 IsWWAN 反向近似非计费）。
 */
@OptIn(ExperimentalForeignApi::class)
class IosNetworkMonitor : NetworkMonitor {
    private val reachability = SCNetworkReachabilityCreateWithName(null, "github.com")

    private fun flags(): UInt? =
        memScoped {
            reachability ?: return null
            val flags = alloc<platform.SystemConfiguration.SCNetworkReachabilityFlagsVar>()
            val ok = SCNetworkReachabilityGetFlags(reachability, flags.ptr)
            if (!ok) null else flags.value
        }

    override suspend fun isOnline(): Boolean = flags()?.let { it and kSCNetworkReachabilityFlagsReachable != 0u } ?: false

    override suspend fun isUnmetered(): Boolean =
        flags()?.let {
            it and kSCNetworkReachabilityFlagsReachable != 0u &&
                it and kSCNetworkReachabilityFlagsIsWWAN == 0u
        } ?: false
}

class IosPowerMonitor : PowerMonitor {
    override suspend fun isCharging(): Boolean {
        val device = UIDevice.currentDevice
        device.batteryMonitoringEnabled = true
        val state = device.batteryState
        return state == UIDeviceBatteryState.UIDeviceBatteryStateCharging ||
            state == UIDeviceBatteryState.UIDeviceBatteryStateFull
    }

    override suspend fun batteryPct(): Int? {
        val device = UIDevice.currentDevice
        device.batteryMonitoringEnabled = true
        val level = device.batteryLevel
        if (level < 0) return null // 未知（模拟器常见）
        return (level * 100).toInt()
    }

    /**
     * 低功耗模式 = lowBattery 分支（间隔 ×3），§10.2。
     * 【P2 已知缺口】NSProcessInfo 的 lowPowerModeEnabled/isLowPowerModeEnabled 在本 K/N 平台
     * klib 的 Kotlin 面解析不可见（符号存在但未导出），此处以 false 兜底；低电场景由电池阈值
     * 分支（batteryPct ≤ thresholdPct）等价覆盖，精确开关待 ObjC interop 或 K/N 版本修复。
     */
    override suspend fun isLowPowerMode(): Boolean = false
}

class IosDeviceEnv : DeviceEnv {
    override val platform: String = "ios"
    override val osVersion: String = UIDevice.currentDevice.systemVersion
    override val model: String = UIDevice.currentDevice.model
    override val appVersion: String =
        NSBundle.mainBundle.objectForInfoDictionaryKey("CFBundleShortVersionString") as? String ?: ""
}

class IosAppLifecycle : AppLifecycle {
    private val _state = MutableStateFlow(AppState.FOREGROUND)
    override val state: StateFlow<AppState> = _state

    /**
     * 前后台状态由宿主驱动转发（README 集成项）：宿主 AppDelegate 在
     * applicationDidEnterBackground / applicationWillEnterForeground 里调 [mark]。
     * 【P2 简化】UIKit 的通知常量在本 K/N 平台 klib 的 Kotlin 面不可直接解析，
     * NotificationCenter 自注册待后续版本补；宿主转发本就是 §10.6 后台窗口的必要集成点。
     */
    fun mark(state: AppState) {
        _state.value = state
    }

    fun attach() {
        // 兼容宿主统一 attach() 调用：无内部观察者，状态经 mark() 注入
    }
}

/** iOS 授权状态监听：didChangeAuthorization 由 CoreLocationEngine 的 delegate 转发进来。 */
class IosPermissionMonitor : PermissionMonitor {
    private val _authorization = MutableStateFlow(AuthorizationState.NOT_DETERMINED)
    override val authorization: StateFlow<AuthorizationState> = _authorization

    /** CoreLocationEngine delegate 回调转发（didChangeAuthorization）。 */
    fun update(status: Int) {
        _authorization.value = map(status)
    }

    companion object {
        /** CLAuthorizationStatus 原始值映射（platform.CoreLocation 常量）。 */
        fun map(status: Int): AuthorizationState =
            when (status) {
                3 -> AuthorizationState.GRANTED_ALWAYS // kCLAuthorizationStatusAuthorizedAlways
                4 -> AuthorizationState.GRANTED_WHEN_IN_USE // kCLAuthorizationStatusAuthorizedWhenInUse
                2, 1 -> AuthorizationState.DENIED // Denied / Restricted
                0 -> AuthorizationState.NOT_DETERMINED
                else -> AuthorizationState.UNKNOWN
            }
    }
}
