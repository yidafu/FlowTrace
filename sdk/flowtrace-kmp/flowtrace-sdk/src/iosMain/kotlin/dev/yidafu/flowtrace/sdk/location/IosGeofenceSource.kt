package dev.yidafu.flowtrace.sdk.location

import kotlinx.cinterop.ObjCSignatureOverride
import kotlinx.cinterop.cValue
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import platform.CoreLocation.CLCircularRegion
import platform.CoreLocation.CLLocationManager
import platform.CoreLocation.CLLocationManagerDelegateProtocol
import platform.CoreLocation.CLRegion
import platform.CoreLocation.kCLAuthorizationStatusAuthorizedAlways
import platform.Foundation.NSError
import platform.darwin.NSObject

/**
 * iOS 围栏（05 §10.4）：CLCircularRegion 注册与事件，上限 20 个/App（超限返回
 * LIMIT_EXCEEDED，不静默淘汰）；仅 Always 授权可用（未授权 → UNAVAILABLE）。
 * 进程被杀/重启后系统恢复区域监控；冷启动经宿主 iosHandleLaunchOptions 转发（README 集成项）。
 */
class IosGeofenceSource(
    private val maxFences: Int = 20,
) : GeofenceSource {
    private val _events = MutableSharedFlow<GeofenceEvent>(extraBufferCapacity = 64)
    override val events: Flow<GeofenceEvent> = _events

    private val manager = CLLocationManager()
    private val defs = LinkedHashMap<String, GeofenceDef>()

    init {
        manager.delegate =
            Delegate(
                onEnter = { id -> _events.tryEmit(GeofenceEvent.Enter(id, nowMs())) },
                onExit = { id -> _events.tryEmit(GeofenceEvent.Exit(id, nowMs())) },
            )
    }

    override suspend fun add(def: GeofenceDef): GeofenceResult {
        if (manager.authorizationStatus != kCLAuthorizationStatusAuthorizedAlways) {
            return GeofenceResult.UNAVAILABLE
        }
        if (!defs.containsKey(def.id) && defs.size >= maxFences) return GeofenceResult.LIMIT_EXCEEDED
        defs[def.id] = def
        val region =
            CLCircularRegion(
                center =
                    cValue<platform.CoreLocation.CLLocationCoordinate2D> {
                        latitude = def.latQ / 1e7
                        longitude = def.lngQ / 1e7
                    },
                radius = def.radiusM.toDouble(),
                identifier = def.id,
            )
        region.notifyOnEntry = true
        region.notifyOnExit = true
        manager.startMonitoringForRegion(region)
        return GeofenceResult.OK
    }

    override suspend fun remove(id: String) {
        defs.remove(id)
        manager.monitoredRegions.forEach { region ->
            if ((region as CLCircularRegion).identifier == id) manager.stopMonitoringForRegion(region)
        }
    }

    override fun clear() {
        defs.clear()
        manager.monitoredRegions.forEach { manager.stopMonitoringForRegion(it as CLRegion) }
    }

    private class Delegate(
        val onEnter: (String) -> Unit,
        val onExit: (String) -> Unit,
    ) : NSObject(),
        CLLocationManagerDelegateProtocol {
        // 协议方法签名为 CLRegion；ObjC 两个选择器在 K/N 同名冲突，按框架指引加 ObjCSignatureOverride
        @ObjCSignatureOverride
        override fun locationManager(
            manager: CLLocationManager,
            didEnterRegion: CLRegion,
        ) {
            (didEnterRegion as? CLCircularRegion)?.let { onEnter(it.identifier) }
        }

        @ObjCSignatureOverride
        override fun locationManager(
            manager: CLLocationManager,
            didExitRegion: CLRegion,
        ) {
            (didExitRegion as? CLCircularRegion)?.let { onExit(it.identifier) }
        }

        override fun locationManager(
            manager: CLLocationManager,
            didFailWithError: NSError,
        ) {
            // 区域监控失败：不中断，宿主经 error 事件感知（P 阶段静默）
        }
    }
}

private fun nowMs(): Long =
    kotlin.time.Clock.System
        .now()
        .toEpochMilliseconds()
