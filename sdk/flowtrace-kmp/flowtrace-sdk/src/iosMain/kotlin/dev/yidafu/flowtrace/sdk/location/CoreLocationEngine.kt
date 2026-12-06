package dev.yidafu.flowtrace.sdk.location

import dev.yidafu.flowtrace.sdk.system.IosPermissionMonitor
import kotlinx.cinterop.useContents
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeout
import platform.CoreLocation.CLActivityTypeAutomotiveNavigation
import platform.CoreLocation.CLActivityTypeFitness
import platform.CoreLocation.CLActivityTypeOther
import platform.CoreLocation.CLLocation
import platform.CoreLocation.CLLocationManager
import platform.CoreLocation.CLLocationManagerDelegateProtocol
import platform.CoreLocation.kCLAuthorizationStatusAuthorizedAlways
import platform.CoreLocation.kCLAuthorizationStatusNotDetermined
import platform.CoreLocation.kCLLocationAccuracyBest
import platform.CoreLocation.kCLLocationAccuracyHundredMeters
import platform.CoreLocation.kCLLocationAccuracyNearestTenMeters
import platform.Foundation.NSBundle
import platform.Foundation.NSError
import platform.darwin.NSObject
import platform.darwin.dispatch_async
import platform.darwin.dispatch_get_main_queue
import kotlin.concurrent.Volatile
import kotlin.coroutines.resume

/**
 * iOS 缺省定位引擎（05 §10.1/§10.3）：CLLocationManager 随模式映射 + 两段式授权；
 * 输出 WGS-84（CoreLocation 原生）。STILL 档停连续定位改 SignificantLocationChanges（百米级
 * 极省电，回调后可再 singleFix 补点）；`allowsBackgroundLocationUpdates` 仅在 Always +
 * UIBackgroundModes:location 齐备时置 YES（否则 crash）。
 */
class CoreLocationEngine(
    private val permissionMonitor: IosPermissionMonitor? = null,
) : LocationEngine {
    override val id: String = "corelocation"

    override val coordSystem: CoordSystem = CoordSystem.WGS84

    private val manager = CLLocationManager()

    @Volatile private var currentProfile = SamplingProfile(20_000, 20, AccuracyTier.BALANCED)

    override fun fixes(profile: SamplingProfile): Flow<LocationFix> =
        callbackFlow {
            manager.delegate =
                Delegate(
                    onFix = { location ->
                        trySend(location.toFix())
                    },
                    onAuth = { status -> permissionMonitor?.update(status) },
                )
            configure(profile)
            awaitClose {
                manager.stopUpdatingLocation()
                manager.stopMonitoringSignificantLocationChanges()
            }
        }.buffer(Channel.BUFFERED).flowOn(Dispatchers.Main)

    override suspend fun singleFix(): LocationFix? =
        try {
            withTimeout(15_000) {
                suspendCancellableCoroutine { cont ->
                    dispatch_async(dispatch_get_main_queue()) {
                        manager.delegate =
                            Delegate(
                                onFix = { location ->
                                    if (cont.isActive) cont.resume(location.toFix())
                                },
                                onAuth = { status -> permissionMonitor?.update(status) },
                            )
                        manager.requestLocation()
                    }
                    cont.invokeOnCancellation {
                        dispatch_async(dispatch_get_main_queue()) { manager.stopUpdatingLocation() }
                    }
                }
            }
        } catch (_: Exception) {
            null // 超时/无修复：null（降级链与围栏补点按 null 处理）
        }

    override fun applyProfile(profile: SamplingProfile) {
        currentProfile = profile
        dispatch_async(dispatch_get_main_queue()) { configure(profile) }
    }

    /** §10.3 映射：tier→desiredAccuracy，STILL→SLC，其余→连续定位 + distanceFilter + activityType。 */
    private fun configure(profile: SamplingProfile) {
        manager.desiredAccuracy =
            when (profile.accuracyTier) {
                AccuracyTier.LOW -> kCLLocationAccuracyHundredMeters
                AccuracyTier.BALANCED -> kCLLocationAccuracyNearestTenMeters
                AccuracyTier.HIGH -> kCLLocationAccuracyBest
            }
        manager.distanceFilter = if (profile.minDistM > 0) profile.minDistM.toDouble() else -1.0
        manager.activityType =
            when {
                profile.stillMode -> CLActivityTypeOther
                profile.accuracyTier == AccuracyTier.HIGH -> CLActivityTypeAutomotiveNavigation
                else -> CLActivityTypeFitness
            }
        manager.showsBackgroundLocationIndicator = true
        // 两段式授权：尚未授权时先请求 WhenInUse（升级 Always 由系统后续引导，§10.2）
        val status = manager.authorizationStatus
        if (status == kCLAuthorizationStatusNotDetermined) {
            manager.requestWhenInUseAuthorization()
        }
        manager.allowsBackgroundLocationUpdates =
            isBackgroundLocationCapable() &&
            status == kCLAuthorizationStatusAuthorizedAlways
        if (profile.stillMode) {
            manager.stopUpdatingLocation()
            manager.startMonitoringSignificantLocationChanges()
        } else {
            manager.stopMonitoringSignificantLocationChanges()
            manager.startUpdatingLocation()
        }
    }

    /** UIBackgroundModes 含 location 才允许后台更新（否则置 YES 直接 crash，§10.2）。 */
    private fun isBackgroundLocationCapable(): Boolean {
        val modes = NSBundle.mainBundle.objectForInfoDictionaryKey("UIBackgroundModes") as? List<*>
        return modes?.contains("location") == true
    }

    private class Delegate(
        val onFix: (CLLocation) -> Unit,
        val onAuth: (Int) -> Unit,
    ) : NSObject(),
        CLLocationManagerDelegateProtocol {
        override fun locationManager(
            manager: CLLocationManager,
            didUpdateLocations: List<*>,
        ) {
            (didUpdateLocations.lastOrNull() as? CLLocation)?.let(onFix)
        }

        override fun locationManagerDidChangeAuthorization(manager: CLLocationManager) {
            onAuth(manager.authorizationStatus.toInt())
        }

        override fun locationManager(
            manager: CLLocationManager,
            didFailWithError: NSError,
        ) {
            // 单次定位失败/denied：onFix 不触发，调用方超时兜底
        }
    }

    private fun CLLocation.toFix(): LocationFix {
        val (lat, lng) = coordinate.useContents { latitude to longitude }
        return LocationFix(
            // 修复到达即采集：ts 用公共时钟（ CLLocation.timestamp 的 NSDate 方法在 K/N 有歧义，绕开）
            tsMs =
                kotlin.time.Clock.System
                    .now()
                    .toEpochMilliseconds(),
            latQ = GeoMath.quantize(lat),
            lngQ = GeoMath.quantize(lng),
            accuracyCm = if (horizontalAccuracy >= 0) (horizontalAccuracy * 100).toInt() else null,
            speedMps = if (speed >= 0) speed.toFloat() else null,
            bearingDeg = if (course >= 0) course.toInt() else null,
            altitudeCm = if (altitude.isFinite()) (altitude * 100).toInt() else null,
            source = 1, // SOURCE_GPS
            sourceCoordSystem = CoordSystem.WGS84,
        )
    }
}
