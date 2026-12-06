package dev.yidafu.flowtrace.sdk.location

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.location.Location
import android.location.LocationListener
import android.location.LocationManager
import android.os.Looper
import androidx.core.content.ContextCompat
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeout
import kotlin.coroutines.resume

/**
 * Android 缺省定位引擎（05 §8.3）：系统 LocationManager，零第三方依赖，全设备可用。
 * core 策略层算好的 SamplingProfile 直接映射到 requestLocationUpdates(interval, minDistance)。
 */
class LocationManagerEngine(
    private val context: Context,
) : LocationEngine {
    override val id: String = "location-manager"

    override val coordSystem: CoordSystem = CoordSystem.WGS84

    private val locationManager = context.getSystemService(Context.LOCATION_SERVICE) as LocationManager

    @Volatile private var currentProfile = SamplingProfile(20_000, 20, AccuracyTier.BALANCED)

    @Volatile private var activeListener: LocationListener? = null

    override fun fixes(profile: SamplingProfile): Flow<LocationFix> =
        channelFlow {
            currentProfile = profile
            val listener =
                LocationListener { location ->
                    trySend(location.toFix())
                }
            activeListener = listener
            requestUpdates(listener, profile)
            awaitClose {
                activeListener = null
                locationManager.removeUpdates(listener)
            }
        }

    override fun applyProfile(profile: SamplingProfile) {
        currentProfile = profile
        // 运行中随模式切换重挂请求（§3.2：Sampler 直接驱动引擎调参）
        activeListener?.let { requestUpdates(it, profile) }
    }

    @Suppress("MissingPermission") // 方法首行已显式 hasLocationPermission() 守卫（lint 不识别自定义检查）
    override suspend fun singleFix(): LocationFix? {
        if (!hasLocationPermission()) return null
        return try {
            withTimeout(15_000) {
                suspendCancellableCoroutine { cont ->
                    val provider = pickProvider()
                    val listener =
                        LocationListener { location ->
                            if (cont.isActive) cont.resume(location.toFix())
                        }
                    try {
                        locationManager.requestSingleUpdate(provider, listener, Looper.getMainLooper())
                        cont.invokeOnCancellation { locationManager.removeUpdates(listener) }
                    } catch (e: Exception) {
                        if (cont.isActive) cont.resume(null)
                    }
                }
            }
        } catch (e: Exception) {
            null // 超时/无 provider：null（降级链与围栏补点按 null 处理）
        }
    }

    private fun requestUpdates(
        listener: LocationListener,
        profile: SamplingProfile,
    ) {
        if (!hasLocationPermission()) return // 授权被撤回：发不出修复，client 的 permissionLoop 会感知并 stop
        val provider = pickProvider()
        try {
            locationManager.removeUpdates(listener)
            locationManager.requestLocationUpdates(
                provider,
                profile.intervalMs,
                profile.minDistM.toFloat(),
                listener,
                Looper.getMainLooper(),
            )
        } catch (_: SecurityException) {
            // 授权被撤回：发不出修复，FlowtraceClient 的 permissionLoop 会感知并 stop
        }
    }

    /** FINE_LOCATION 授权检查（撤回授权场景的显式守卫，Android 撤回无系统广播按需重查）。 */
    private fun hasLocationPermission(): Boolean =
        ContextCompat.checkSelfPermission(context, Manifest.permission.ACCESS_FINE_LOCATION) ==
            PackageManager.PERMISSION_GRANTED

    private fun pickProvider(): String =
        if (locationManager.isProviderEnabled(LocationManager.GPS_PROVIDER)) {
            LocationManager.GPS_PROVIDER
        } else {
            LocationManager.NETWORK_PROVIDER
        }

    private fun Location.toFix(): LocationFix =
        LocationFix(
            tsMs = time,
            latQ = GeoMath.quantize(latitude),
            lngQ = GeoMath.quantize(longitude),
            accuracyCm = if (hasAccuracy()) (accuracy * 100).toInt() else null,
            speedMps = if (hasSpeed() && speed >= 0) speed else null,
            bearingDeg = if (hasBearing() && bearing >= 0) bearing.toInt() else null,
            altitudeCm = if (hasAltitude()) (altitude * 100).toInt() else null,
            source = if (provider == LocationManager.NETWORK_PROVIDER) 2 else 1,
            sourceCoordSystem = CoordSystem.WGS84,
        )
}
