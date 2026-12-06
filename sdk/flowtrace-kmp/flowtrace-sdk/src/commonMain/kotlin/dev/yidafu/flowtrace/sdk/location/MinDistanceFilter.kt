package dev.yidafu.flowtrace.sdk.location

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.runningFold

/**
 * 距离过滤装饰器（05 §8.1 通用装饰器）：百度/高德无原生距离过滤时套用，
 * 丢弃距上次输出不足 [minDistM] 的修复。
 */
class MinDistanceFilter(
    private val engine: LocationEngine,
    private val minDistM: Double,
) : LocationEngine {
    override val id: String = "${engine.id}+minDist"

    override val coordSystem: CoordSystem
        get() = engine.coordSystem

    override val capabilities: Set<Capability>
        get() = engine.capabilities

    override fun fixes(profile: SamplingProfile): Flow<LocationFix> =
        engine
            .fixes(profile)
            .runningFold<LocationFix, LocationFix?>(null) { last, fix ->
                if (last == null ||
                    GeoMath.distMetersQ(fix.latQ, fix.lngQ, last.latQ, last.lngQ) >= minDistM
                ) {
                    fix
                } else {
                    null // 距离不足，丢弃
                }
            }.filterNotNull()

    override suspend fun singleFix(): LocationFix? = engine.singleFix()

    override fun applyProfile(profile: SamplingProfile) = engine.applyProfile(profile)
}
