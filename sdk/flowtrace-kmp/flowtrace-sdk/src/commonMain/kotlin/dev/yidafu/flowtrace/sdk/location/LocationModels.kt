package dev.yidafu.flowtrace.sdk.location

import dev.yidafu.flowtrace.sdk.protocol.LocationSources
import kotlinx.coroutines.flow.Flow

/** 引擎原生输出坐标系（D24：写入本地队列前统一归一化为 WGS-84）。 */
enum class CoordSystem { WGS84, GCJ02, BD09LL }

/** 引擎自带能力（vendor 模块声明，§8.5 能力注册解析链）。 */
enum class Capability { GEOFENCE, }

/**
 * 精度档（05 §8.1 `SamplingProfile.accuracyTier`——文档未定义枚举值，就地定三档映射平台参数，
 * 【待评审】：LOW=省电（iOS HundredMeters / Android LOW_POWER），BALANCED=十米级（NearestTenMeters /
 * BALANCED_POWER_ACCURACY），HIGH=最优（Best / HIGH_ACCURACY）。
 */
enum class AccuracyTier { LOW, BALANCED, HIGH }

/** core 持有全部策略后算出的最终采样参数（传入引擎，vendor 适配器只做机制映射）。 */
data class SamplingProfile(
    val intervalMs: Long,
    val minDistM: Int,
    val accuracyTier: AccuracyTier,
    /**
     * 静止档标记（§10.3：iOS STILL 切 SignificantLocationChanges 的依据；
     * 文档 §8.1 的三字段之外的平台驱动补充字段，缺省 false 不影响既有映射）。
     */
    val stillMode: Boolean = false,
)

/**
 * 引擎修复（§8.1 数据契约）。latQ/lngQ 为引擎原生坐标系的量化值（×1e7）；
 * 归一化发生在「写 INBOX 队列之前」（D24），队列里永远是 WGS-84。
 */
data class LocationFix(
    val tsMs: Long,
    val latQ: Long,
    val lngQ: Long,
    val accuracyCm: Int? = null,
    val speedMps: Float? = null,
    val bearingDeg: Int? = null,
    val altitudeCm: Int? = null,
    val source: Int = LocationSources.FUSED,
    val sourceCoordSystem: CoordSystem = CoordSystem.WGS84,
)

/**
 * 定位引擎抽象（05 §8.1，D23）：core 持有策略，vendor 适配器只做机制映射；
 * commonMain 缺省引擎 = androidMain LocationManagerEngine / iosMain CoreLocationEngine。
 */
interface LocationEngine {
    /** "location-manager"（缺省）/ "gms" / "baidu" / "amap" / "huawei" / "corelocation"。 */
    val id: String

    /** 引擎原生输出坐标系。 */
    val coordSystem: CoordSystem

    /** 自带能力（GEOFENCE 是否由引擎承担）。 */
    val capabilities: Set<Capability> get() = emptySet()

    /** 定位修复流（随 [profile] 调参；冷流——collect 即启动）。 */
    fun fixes(profile: SamplingProfile): Flow<LocationFix>

    /** 单次定位（围栏触发补点 §3.2；超时/失败返回 null）。 */
    suspend fun singleFix(): LocationFix?

    /** 运行中随运动模式切换调参（Sampler 驱动）。 */
    fun applyProfile(profile: SamplingProfile)
}
