package dev.yidafu.flowtrace.sdk.location

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow

/** 围栏定义（宿主经 addGeofence 注册；量化坐标内部存储）。 */
data class GeofenceDef(
    val id: String,
    val latQ: Long,
    val lngQ: Long,
    val radiusM: Int,
)

/** 围栏事件（enter/exit 语义同 §5.1-T4：enter 强制 KEEP + FLAG_ENTER_RADIUS + 实时上报）。 */
sealed interface GeofenceEvent {
    val id: String
    val tsMs: Long

    data class Enter(
        override val id: String,
        override val tsMs: Long,
    ) : GeofenceEvent

    data class Exit(
        override val id: String,
        override val tsMs: Long,
    ) : GeofenceEvent
}

/** addGeofence 结果（iOS §10.4：仅 Always 可用 → UNAVAILABLE；超限 → LIMIT_EXCEEDED，不静默淘汰）。 */
enum class GeofenceResult { OK, LIMIT_EXCEEDED, UNAVAILABLE }

/**
 * 围栏能力抽象（§8.5 解析链：vendor capability > 平台 actual > PollingGeofenceSource 兜底）。
 */
interface GeofenceSource {
    val events: Flow<GeofenceEvent>

    suspend fun add(def: GeofenceDef): GeofenceResult

    suspend fun remove(id: String)

    fun clear()

    /** client 喂归一化后的修复（WGS-84）；软件围栏实现据此判距，平台/厂商实现可忽略。 */
    suspend fun onFix(fix: LocationFix) {}
}

/**
 * 软件围栏（commonMain 兜底实现）：基于定位流判距，建议上限 ≤20。
 * enter 判定 dist ≤ radius；exit 判定 dist > radius（简单迟滞，避免临界抖动）。
 * onFix 由 FlowtraceClient 喂归一化后的修复（WGS-84）。
 */
class PollingGeofenceSource(
    private val maxFences: Int = 20,
) : GeofenceSource {
    private val defs = LinkedHashMap<String, GeofenceDef>()
    private val inside = mutableMapOf<String, Boolean>()
    private val _events = MutableSharedFlow<GeofenceEvent>(extraBufferCapacity = 64)

    override val events: Flow<GeofenceEvent> = _events

    override suspend fun add(def: GeofenceDef): GeofenceResult {
        if (defs.containsKey(def.id)) {
            defs[def.id] = def
            return GeofenceResult.OK
        }
        if (defs.size >= maxFences) return GeofenceResult.LIMIT_EXCEEDED
        defs[def.id] = def
        inside[def.id] = false
        return GeofenceResult.OK
    }

    override suspend fun remove(id: String) {
        defs.remove(id)
        inside.remove(id)
    }

    override fun clear() {
        defs.clear()
        inside.clear()
    }

    /** 喂入修复：判距触发 enter/exit（同时发到 events 流）。 */
    override suspend fun onFix(fix: LocationFix) {
        val fired = mutableListOf<GeofenceEvent>()
        for ((id, def) in defs) {
            val dist = GeoMath.distMetersQ(fix.latQ, fix.lngQ, def.latQ, def.lngQ)
            val wasInside = inside[id] ?: false
            val isInside = dist <= def.radiusM
            if (isInside && !wasInside) {
                inside[id] = true
                fired += GeofenceEvent.Enter(id, fix.tsMs)
            } else if (!isInside && wasInside) {
                inside[id] = false
                fired += GeofenceEvent.Exit(id, fix.tsMs)
            }
        }
        fired.forEach { _events.emit(it) }
    }

    /** 距最近围栏的距离（提频判定：geofenceBoostRadiusM 内切 VEHICLE 档）。 */
    fun minDistanceMeters(fix: LocationFix): Double? = defs.values.minOfOrNull { GeoMath.distMetersQ(fix.latQ, fix.lngQ, it.latQ, it.lngQ) }

    fun activeIds(): Set<String> = defs.keys.toSet()
}
