package dev.yidafu.flowtrace.realtime.dto

/**
 * `GET /v1/users/{userId}/location` 响应（04 §3 / openapi `LatestLocationResponse`）。
 *
 * [stale] 是派生字段：`updatedAtMs` 距服务端当前时间超过 `location-stale-ms` 即为 true。
 * 数据过期仍返回 200；只有「无数据」才返回 404。
 */
data class LatestLocationResponse(
    val userId: String,
    val deviceId: String,
    val tsMs: Long,
    val lat: Double,
    val lng: Double,
    val accuracyCm: Long,
    val speedMps: Double? = null,
    val bearingDeg: Double? = null,
    val updatedAtMs: Long,
    val stale: Boolean,
)

/** `GET /v1/users/online` 响应（04 §3 / openapi `OnlineUsersResponse`）。 */
data class OnlineUsersResponse(
    val users: List<OnlineUser>,
    val totalOnline: Long,
    val onlineWindowMs: Long,
    val serverTsMs: Long,
    val nextCursor: String?,
    val hasMore: Boolean,
)

/**
 * 在线清单单项。缓存条目过期（位置键 30d TTL）而只剩索引项时 [deviceId] 为空串；
 * 客户端应以 [lastSeenMs] 判断新鲜度，不要把空 deviceId 当成在线状态。
 */
data class OnlineUser(
    val userId: String,
    val deviceId: String,
    val lastSeenMs: Long,
    val position: OnlinePosition? = null,
)

/**
 * 在线清单的精简坐标（04 §3）：坐标为 ×1e7 整数，仅 `includeLocation=true` 时出现。
 */
data class OnlinePosition(
    val tsMs: Long,
    val latE7: Long,
    val lngE7: Long,
    val accuracyCm: Long,
    val speedMps: Double? = null,
    val bearingDeg: Double? = null,
)
