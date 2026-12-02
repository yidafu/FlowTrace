package dev.yidafu.flowtrace.shared.cache

/**
 * 用户最新位置的存储表示（03 §8 `rt:pos:u:{userId}` / `rt:pos:d:{deviceId}`）。
 *
 * 坐标是 ×1e7 整数（与上报协议一致），对外 API 再转成十进制度或整数 E7；
 * [updatedAtMs] 是服务端写入时刻（不是定位时刻 [tsMs]），用于 stale 判定与在线索引 score。
 */
data class LatestPosition(
    val userId: String,
    val deviceId: String,
    val tsMs: Long,
    val latQ: Int,
    val lngQ: Int,
    val accuracyCm: Long,
    val speedMps: Double? = null,
    val bearingDeg: Double? = null,
    val updatedAtMs: Long,
)

/** 在线索引条目：member=userId，score=服务端写入时刻。 */
data class OnlineUserEntry(
    val userId: String,
    val lastSeenMs: Long,
)
