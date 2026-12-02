package dev.yidafu.flowtrace.realtime.dto

import dev.yidafu.flowtrace.shared.cache.LatestPosition

private const val COORD_SCALE = 10_000_000.0

/** 存储表示（×1e7 整数）→ `/location` 响应（十进制度 + 派生 stale）。 */
fun LatestPosition.toLocationResponse(stale: Boolean): LatestLocationResponse =
    LatestLocationResponse(
        userId = userId,
        deviceId = deviceId,
        tsMs = tsMs,
        lat = latQ / COORD_SCALE,
        lng = lngQ / COORD_SCALE,
        accuracyCm = accuracyCm,
        speedMps = speedMps,
        bearingDeg = bearingDeg,
        updatedAtMs = updatedAtMs,
        stale = stale,
    )

/** 存储表示 → 在线清单的精简坐标（保持 ×1e7 整数）。 */
fun LatestPosition.toOnlinePosition(): OnlinePosition =
    OnlinePosition(
        tsMs = tsMs,
        latE7 = latQ.toLong(),
        lngE7 = lngQ.toLong(),
        accuracyCm = accuracyCm,
        speedMps = speedMps,
        bearingDeg = bearingDeg,
    )
