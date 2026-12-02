package dev.yidafu.flowtrace.admin.dto

import dev.yidafu.flowtrace.shared.model.DeviceStatus
import dev.yidafu.flowtrace.shared.persistence.repository.DeviceRow

/** 设备详情（04 §5）；时间字段统一毫秒，与全站 DTO 口径一致。 */
data class DeviceResponse(
    val deviceId: String,
    val userId: String,
    val platform: String?,
    val appVersion: String?,
    val sdkVersion: String?,
    val status: DeviceStatus,
    val lastSeenMs: Long?,
    val createdAtMs: Long,
) {
    companion object {
        fun of(row: DeviceRow): DeviceResponse =
            DeviceResponse(
                deviceId = row.deviceId,
                userId = row.userId,
                platform = row.platform,
                appVersion = row.appVersion,
                sdkVersion = row.sdkVersion,
                status = row.status,
                lastSeenMs = row.lastSeenAt?.toEpochMilli(),
                createdAtMs = row.createdAt.toEpochMilli(),
            )
    }
}

/** 设备列表响应（04 §5）。 */
data class DeviceListResponse(
    val devices: List<DeviceResponse>,
    val nextCursor: String?,
    val hasMore: Boolean,
)

/** 设备列表 keyset 游标（按 device_id 升序）。 */
data class DeviceCursor(
    val deviceId: String,
)

/** 作业受理响应（04 §4）。 */
data class JobAccepted(
    val jobId: String,
    val status: String = "QUEUED",
)

/** 重处理响应：除 jobId 外带回命中/未命中批，便于运维判断是否需要调大扫描窗口。 */
data class ReprocessResponse(
    val jobId: String,
    val status: String = "QUEUED",
    val replayedBatchIds: List<String> = emptyList(),
    val notFoundBatchIds: List<String> = emptyList(),
)
