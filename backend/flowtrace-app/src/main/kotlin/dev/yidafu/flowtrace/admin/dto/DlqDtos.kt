package dev.yidafu.flowtrace.admin.dto

import java.util.UUID

/** 死信批列表项（04 §5）。retryCount 当前无存储列，固定 0（见 06 §3.7）。 */
data class DlqBatchResponse(
    val batchId: String,
    val deviceId: String,
    val userId: String,
    val reason: String?,
    val message: String?,
    val retryCount: Int = 0,
    val failedAtMs: Long,
)

/** 死信批列表响应。 */
data class DlqBatchListResponse(
    val batches: List<DlqBatchResponse>,
    val nextCursor: String?,
    val hasMore: Boolean,
)

/**
 * DLQ 扫描游标：`(received_at, batch_id)`，时间用毫秒规避 Jackson 对 Instant 的绑定差异。
 * batchId 用 UUID 类型（与 TracePointCursor.pointId 同构）：坏 UUID 在 codec 的 try/catch 内
 * 就变成 InvalidCursorException → 400，而不是解码成功后在业务代码里抛裸 IllegalArgumentException → 500。
 */
data class DlqCursor(
    val receivedAtMs: Long,
    val batchId: UUID,
)
