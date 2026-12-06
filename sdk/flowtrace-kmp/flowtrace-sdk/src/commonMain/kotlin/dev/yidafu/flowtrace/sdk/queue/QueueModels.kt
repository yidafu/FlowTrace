package dev.yidafu.flowtrace.sdk.queue

import dev.yidafu.flowtrace.sdk.protocol.LocationSources

/** 点行状态（05 §4.1 schema 注释：0 INBOX / 1 PENDING / 2 INFLIGHT / 3 SENT）。 */
enum class PointStatus(
    val code: Int,
) {
    INBOX(0),
    PENDING(1),
    INFLIGHT(2),
    SENT(3),
    ;

    companion object {
        fun fromCode(code: Int): PointStatus = entries.first { it.code == code }
    }
}

/** 本地批台账状态（05 §4.1：1 OPEN / 2 SUCCEEDED / 3 ABANDONED / 4 DISCARDED）。 */
enum class BatchStatus(
    val code: Int,
) {
    OPEN(1),
    SUCCEEDED(2),
    ABANDONED(3),
    DISCARDED(4),
    ;

    companion object {
        fun fromCode(code: Int): BatchStatus = entries.first { it.code == code }
    }
}

/** 上报通道（proto Channel 枚举值）。 */
enum class BatchChannel(
    val code: Int,
) {
    REALTIME(1),
    BACKFILL(2),
    ;

    companion object {
        fun fromCode(code: Int): BatchChannel = entries.first { it.code == code }
    }
}

/**
 * 队列点行（05 §4.1 schema，列名即 DDL）。`id` 是本地 UUIDv7，仅行标识，不参与服务端身份。
 */
data class PointRow(
    val id: String,
    val sessionId: String? = null,
    val taskId: String? = null,
    val tsMs: Long,
    val latQ: Long,
    val lngQ: Long,
    val accuracyCm: Int? = null,
    val speedMps: Float? = null,
    val bearingDeg: Int? = null,
    val altitudeCm: Int? = null,
    val source: Int = LocationSources.FUSED,
    val flags: Int = 0,
    val status: PointStatus = PointStatus.INBOX,
    val batchId: String? = null,
    val batchIdx: Int? = null,
    val sentAtMs: Long? = null,
    val createdAtMs: Long = 0,
)

/** 本地批台账行（§4.3 维护；轨迹管理页面「补报诊断」数据源）。 */
data class BatchRow(
    val batchId: String,
    val channel: BatchChannel,
    val status: BatchStatus,
    val pointCount: Int,
    val attempts: Int,
    val lastError: String?,
    val createdAtMs: Long,
    val updatedAtMs: Long,
)

/** 组批产物：rows 按 batch_idx 升序，可直接作为编码输入（§4.3 不变式）。 */
data class AssembledBatch(
    val batchId: String,
    val channel: BatchChannel,
    val rows: List<PointRow>,
)

data class QueueCounts(
    val inbox: Int,
    val pending: Int,
    val inflight: Int,
    val sent: Int,
) {
    /** 未上报（INBOX+PENDING）；INFLIGHT 属传输中，不算积压。 */
    val unreported: Int get() = inbox + pending
}

data class EvictionStats(
    val unreportedDeleted: Int,
    val sentDeleted: Int,
    val batchDeleted: Int,
)

/** Inspector 分页结果（cursor 基于 (ts,id) 复合游标，倒序）。 */
data class PointPage(
    val rows: List<PointRow>,
    val nextCursor: String?,
)
