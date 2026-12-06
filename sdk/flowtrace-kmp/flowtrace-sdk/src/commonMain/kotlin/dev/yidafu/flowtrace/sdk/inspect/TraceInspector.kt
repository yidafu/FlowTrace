package dev.yidafu.flowtrace.sdk.inspect

import kotlinx.serialization.Serializable

/**
 * Inspector 行模型（05 §2.3 原文类型；JSON 序列化过桥，D21 管理面例外）。
 * 只读，永不修改队列状态。
 */
@Serializable
enum class LocalPointStatus(
    val code: Int,
) {
    INBOX(0),
    PENDING(1),
    INFLIGHT(2),
    SENT(3),
    ;

    companion object {
        fun fromCode(code: Int): LocalPointStatus = entries.first { it.code == code }
    }
}

@Serializable
data class LocalPointRow(
    val id: String,
    val sessionId: String? = null,
    val taskId: String? = null,
    val tsMs: Long,
    val latE7: Long,
    val lngE7: Long,
    val accuracyCm: Int? = null,
    val speedMps: Float? = null,
    val bearingDeg: Int? = null,
    val altitudeCm: Int? = null,
    val source: Int,
    val flags: Int,
    val status: LocalPointStatus,
    val batchId: String? = null,
    val batchIdx: Int? = null,
    val sentAtMs: Long? = null,
)

@Serializable
data class LocalBatchRow(
    val batchId: String,
    val channel: String, // "realtime" | "backfill"
    val status: String, // "open" | "succeeded" | "abandoned" | "discarded"
    val pointCount: Int,
    val attempts: Int,
    val lastError: String? = null,
    val createdAtMs: Long,
    val updatedAtMs: Long,
)

@Serializable
data class QueueStats(
    val inbox: Int,
    val pending: Int,
    val inflight: Int,
    val sent: Int,
    val oldestPendingMs: Long? = null,
    val dbBytes: Long,
    val mode: String,
    val nextIntervalSec: Int? = null,
    val lastSuccessAtMs: Long? = null,
    val lastError: String? = null,
)

@Serializable
data class PointQueryFilter(
    val status: List<LocalPointStatus>? = null,
    val fromTsMs: Long? = null,
    val toTsMs: Long? = null,
    val limit: Int? = null,
    val cursor: String? = null,
)

@Serializable
data class PointPageResult(
    val rows: List<LocalPointRow>,
    val nextCursor: String? = null,
)

/** TraceInspector（05 §2.3）：查询走原生（SQLDelight 索引 idx_point_status_ts），limit 默认 200 上限 1000。 */
interface TraceInspector {
    suspend fun queryPoints(filter: PointQueryFilter = PointQueryFilter()): PointPageResult

    suspend fun getPoint(id: String): LocalPointRow?

    suspend fun getBatch(batchId: String): LocalBatchRow?

    suspend fun getQueueStats(): QueueStats

    companion object {
        const val DEFAULT_LIMIT = 200
        const val MAX_LIMIT = 1000
    }
}
