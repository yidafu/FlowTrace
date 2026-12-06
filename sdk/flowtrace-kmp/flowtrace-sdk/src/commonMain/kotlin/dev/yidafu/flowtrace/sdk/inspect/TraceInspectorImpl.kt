package dev.yidafu.flowtrace.sdk.inspect

import dev.yidafu.flowtrace.sdk.queue.BatchChannel
import dev.yidafu.flowtrace.sdk.queue.BatchStatus
import dev.yidafu.flowtrace.sdk.queue.PointRow
import dev.yidafu.flowtrace.sdk.queue.PointStatus
import dev.yidafu.flowtrace.sdk.queue.QueueRepository

/**
 * TraceInspector 只读实现（05 §2.3）：管理页面/宿主自定义 UI 数据源。
 * 查询走 idx_point_status_ts 索引；limit 默认 200、上限 1000；永不修改队列状态。
 */
class TraceInspectorImpl(
    private val queue: QueueRepository,
    private val modeProvider: () -> String,
    private val nextIntervalProvider: () -> Int?,
    private val lastSuccessProvider: () -> Long?,
    private val lastErrorProvider: () -> String?,
) : TraceInspector {
    override suspend fun queryPoints(filter: PointQueryFilter): PointPageResult {
        val statuses =
            filter.status?.map { PointStatus.fromCode(it.code) } ?: PointStatus.entries.toList()
        val limit = (filter.limit ?: TraceInspector.DEFAULT_LIMIT).coerceIn(1, TraceInspector.MAX_LIMIT)
        val page =
            queue.queryPoints(
                statuses = statuses,
                fromTsMs = filter.fromTsMs ?: Long.MIN_VALUE,
                toTsMs = filter.toTsMs ?: Long.MAX_VALUE,
                limit = limit,
                cursor = filter.cursor,
            )
        return PointPageResult(page.rows.map { it.toLocal() }, page.nextCursor)
    }

    override suspend fun getPoint(id: String): LocalPointRow? = queue.getPoint(id)?.toLocal()

    override suspend fun getBatch(batchId: String): LocalBatchRow? = queue.getBatchRow(batchId)?.toLocal()

    override suspend fun getQueueStats(): QueueStats {
        val counts = queue.counts()
        return QueueStats(
            inbox = counts.inbox,
            pending = counts.pending,
            inflight = counts.inflight,
            sent = counts.sent,
            oldestPendingMs = queue.oldestPendingTsMs(),
            dbBytes = queue.dbBytes(),
            mode = modeProvider(),
            nextIntervalSec = nextIntervalProvider(),
            lastSuccessAtMs = lastSuccessProvider(),
            lastError = lastErrorProvider(),
        )
    }

    private fun PointRow.toLocal(): LocalPointRow =
        LocalPointRow(
            id = id,
            sessionId = sessionId,
            taskId = taskId,
            tsMs = tsMs,
            latE7 = latQ,
            lngE7 = lngQ,
            accuracyCm = accuracyCm,
            speedMps = speedMps,
            bearingDeg = bearingDeg,
            altitudeCm = altitudeCm,
            source = source,
            flags = flags,
            status = LocalPointStatus.fromCode(status.code),
            batchId = batchId,
            batchIdx = batchIdx,
            sentAtMs = sentAtMs,
        )

    private fun dev.yidafu.flowtrace.sdk.queue.BatchRow.toLocal(): LocalBatchRow =
        LocalBatchRow(
            batchId = batchId,
            channel =
                when (channel) {
                    BatchChannel.REALTIME -> "realtime"
                    BatchChannel.BACKFILL -> "backfill"
                },
            status =
                when (status) {
                    BatchStatus.OPEN -> "open"
                    BatchStatus.SUCCEEDED -> "succeeded"
                    BatchStatus.ABANDONED -> "abandoned"
                    BatchStatus.DISCARDED -> "discarded"
                },
            pointCount = pointCount,
            attempts = attempts,
            lastError = lastError,
            createdAtMs = createdAtMs,
            updatedAtMs = updatedAtMs,
        )
}
