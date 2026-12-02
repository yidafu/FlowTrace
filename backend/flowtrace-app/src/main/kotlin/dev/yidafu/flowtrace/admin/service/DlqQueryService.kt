package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.admin.dto.DlqBatchListResponse
import dev.yidafu.flowtrace.admin.dto.DlqBatchResponse
import dev.yidafu.flowtrace.admin.dto.DlqCursor
import dev.yidafu.flowtrace.shared.persistence.repository.TraceBatchCursor
import dev.yidafu.flowtrace.shared.persistence.repository.TraceBatchRepository
import dev.yidafu.flowtrace.shared.web.CursorCodec
import org.springframework.stereotype.Component
import java.time.Instant

/** 死信批列表（04 §5）：数据来自 `trace_batch` 台账，不扫 Kafka。 */
@Component
class DlqQueryService(
    private val batches: TraceBatchRepository,
    private val codec: CursorCodec,
) {
    fun list(
        reason: String?,
        limit: Int,
        cursor: String?,
    ): DlqBatchListResponse {
        val after =
            cursor?.let {
                val decoded = codec.decode(it, DlqCursor::class.java)
                TraceBatchCursor(Instant.ofEpochMilli(decoded.receivedAtMs), decoded.batchId)
            }
        val rows = batches.listDlq(limit = limit + 1, after = after, errorCode = reason)
        val page = rows.take(limit)
        val nextCursor =
            if (rows.size > limit) {
                val last = page.last()
                codec.encode(DlqCursor(last.receivedAt.toEpochMilli(), last.batchId))
            } else {
                null
            }
        return DlqBatchListResponse(page.map(::toResponse), nextCursor, rows.size > limit)
    }

    private fun toResponse(row: dev.yidafu.flowtrace.shared.persistence.repository.TraceBatchRow): DlqBatchResponse =
        DlqBatchResponse(
            batchId = row.batchId.toString(),
            deviceId = row.deviceId,
            userId = row.userId,
            reason = row.errorCode,
            message = null,
            failedAtMs = (row.processedAt ?: row.receivedAt).toEpochMilli(),
        )
}
