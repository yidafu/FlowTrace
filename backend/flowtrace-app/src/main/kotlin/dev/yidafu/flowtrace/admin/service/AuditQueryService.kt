package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.admin.dto.AuditCursor
import dev.yidafu.flowtrace.admin.dto.AuditLogListResponse
import dev.yidafu.flowtrace.admin.dto.AuditLogResponse
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogCursor
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import dev.yidafu.flowtrace.shared.web.CursorCodec
import org.springframework.stereotype.Component
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.time.Instant
import java.util.UUID

/** 审计查询（04 §5）：只读，与时间窗过滤一起走 PG 分区裁剪。 */
@Component
class AuditQueryService(
    private val audit: AuditLogRepository,
    private val codec: CursorCodec,
) {
    fun list(
        actor: String?,
        action: String?,
        start: Instant?,
        end: Instant?,
        limit: Int,
        cursor: String?,
    ): AuditLogListResponse {
        val after =
            cursor?.let {
                val decoded = codec.decode(it, AuditCursor::class.java)
                AuditLogCursor(Instant.ofEpochMilli(decoded.createdAtMs), UUID.fromString(decoded.id))
            }
        val rows = audit.list(actor, action, start, end, limit + 1, after)
        val page = rows.take(limit)
        val nextCursor =
            if (rows.size > limit) {
                val last = page.last()
                codec.encode(AuditCursor(last.createdAt.toEpochMilli(), last.id.toString()))
            } else {
                null
            }
        return AuditLogListResponse(page.map(::toResponse), nextCursor, rows.size > limit)
    }

    private fun toResponse(row: dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRow): AuditLogResponse =
        AuditLogResponse(
            id = row.id.toString(),
            actor = row.actor,
            action = row.action,
            target = row.target,
            detail =
                runCatching {
                    @Suppress("UNCHECKED_CAST")
                    mapper.readValue(row.detailJson, Map::class.java) as Map<String, Any?>
                }.getOrElse { mapOf("raw" to row.detailJson) },
            tsMs = row.createdAt.toEpochMilli(),
        )

    private companion object {
        val mapper = jacksonObjectMapper()
    }
}
