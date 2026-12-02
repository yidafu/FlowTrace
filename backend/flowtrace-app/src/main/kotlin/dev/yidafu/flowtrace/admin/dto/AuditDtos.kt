package dev.yidafu.flowtrace.admin.dto

/** 审计记录（04 §5）；detail 是 JSON 对象（表列为 text，序列化在应用层）。 */
data class AuditLogResponse(
    val id: String,
    val actor: String,
    val action: String,
    val target: String,
    val detail: Map<String, Any?> = emptyMap(),
    val tsMs: Long,
)

/** 审计查询响应。 */
data class AuditLogListResponse(
    val logs: List<AuditLogResponse>,
    val nextCursor: String?,
    val hasMore: Boolean,
)

/** 审计游标：`(created_at, id)` 倒序，时间用毫秒。 */
data class AuditCursor(
    val createdAtMs: Long,
    val id: String,
)
