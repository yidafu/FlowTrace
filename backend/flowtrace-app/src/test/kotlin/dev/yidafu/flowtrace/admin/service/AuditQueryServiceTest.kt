package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.admin.dto.AuditCursor
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRow
import dev.yidafu.flowtrace.shared.web.CursorCodec
import org.mockito.Mockito
import org.mockito.Mockito.`when`
import java.time.Instant
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** 审计查询业务：游标翻页、detail JSON 反序列化。 */
class AuditQueryServiceTest {
    private val audit: AuditLogRepository = Mockito.mock(AuditLogRepository::class.java)
    private val codec = CursorCodec()
    private val service = AuditQueryService(audit, codec)

    private fun row(id: UUID): AuditLogRow =
        AuditLogRow(
            id = id,
            actor = "u-admin",
            action = "POLICY_UPDATE",
            target = "GLOBAL",
            detailJson = """{"from":30,"to":60}""",
            createdAt = Instant.parse("2026-11-21T00:00:00Z"),
        )

    @Test
    fun `多取一条时生成 nextCursor`() {
        val first = UUID.randomUUID()
        val second = UUID.randomUUID()
        `when`(audit.list(null, null, null, null, 2, null)).thenReturn(listOf(row(first), row(second)))
        val page = service.list(null, null, null, null, 1, null)
        assertEquals(1, page.logs.size)
        assertTrue(page.hasMore)
        val decoded = codec.decode(page.nextCursor!!, AuditCursor::class.java)
        assertEquals(first.toString(), decoded.id)
        assertEquals(Instant.parse("2026-11-21T00:00:00Z").toEpochMilli(), decoded.createdAtMs)
    }

    @Test
    fun `detail 反序列化为对象`() {
        `when`(audit.list(null, null, null, null, 101, null)).thenReturn(listOf(row(UUID.randomUUID())))
        val page = service.list(null, null, null, null, 100, null)
        assertEquals(30, page.logs[0].detail["from"])
    }
}
