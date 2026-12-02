package dev.yidafu.flowtrace.admin

import dev.yidafu.flowtrace.admin.dto.AuditLogListResponse
import dev.yidafu.flowtrace.admin.dto.AuditLogResponse
import dev.yidafu.flowtrace.admin.service.AuditQueryService
import org.mockito.Mockito
import org.mockito.Mockito.`when`
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import kotlin.test.Test

/** 审计控制器契约（04 §5）。 */
class AuditAdminControllerTest {
    private val service: AuditQueryService = Mockito.mock(AuditQueryService::class.java)
    private val mockMvc: MockMvc =
        MockMvcBuilders
            .standaloneSetup(AuditAdminController(service))
            .setControllerAdvice(
                dev.yidafu.flowtrace.shared.web
                    .GlobalExceptionHandler(),
            ).build()

    @Test
    fun `审计列表返回统一信封与 JSON detail`() {
        `when`(service.list(null, null, null, null, 100, null)).thenReturn(
            AuditLogListResponse(
                listOf(
                    AuditLogResponse(
                        id = "a-1",
                        actor = "u-admin",
                        action = "DEVICE_DISABLE",
                        target = "dev-1",
                        detail = mapOf("from" to "ACTIVE", "to" to "DISABLED"),
                        tsMs = 1_700_000_000_000L,
                    ),
                ),
                null,
                false,
            ),
        )
        mockMvc
            .get("/v1/admin/audit")
            .andExpect {
                status { isOk() }
                jsonPath("$.code") { value("OK") }
                jsonPath("$.data.logs[0].detail.from") { value("ACTIVE") }
                jsonPath("$.data.logs[0].tsMs") { value(1_700_000_000_000L) }
            }
    }

    @Test
    fun `非法时间窗返回 400`() {
        mockMvc
            .get("/v1/admin/audit") {
                param("start", "2026-11-22T00:00:00Z")
                param("end", "2026-11-21T00:00:00Z")
            }.andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_ERROR") }
            }
    }
}
