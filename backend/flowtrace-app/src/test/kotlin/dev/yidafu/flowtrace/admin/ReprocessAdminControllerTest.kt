package dev.yidafu.flowtrace.admin

import dev.yidafu.flowtrace.admin.dto.DlqBatchListResponse
import dev.yidafu.flowtrace.admin.dto.ReprocessResponse
import dev.yidafu.flowtrace.admin.service.DlqQueryService
import dev.yidafu.flowtrace.admin.service.ReprocessService
import org.mockito.Mockito
import org.mockito.Mockito.`when`
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.post
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import java.time.LocalDate
import kotlin.test.Test

/** 重处理与 DLQ 控制器契约（04 §5）。 */
class ReprocessAdminControllerTest {
    private val reprocess: ReprocessService = Mockito.mock(ReprocessService::class.java)
    private val dlqQuery: DlqQueryService = Mockito.mock(DlqQueryService::class.java)
    private val mockMvc: MockMvc =
        MockMvcBuilders
            .standaloneSetup(ReprocessAdminController(reprocess, dlqQuery))
            .setControllerAdvice(
                dev.yidafu.flowtrace.shared.web
                    .GlobalExceptionHandler(),
            ).build()

    @Test
    fun `user-day 重处理同步完成返回 200 与 jobId`() {
        val day = LocalDate.parse("2026-11-21")
        `when`(reprocess.reprocessUserDay("u-1", day, "u-admin")).thenReturn(ReprocessResponse("j-1"))
        mockMvc
            .post("/v1/admin/reprocess") {
                contentType = MediaType.APPLICATION_JSON
                header("X-User-Id", "u-admin")
                content = """{"type":"user-day","userId":"u-1","day":"2026-11-21"}"""
            }.andExpect {
                status { isOk() }
                jsonPath("$.code") { value("OK") }
                jsonPath("$.data.jobId") { value("j-1") }
            }
    }

    @Test
    fun `参数缺失与非法 type 返回 400`() {
        mockMvc
            .post("/v1/admin/reprocess") {
                contentType = MediaType.APPLICATION_JSON
                content = """{"type":"user-day"}"""
            }.andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_ERROR") }
            }
        mockMvc
            .post("/v1/admin/reprocess") {
                contentType = MediaType.APPLICATION_JSON
                content = """{"type":"unknown"}"""
            }.andExpect { status { isBadRequest() } }
    }

    @Test
    fun `dlq 重放校验 batchId 为 UUID`() {
        mockMvc
            .post("/v1/admin/reprocess") {
                contentType = MediaType.APPLICATION_JSON
                content = """{"type":"dlq","batchIds":["not-a-uuid"]}"""
            }.andExpect { status { isBadRequest() } }
    }

    @Test
    fun `dlq 列表返回统一信封`() {
        `when`(dlqQuery.list(null, 100, null)).thenReturn(DlqBatchListResponse(emptyList(), null, false))
        mockMvc
            .get("/v1/admin/dlq/batches")
            .andExpect {
                status { isOk() }
                jsonPath("$.data.batches") { isArray() }
            }
    }
}
