package dev.yidafu.flowtrace.admin

import dev.yidafu.flowtrace.admin.service.DeleteJobService
import dev.yidafu.flowtrace.shared.model.JobStatus
import dev.yidafu.flowtrace.shared.model.JobType
import dev.yidafu.flowtrace.shared.persistence.repository.JobRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRow
import org.mockito.Mockito
import org.mockito.Mockito.`when`
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.delete
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import java.time.Instant
import kotlin.test.Test

/** 作业查询与删除入口（04 §4 / 03 §10）。 */
class JobAdminControllerTest {
    private val deleteJobs: DeleteJobService = Mockito.mock(DeleteJobService::class.java)
    private val jobs: JobRepository = Mockito.mock(JobRepository::class.java)
    private val mockMvc: MockMvc =
        MockMvcBuilders
            .standaloneSetup(JobAdminController(deleteJobs, jobs))
            .setControllerAdvice(
                dev.yidafu.flowtrace.shared.web
                    .GlobalExceptionHandler(),
            ).build()

    private fun jobRow() =
        JobRow(
            jobId = "j-1",
            type = JobType.USER_TRACES_DELETE,
            status = JobStatus.RUNNING,
            target = "user:u-1",
            actor = "u-admin",
            progressJson = """{"totalDays":1,"doneDays":1}""",
            error = null,
            createdAt = Instant.parse("2026-11-21T00:00:00Z"),
            updatedAt = Instant.parse("2026-11-21T00:01:00Z"),
        )

    @Test
    fun `删除请求返回 202 与 jobId`() {
        `when`(deleteJobs.start("u-1", null, null, "u-admin")).thenReturn(jobRow())
        mockMvc
            .delete("/v1/users/u-1/traces") {
                header("X-User-Id", "u-admin")
            }.andExpect {
                status { isAccepted() }
                jsonPath("$.data.jobId") { value("j-1") }
                jsonPath("$.data.status") { value("RUNNING") }
            }
        Mockito.verify(deleteJobs).start("u-1", null, null, "u-admin")
    }

    @Test
    fun `非法时间范围返回 400`() {
        mockMvc
            .delete("/v1/users/u-1/traces") {
                param("start", "2026-11-22T00:00:00Z")
                param("end", "2026-11-21T00:00:00Z")
            }.andExpect { status { isBadRequest() } }
        Mockito.verifyNoInteractions(deleteJobs)
    }

    @Test
    fun `作业状态含 progress 对象，不存在返回 404`() {
        `when`(jobs.findById("j-1")).thenReturn(jobRow())
        mockMvc
            .get("/v1/jobs/j-1")
            .andExpect {
                status { isOk() }
                jsonPath("$.data.type") { value("USER_TRACES_DELETE") }
                jsonPath("$.data.progress.doneDays") { value(1) }
            }
        mockMvc
            .get("/v1/jobs/j-missing")
            .andExpect {
                status { isNotFound() }
                jsonPath("$.code") { value("NOT_FOUND") }
            }
    }
}
