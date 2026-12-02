package dev.yidafu.flowtrace.admin

import dev.yidafu.flowtrace.admin.dto.JobAccepted
import dev.yidafu.flowtrace.admin.dto.JobStatusResponse
import dev.yidafu.flowtrace.admin.service.DeleteJobService
import dev.yidafu.flowtrace.shared.persistence.repository.JobRepository
import dev.yidafu.flowtrace.shared.web.ApiErrorCode
import dev.yidafu.flowtrace.shared.web.ApiResult
import dev.yidafu.flowtrace.shared.web.apiError
import dev.yidafu.flowtrace.shared.web.apiOk
import org.springframework.format.annotation.DateTimeFormat
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.time.Duration
import java.time.Instant

/**
 * 作业查询与用户轨迹删除（04 §4、03 §10；scope=trace:admin）。
 * 从 query 包迁入 admin：删除作业属于管理域，查询响应仍由统一信封承载。
 */
@RestController
class JobAdminController(
    private val deleteJobs: DeleteJobService,
    private val jobs: JobRepository,
) {
    /** DELETE /v1/users/{userId}/traces：异步作业，同用户运行中作业幂等复用。 */
    @DeleteMapping("/v1/users/{userId}/traces")
    fun deleteTraces(
        @PathVariable("userId") userId: String,
        @RequestParam("start", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) start: Instant?,
        @RequestParam("end", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) end: Instant?,
        @RequestHeader("X-User-Id", required = false) actor: String?,
    ): ApiResult<JobAccepted> {
        if (userId.isBlank() || userId.length > MAX_USER_ID_LEN) return badRequest("userId 非法")
        // end 缺省为 now+1d（DeleteJobService.start 同口径）：start-only 请求也必须过这两条校验，
        // 否则 start=2000-01-01 可绕过跨度上限、未来 start 会算出负 totalDays 静默跳过删除循环。
        val effectiveEnd = end ?: Instant.now().plus(Duration.ofDays(1))
        if (start != null && !start.isBefore(effectiveEnd)) return badRequest("start 必须早于 end")
        if (start != null && Duration.between(start, effectiveEnd) > Duration.ofDays(MAX_DELETE_DAYS.toLong())) {
            return badRequest("删除跨度不得超过 $MAX_DELETE_DAYS 天")
        }
        val operator = actor?.takeIf { it.isNotBlank() } ?: "system:admin"
        val job = deleteJobs.start(userId, start, end, operator)
        return apiOk(HttpStatus.ACCEPTED, JobAccepted(job.jobId, job.status.name))
    }

    /** GET /v1/jobs/{jobId}：作业状态与进度。 */
    @GetMapping("/v1/jobs/{jobId}")
    fun getJob(
        @PathVariable("jobId") jobId: String,
    ): ApiResult<JobStatusResponse> {
        val job =
            jobs.findById(jobId)
                ?: return apiError(HttpStatus.NOT_FOUND, ApiErrorCode.NOT_FOUND, "作业不存在: $jobId")
        return apiOk(
            JobStatusResponse(
                jobId = job.jobId,
                type = job.type.name,
                status = job.status.name,
                progress =
                    runCatching {
                        @Suppress("UNCHECKED_CAST")
                        mapper.readValue(job.progressJson, Map::class.java) as Map<String, Any?>
                    }.getOrElse { emptyMap() },
                error = job.error,
                createdAtMs = job.createdAt.toEpochMilli(),
                updatedAtMs = job.updatedAt.toEpochMilli(),
            ),
        )
    }

    private fun <T> badRequest(message: String): ApiResult<T> = apiError(HttpStatus.BAD_REQUEST, ApiErrorCode.VALIDATION_ERROR, message)

    private companion object {
        val mapper = jacksonObjectMapper()
        const val MAX_USER_ID_LEN = 64
        const val MAX_DELETE_DAYS = 400
    }
}
