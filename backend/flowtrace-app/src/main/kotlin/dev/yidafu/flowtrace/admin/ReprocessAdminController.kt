package dev.yidafu.flowtrace.admin

import dev.yidafu.flowtrace.admin.dto.DlqBatchListResponse
import dev.yidafu.flowtrace.admin.dto.ReprocessRequest
import dev.yidafu.flowtrace.admin.dto.ReprocessResponse
import dev.yidafu.flowtrace.admin.service.DlqQueryService
import dev.yidafu.flowtrace.admin.service.ReprocessService
import dev.yidafu.flowtrace.shared.web.ApiErrorCode
import dev.yidafu.flowtrace.shared.web.ApiResult
import dev.yidafu.flowtrace.shared.web.InvalidCursorException
import dev.yidafu.flowtrace.shared.web.apiError
import dev.yidafu.flowtrace.shared.web.apiOk
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID

/** 重处理与死信控制器（docs/design/04-api.md §5，scope=trace:admin）。 */
@RestController
class ReprocessAdminController(
    private val reprocess: ReprocessService,
    private val dlqQuery: DlqQueryService,
) {
    /** POST /v1/admin/reprocess：user-day 写 dirty_day；dlq 原字节重投主 topic。 */
    @PostMapping("/v1/admin/reprocess")
    fun reprocess(
        @RequestBody request: ReprocessRequest,
        @RequestHeader("X-User-Id", required = false) actor: String?,
    ): ApiResult<ReprocessResponse> {
        val operator = actor?.takeIf { it.isNotBlank() } ?: "system:admin"
        val result =
            when (request.type) {
                "user-day" -> {
                    val userId = request.userId?.takeIf { it.isNotBlank() } ?: return badRequest("userId 必填")
                    val day = request.day ?: return badRequest("day 必填")
                    if (day.isAfter(LocalDate.now(ZoneOffset.UTC))) return badRequest("day 不能是未来日期")
                    reprocess.reprocessUserDay(userId, day, operator)
                }

                "dlq" -> {
                    val ids = request.batchIds?.filter { it.isNotBlank() } ?: return badRequest("batchIds 必填")
                    if (ids.isEmpty() || ids.size > MAX_BATCH_IDS) return badRequest("batchIds 数量必须在 1..$MAX_BATCH_IDS 之间")
                    if (ids.any { runCatching { UUID.fromString(it) }.isFailure }) return badRequest("batchIds 必须是 UUID")
                    reprocess.reprocessDlq(ids, operator)
                }

                else -> return badRequest("type 必须是 user-day 或 dlq")
            }
        // 两种重放都在请求线程内同步完成（dlq 逐条 send().get，最坏数十分钟），返回时状态已是
        // 终态——200 才如实；202 Accepted 暗示异步受理，与响应体里的 DONE/FAILED 自相矛盾（04 §5）
        return apiOk(result)
    }

    /** GET /v1/admin/dlq/batches?cursor=&reason=（batchId、device、错误、时间）。 */
    @GetMapping("/v1/admin/dlq/batches")
    fun listDlqBatches(
        @RequestParam("cursor", required = false) cursor: String?,
        @RequestParam("reason", required = false) reason: String?,
        @RequestParam("limit", defaultValue = "100") limit: Int,
    ): ApiResult<DlqBatchListResponse> {
        if (limit !in 1..MAX_LIMIT) return badRequest("limit 必须在 1..$MAX_LIMIT 之间")
        val page =
            try {
                dlqQuery.list(reason, limit, cursor)
            } catch (ex: InvalidCursorException) {
                return badRequest(ex.message ?: "非法分页游标")
            }
        return apiOk(page)
    }

    private fun <T> badRequest(message: String): ApiResult<T> = apiError(HttpStatus.BAD_REQUEST, ApiErrorCode.VALIDATION_ERROR, message)

    private companion object {
        const val MAX_BATCH_IDS = 500
        const val MAX_LIMIT = 500
    }
}
