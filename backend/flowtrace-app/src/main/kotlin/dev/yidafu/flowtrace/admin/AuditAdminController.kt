package dev.yidafu.flowtrace.admin

import dev.yidafu.flowtrace.admin.dto.AuditLogListResponse
import dev.yidafu.flowtrace.admin.service.AuditQueryService
import dev.yidafu.flowtrace.shared.web.ApiErrorCode
import dev.yidafu.flowtrace.shared.web.ApiResult
import dev.yidafu.flowtrace.shared.web.InvalidCursorException
import dev.yidafu.flowtrace.shared.web.apiError
import dev.yidafu.flowtrace.shared.web.apiOk
import org.springframework.format.annotation.DateTimeFormat
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.Instant

/** 审计查询控制器（docs/design/04-api.md §5，scope=trace:admin）。 */
@RestController
@RequestMapping("/v1/admin/audit")
class AuditAdminController(
    private val service: AuditQueryService,
) {
    /** GET /v1/admin/audit?actor=&action=&start=&end=&cursor= ，end 独占。 */
    @GetMapping
    fun listAuditLogs(
        @RequestParam("actor", required = false) actor: String?,
        @RequestParam("action", required = false) action: String?,
        @RequestParam("start", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) start: Instant?,
        @RequestParam("end", required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) end: Instant?,
        @RequestParam("limit", defaultValue = "100") limit: Int,
        @RequestParam("cursor", required = false) cursor: String?,
    ): ApiResult<AuditLogListResponse> {
        if (limit !in 1..MAX_LIMIT) return badRequest("limit 必须在 1..$MAX_LIMIT 之间")
        if (start != null && end != null && !start.isBefore(end)) return badRequest("start 必须早于 end")
        val page =
            try {
                service.list(actor, action, start, end, limit, cursor)
            } catch (ex: InvalidCursorException) {
                return badRequest(ex.message ?: "非法分页游标")
            }
        return apiOk(page)
    }

    private fun <T> badRequest(message: String): ApiResult<T> = apiError(HttpStatus.BAD_REQUEST, ApiErrorCode.VALIDATION_ERROR, message)

    private companion object {
        const val MAX_LIMIT = 500
    }
}
