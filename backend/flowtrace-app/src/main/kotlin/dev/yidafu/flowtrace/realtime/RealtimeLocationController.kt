package dev.yidafu.flowtrace.realtime

import dev.yidafu.flowtrace.realtime.config.RealtimeQueryProperties
import dev.yidafu.flowtrace.realtime.dto.LatestLocationResponse
import dev.yidafu.flowtrace.realtime.dto.OnlineUsersResponse
import dev.yidafu.flowtrace.realtime.dto.RealtimeOnlineUserCursor
import dev.yidafu.flowtrace.realtime.dto.toLocationResponse
import dev.yidafu.flowtrace.realtime.service.OnlineUserQueryService
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import dev.yidafu.flowtrace.shared.web.ApiErrorCode
import dev.yidafu.flowtrace.shared.web.ApiResult
import dev.yidafu.flowtrace.shared.web.CursorCodec
import dev.yidafu.flowtrace.shared.web.InvalidCursorException
import dev.yidafu.flowtrace.shared.web.apiError
import dev.yidafu.flowtrace.shared.web.apiOk
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.Clock

/**
 * 实时位置控制器（docs/design/04-api.md §3）：
 * `GET /v1/users/{userId}/location`（scope=trace:read）与
 * `GET /v1/users/online`（scope=trace:admin，网关于该路径单独放行）。
 */
@RestController
class RealtimeLocationController(
    private val positions: LatestPositionStore,
    private val queryService: OnlineUserQueryService,
    private val codec: CursorCodec,
    private val props: RealtimeQueryProperties,
    private val clock: Clock,
) {
    /**
     * 查询用户最新位置（来源：Redis）。无数据 → 404；过期数据仍返回 200 且 `stale=true`。
     * 阈值来自 `flowtrace.query.location-stale-ms`，与在线窗口相互独立。
     */
    @GetMapping("/v1/users/{userId}/location")
    fun latestLocation(
        @PathVariable("userId") userId: String,
    ): ApiResult<LatestLocationResponse> {
        val position =
            positions.find(userId)
                ?: return apiError<LatestLocationResponse>(HttpStatus.NOT_FOUND, ApiErrorCode.NOT_FOUND, "用户最新位置不存在")
        val stale = clock.millis() - position.updatedAtMs > props.locationStaleMs
        return apiOk(position.toLocationResponse(stale))
    }

    /**
     * 查询在线用户清单（04 §3）。在线 = `lastSeenMs ∈ [now - onlineWindowMs, now]`，
     * 游标是 `(lastSeenMs, userId)` 的 base64url 不透明串；空清单返回 200 + 空数组。
     */
    @GetMapping("/v1/users/online")
    fun onlineUsers(
        @RequestParam("includeLocation", defaultValue = "false") includeLocation: Boolean,
        @RequestParam("limit", defaultValue = "100") limit: Int,
        @RequestParam("cursor", required = false) cursor: String?,
    ): ApiResult<OnlineUsersResponse> {
        if (limit !in 1..MAX_LIMIT) {
            return badRequest("limit 必须在 1..$MAX_LIMIT 之间")
        }
        val decoded =
            if (cursor.isNullOrBlank()) {
                RealtimeOnlineUserCursor(clock.millis())
            } else {
                try {
                    codec.decode(cursor, RealtimeOnlineUserCursor::class.java)
                } catch (ex: InvalidCursorException) {
                    return badRequest("非法分页游标")
                }
            }
        return apiOk(queryService.listOnlineUsers(decoded, limit, includeLocation))
    }

    private fun <T> badRequest(message: String): ApiResult<T> = apiError(HttpStatus.BAD_REQUEST, ApiErrorCode.VALIDATION_ERROR, message)

    private companion object {
        const val MAX_LIMIT = 1000
    }
}
