package dev.yidafu.flowtrace.realtime

import dev.yidafu.flowtrace.realtime.config.RealtimeQueryProperties
import dev.yidafu.flowtrace.realtime.dto.OnlineUsersResponse
import dev.yidafu.flowtrace.realtime.service.OnlineUserQueryService
import dev.yidafu.flowtrace.shared.cache.LatestPosition
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import dev.yidafu.flowtrace.shared.web.ApiResponse
import dev.yidafu.flowtrace.shared.web.CursorCodec
import org.mockito.Mockito
import org.springframework.http.HttpStatus
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class RealtimeLocationControllerTest {
    private val nowMs = 1_763_376_000_000L
    private val clock = Clock.fixed(Instant.ofEpochMilli(nowMs), ZoneOffset.UTC)
    private val props = RealtimeQueryProperties().apply { locationStaleMs = 300_000L }
    private val codec = CursorCodec()
    private val store = Mockito.mock(LatestPositionStore::class.java)
    private val queryService = Mockito.mock(OnlineUserQueryService::class.java)
    private val controller = RealtimeLocationController(store, queryService, codec, props, clock)

    private fun position(updatedAtMs: Long) =
        LatestPosition(
            userId = "u-1",
            deviceId = "d-1",
            tsMs = updatedAtMs - 10_000L,
            latQ = 391_234_567,
            lngQ = 1_161_234_567,
            accuracyCm = 800L,
            updatedAtMs = updatedAtMs,
        )

    @Test
    fun `最新位置在窗口内返回 200 且 stale=false`() {
        Mockito.`when`(store.find("u-1")).thenReturn(position(nowMs - 60_000L))

        val result = controller.latestLocation("u-1")

        assertEquals(HttpStatus.OK, result.statusCode)
        val body = (result.body as ApiResponse<*>).data as dev.yidafu.flowtrace.realtime.dto.LatestLocationResponse
        assertFalse(body.stale)
        assertEquals(39.1234567, body.lat, 0.0000001)
        assertEquals(116.1234567, body.lng, 0.0000001)
    }

    @Test
    fun `过期位置仍返回 200 且 stale=true`() {
        Mockito.`when`(store.find("u-1")).thenReturn(position(nowMs - 300_001L))

        val result = controller.latestLocation("u-1")

        assertEquals(HttpStatus.OK, result.statusCode)
        assertTrue(((result.body as ApiResponse<*>).data as dev.yidafu.flowtrace.realtime.dto.LatestLocationResponse).stale)
    }

    @Test
    fun `无数据返回 404 统一错误体`() {
        val result = controller.latestLocation("missing")

        assertEquals(HttpStatus.NOT_FOUND, result.statusCode)
        assertEquals("NOT_FOUND", (result.body as ApiResponse<*>).code)
    }

    @Test
    fun `limit 越界与非法游标返回 400 VALIDATION_ERROR`() {
        val badLimit = controller.onlineUsers(includeLocation = false, limit = 0, cursor = null)
        val badCursor = controller.onlineUsers(includeLocation = false, limit = 100, cursor = "!!!")

        assertEquals(HttpStatus.BAD_REQUEST, badLimit.statusCode)
        assertEquals("VALIDATION_ERROR", (badLimit.body as ApiResponse<*>).code)
        assertEquals(HttpStatus.BAD_REQUEST, badCursor.statusCode)
        assertEquals("VALIDATION_ERROR", (badCursor.body as ApiResponse<*>).code)
    }

    @Test
    fun `首屏用当前时间作游标且在线响应返回规范对象`() {
        Mockito
            .`when`(
                queryService.listOnlineUsers(
                    dev.yidafu.flowtrace.realtime.dto
                        .RealtimeOnlineUserCursor(nowMs),
                    100,
                    false,
                ),
            ).thenReturn(OnlineUsersResponse(emptyList(), 0L, 600_000L, nowMs, null, false))

        val result = controller.onlineUsers(includeLocation = false, limit = 100, cursor = null)

        assertEquals(HttpStatus.OK, result.statusCode)
        val body = (result.body as ApiResponse<*>).data as OnlineUsersResponse
        assertEquals(0, body.users.size)
        assertEquals(600_000L, body.onlineWindowMs)
        assertEquals(nowMs, body.serverTsMs)
    }
}
