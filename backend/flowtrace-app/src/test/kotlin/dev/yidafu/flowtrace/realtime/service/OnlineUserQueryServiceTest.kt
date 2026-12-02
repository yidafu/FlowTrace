package dev.yidafu.flowtrace.realtime.service

import dev.yidafu.flowtrace.realtime.config.RealtimeQueryProperties
import dev.yidafu.flowtrace.realtime.dto.RealtimeOnlineUserCursor
import dev.yidafu.flowtrace.shared.cache.LatestPosition
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import dev.yidafu.flowtrace.shared.cache.OnlineUserEntry
import dev.yidafu.flowtrace.shared.cache.OnlineUserIndex
import dev.yidafu.flowtrace.shared.web.CursorCodec
import org.mockito.Mockito
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OnlineUserQueryServiceTest {
    private val nowMs = 1_763_376_000_000L
    private val floorMs = (nowMs - 600_000L).toDouble()
    private val clock = Clock.fixed(Instant.ofEpochMilli(nowMs), ZoneOffset.UTC)
    private val props = RealtimeQueryProperties()
    private val codec = CursorCodec()
    private val index = Mockito.mock(OnlineUserIndex::class.java)
    private val positions = Mockito.mock(LatestPositionStore::class.java)
    private val service = OnlineUserQueryService(index, positions, codec, props, clock)

    private fun position(userId: String) =
        LatestPosition(
            userId = userId,
            deviceId = "d-$userId",
            tsMs = nowMs - 1_000L,
            latQ = 391_234_567,
            lngQ = 1_161_234_567,
            accuracyCm = 800L,
            speedMps = 1.3,
            updatedAtMs = nowMs - 500L,
        )

    @Test
    fun `分页多取一条生成 nextCursor 与 hasMore`() {
        val entries = listOf(OnlineUserEntry("u-1", nowMs - 100), OnlineUserEntry("u-2", nowMs - 200), OnlineUserEntry("u-3", nowMs - 300))
        Mockito.`when`(index.rangeSince(floorMs, nowMs, null, 3L)).thenReturn(entries)
        Mockito.`when`(index.countSince(floorMs)).thenReturn(42L)

        val response = service.listOnlineUsers(RealtimeOnlineUserCursor(nowMs), 2, false)

        assertEquals(2, response.users.size)
        assertEquals(listOf("u-1", "u-2"), response.users.map { it.userId })
        assertTrue(response.hasMore)
        assertEquals(42L, response.totalOnline)
        assertNotNull(response.nextCursor)
        val decoded = codec.decode(response.nextCursor, RealtimeOnlineUserCursor::class.java)
        assertEquals(RealtimeOnlineUserCursor(nowMs - 200L, "u-2"), decoded)
        Mockito.verify(index).rangeSince(floorMs, nowMs, null, 3L)
    }

    @Test
    fun `includeLocation 为 false 不读位置，为 true 批量补坐标`() {
        val entries = listOf(OnlineUserEntry("u-1", nowMs - 100), OnlineUserEntry("u-2", nowMs - 200))
        Mockito.`when`(index.rangeSince(floorMs, nowMs, null, 3L)).thenReturn(entries)

        service.listOnlineUsers(RealtimeOnlineUserCursor(nowMs), 2, false)
        Mockito.verify(positions, Mockito.never()).findAll(Mockito.anyList())

        Mockito
            .`when`(positions.findAll(listOf("u-1", "u-2")))
            .thenReturn(mapOf("u-1" to position("u-1")))
        val response = service.listOnlineUsers(RealtimeOnlineUserCursor(nowMs), 2, true)

        assertNotNull(response.users[0].position)
        assertEquals(391_234_567L, response.users[0].position!!.latE7)
        assertNull(response.users[1].position)
        assertEquals("", response.users[1].deviceId)
        assertFalse(response.hasMore)
        assertNull(response.nextCursor)
    }

    @Test
    fun `空清单返回 200 空数组且不生成游标`() {
        Mockito.`when`(index.rangeSince(floorMs, nowMs, null, 3L)).thenReturn(emptyList())
        Mockito.`when`(index.countSince(floorMs)).thenReturn(0L)

        val response = service.listOnlineUsers(RealtimeOnlineUserCursor(nowMs), 2, false)

        assertEquals(emptyList<Any>(), response.users)
        assertEquals(0L, response.totalOnline)
        assertFalse(response.hasMore)
        assertNull(response.nextCursor)
    }

    @Test
    fun `后续页把游标 score 与 userId 下推到索引`() {
        val cursor = RealtimeOnlineUserCursor(nowMs - 100L, "u-1")
        Mockito.`when`(index.rangeSince(floorMs, cursor.t, cursor.u, 3L)).thenReturn(emptyList())

        service.listOnlineUsers(cursor, 2, false)

        Mockito.verify(index).rangeSince(floorMs, nowMs - 100L, "u-1", 3L)
    }
}
