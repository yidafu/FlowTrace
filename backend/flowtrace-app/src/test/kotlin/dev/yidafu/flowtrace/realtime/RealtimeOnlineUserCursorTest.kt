package dev.yidafu.flowtrace.realtime

import dev.yidafu.flowtrace.realtime.dto.RealtimeOnlineUserCursor
import dev.yidafu.flowtrace.shared.web.CursorCodec
import dev.yidafu.flowtrace.shared.web.InvalidCursorException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

class RealtimeOnlineUserCursorTest {
    private val codec = CursorCodec()

    @Test
    fun `在线游标往返保持 score 与 userId`() {
        val cursor = RealtimeOnlineUserCursor(1_763_376_000_000L, "u-1")

        val decoded = codec.decode(codec.encode(cursor), RealtimeOnlineUserCursor::class.java)

        assertEquals(cursor, decoded)
    }

    @Test
    fun `首屏游标的 userId 可省略`() {
        val decoded = codec.decode(codec.encode(RealtimeOnlineUserCursor(1_763_376_000_000L)), RealtimeOnlineUserCursor::class.java)

        assertEquals(1_763_376_000_000L, decoded.t)
        assertNull(decoded.u)
    }

    @Test
    fun `非法游标抛 InvalidCursorException 供控制器转 400`() {
        assertFailsWith<InvalidCursorException> {
            codec.decode("!!!", RealtimeOnlineUserCursor::class.java)
        }
    }
}
