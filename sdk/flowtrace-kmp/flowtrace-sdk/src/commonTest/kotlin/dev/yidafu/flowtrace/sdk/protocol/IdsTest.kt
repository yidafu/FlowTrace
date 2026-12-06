package dev.yidafu.flowtrace.sdk.protocol

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** UUID 生成测试（02 §7）：v7 时间有序 + 版本/变体位；v5 与 python/后端跨端一致。 */
class IdsTest {
    @Test
    fun `uuid7格式与版本位`() {
        val id = Ids.uuid7(1_735_689_600_000)
        // RFC 9562 v7：版本位 7、变体位 10
        assertEquals('7', id[14])
        assertTrue(id[19] in "89ab")
        // 前 12 个十六进制字符 = 48bit unix_ts_ms
        val tsHex = id.substring(0, 8) + id.substring(9, 13)
        val ts = tsHex.toLong(16)
        assertEquals(1_735_689_600_000L, ts)
        // 合法去重
        assertEquals(36, id.length)
    }

    @Test
    fun `uuid7同毫秒不重复`() {
        val seen = mutableSetOf<String>()
        repeat(10_000) { seen.add(Ids.uuid7(1_735_689_600_000)) }
        assertEquals(10_000, seen.size)
    }

    @Test
    fun `uuid5与python跨端一致`() {
        // 期望值由 python uuid.uuid5(POINT_NS, name) 计算（后端 Ids.kt 同算法）
        assertEquals(
            "347416ae-cb78-5a8d-8717-f55f33bbd959",
            Ids.uuid5(Ids.POINT_NS, "0192c40a-7000-7000-8000-000000000001:0"),
        )
        assertEquals(
            "4ddab8c2-2c14-5004-bd00-f493af753adc",
            Ids.uuid5(Ids.POINT_NS, "0192c40a-7000-7000-8000-000000000001:1"),
        )
        assertEquals(
            "9945ce72-a89b-5c9b-939f-49ffd28532d0",
            Ids.uuid5(Ids.SEGMENT_NS, "u:s:123"),
        )
        assertEquals("347416ae-cb78-5a8d-8717-f55f33bbd959", Ids.pointId("0192c40a-7000-7000-8000-000000000001", 0))
    }
}
