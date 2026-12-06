package dev.yidafu.flowtrace.sdk.protocol

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** GzipCodec expect/actual 往返测试（各目标跑各自实现；level 6 / 解压上限守卫）。 */
class GzipCodecTest {
    @Test
    fun `往返一致`() {
        val data = ByteArray(64 * 1024) { (it % 251).toByte() } // 可压缩数据
        val compressed = GzipCodec.compress(data)
        assertTrue(compressed.size < data.size / 2, "可压缩数据压缩后应显著变小：${compressed.size}")
        assertEquals(data.toList(), GzipCodec.decompress(compressed).toList())
    }

    @Test
    fun `空数据往返`() {
        val compressed = GzipCodec.compress(ByteArray(0))
        assertEquals(0, GzipCodec.decompress(compressed).size)
    }

    @Test
    fun `解压超限拒收`() {
        val big = ByteArray(300 * 1024) { 0x41 } // 300KB 全 'A' → 压缩后极小
        val compressed = GzipCodec.compress(big)
        assertTrue(compressed.size < 1024)
        val e =
            assertFailsWith<Exception> {
                GzipCodec.decompress(compressed, maxBytes = 100 * 1024)
            }
        assertTrue(e.message!!.contains("超限"), "应报解压超限：${e.message}")
    }
}
