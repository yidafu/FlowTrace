package dev.yidafu.flowtrace.sdk.protocol

import kotlin.random.Random

/**
 * 标识生成（02 §7 / 决策 D3）。
 *
 * - `uuid7`：batchId / 点行 id / sessionId 的来源，RFC 9562 v7（时间有序，索引友好）。
 * - `uuid5`：与后端 `Ids.v5` 同算法（SHA-1，RFC 9562 §5.5），golden vector 的 expectedPointIds
 *   断言复用本实现（服务端派生 pointId，SDK 不上传，但测试要对拍）。
 *
 * 命名空间常量与 `backend/.../Ids.kt` 双端同值，改动等于改协议（须重跑 golden vectors）。
 */
object Ids {
    /** pointId 命名空间：`UUIDv5(POINT_NS, "{batchId}:{idx}")`。 */
    const val POINT_NS: String = "7d1a6b34-8f2c-4e5a-9b0d-1c2e3f4a5b6c"

    /** segmentId 命名空间（SDK 侧仅测试对拍用）。 */
    const val SEGMENT_NS: String = "3e9f2a7c-6d4b-4c8e-8a1f-2b3c4d5e6f7a"

    /** RFC 9562 UUIDv7：unix_ts_ms(48) | ver(4)=7 | rand_a(12) | var(2)=10 | rand_b(62)。 */
    fun uuid7(
        nowMs: Long,
        random: Random = Random.Default,
    ): String {
        val bytes = ByteArray(16)
        random.nextBytes(bytes)
        // 版本位（第 7 字节高 4 位 = 0111）与变体位（第 9 字节高 2 位 = 10）
        bytes[6] = ((bytes[6].toInt() and 0x0F) or 0x70).toByte()
        bytes[8] = ((bytes[8].toInt() and 0x3F) or 0x80).toByte()
        // 48bit unix_ts_ms 大端写入前 6 字节
        bytes[0] = (nowMs ushr 40).toByte()
        bytes[1] = (nowMs ushr 32).toByte()
        bytes[2] = (nowMs ushr 24).toByte()
        bytes[3] = (nowMs ushr 16).toByte()
        bytes[4] = (nowMs ushr 8).toByte()
        bytes[5] = nowMs.toByte()
        return bytes.toUuidString()
    }

    /** UUIDv5：`SHA-1(namespace 字节 || name UTF-8)` **取前 16 字节** + 版本/变体位（RFC 9562 §5.5）。 */
    fun uuid5(
        namespace: String,
        name: String,
    ): String {
        val digest = sha1(uuidToBytes(namespace) + name.encodeToByteArray())
        val hash = digest.copyOf(16) // SHA-1 输出 20 字节，v5 取前 16（与后端 Ids ByteBuffer.wrap(hash,0,16) 同语义）
        hash[6] = ((hash[6].toInt() and 0x0F) or 0x50).toByte()
        hash[8] = ((hash[8].toInt() and 0x3F) or 0x80).toByte()
        return hash.toUuidString()
    }

    /** 点级幂等键（02 §7）：`UUIDv5(POINT_NS, "{batchId}:{idx}")`，batchId 用原样字符串。 */
    fun pointId(
        batchId: String,
        idx: Int,
    ): String = uuid5(POINT_NS, "$batchId:$idx")

    /** UUID 字符串 → 16 字节（去连字符按十六进制解析）。 */
    private fun uuidToBytes(uuid: String): ByteArray {
        val hex = uuid.replace("-", "")
        require(hex.length == 32) { "非法 UUID：$uuid" }
        return ByteArray(16) { i -> hex.substring(i * 2, i * 2 + 2).toInt(16).toByte() }
    }

    private fun ByteArray.toUuidString(): String {
        val hex = "0123456789abcdef"
        val sb = StringBuilder(36)
        for (i in indices) {
            if (i == 4 || i == 6 || i == 8 || i == 10) sb.append('-')
            val b = this[i].toInt() and 0xFF
            sb.append(hex[b ushr 4]).append(hex[b and 0x0F])
        }
        return sb.toString()
    }
}
