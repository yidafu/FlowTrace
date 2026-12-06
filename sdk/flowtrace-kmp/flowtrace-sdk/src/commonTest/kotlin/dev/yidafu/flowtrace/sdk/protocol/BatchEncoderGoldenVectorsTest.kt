package dev.yidafu.flowtrace.sdk.protocol

import dev.yidafu.flowtrace.sdk.queue.BatchChannel
import dev.yidafu.flowtrace.sdk.queue.PointRow
import dev.yidafu.flowtrace.sdk.transport.BatchEncoder
import dev.yidafu.flowtrace.v1.TraceBatchRequest
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okio.Buffer
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * golden vectors 全量对拍（05 §11 / 02 §8）：KMP 编码器 vs python 生成字节（sha256ProtobufRaw），
 * 并解压 .bin 验证 Delta 解码语义（= expectedPoints 绝对值）与 pointId（expectedPointIds）。
 * 不比对 gzip 字节（RFC 1952 传输层兼容）。向量文件缺失（iOS 模拟器环境）时跳过。
 */
class BatchEncoderGoldenVectorsTest {
    private val json = Json { ignoreUnknownKeys = true }

    @Serializable
    private data class VectorCase(
        val name: String,
        val header: VectorHeader,
        val expectedPoints: List<VectorPoint>,
        val expectedPointIds: List<String>,
        val sha256ProtobufRaw: String,
    )

    @Serializable
    private data class VectorHeader(
        val batchId: String,
        val schemaVersion: String,
        val deviceId: String,
        val userId: String,
        val sessionId: String? = null,
        val taskId: String? = null,
        val channel: Int,
        val clientTsMs: Long,
        val base: VectorBase,
    )

    @Serializable
    private data class VectorBase(
        val tsMs: Long,
        val latQ: Long,
        val lngQ: Long,
    )

    @Serializable
    private data class VectorPoint(
        val tsMs: Long,
        val latQ: Long,
        val lngQ: Long,
        val accuracyCm: Int = 0,
        val speedMps: Double = 0.0,
        val bearingDeg: Int = 0,
        val altitudeCm: Int = 0,
        val source: Int = 1,
        val flags: Int = 0,
    )

    private val cases =
        listOf(
            "single-point",
            "walk-20",
            "drive-50-full",
            "backfill-500",
            "negative-coords",
            "dateline",
            "high-latitudes",
            "min-deltas",
        )

    @Test
    fun `goldenVectors字节与语义对拍`() {
        val loaded =
            cases.mapNotNull { name ->
                readGoldenVector("cases/$name.json")?.let { bytes ->
                    json.decodeFromString(VectorCase.serializer(), bytes.decodeToString())
                }
            }
        if (loaded.isEmpty()) {
            println("[skip] golden vectors 不在测试工作目录（iOS 模拟器环境）；对拍由 android 单测覆盖")
            return
        }
        assertEquals(cases.size, loaded.size, "cases 目录应含全部 ${cases.size} 个向量")

        for (case in loaded) {
            val rows =
                case.expectedPoints.map { p ->
                    PointRow(
                        id = "row",
                        tsMs = p.tsMs,
                        latQ = p.latQ,
                        lngQ = p.lngQ,
                        accuracyCm = p.accuracyCm.takeIf { it != 0 },
                        speedMps = p.speedMps.toFloat().takeIf { it != 0f },
                        bearingDeg = p.bearingDeg.takeIf { it != 0 },
                        altitudeCm = p.altitudeCm.takeIf { it != 0 },
                        source = p.source,
                        flags = p.flags,
                    )
                }
            val channel = if (case.header.channel == 2) BatchChannel.BACKFILL else BatchChannel.REALTIME
            val headerInfo =
                BatchEncoder.HeaderInfo(
                    batchId = case.header.batchId,
                    deviceId = case.header.deviceId,
                    userId = case.header.userId,
                    sessionId = case.header.sessionId,
                    taskId = case.header.taskId,
                    channel = channel,
                    sdkVersion = "0.1.0",
                    appVersion = "1.0.0",
                    platform = "android",
                    osVersion = "34",
                    model = "Pixel 8",
                    clientTsMs = case.header.clientTsMs,
                )

            // 1. 字节级一致性锚：pre-gzip protobuf sha256 == python 生成值
            val encoded = BatchEncoder.encode(headerInfo, rows)
            val sha256 = Buffer().apply { write(encoded) }.sha256().hex()
            assertEquals(case.sha256ProtobufRaw, sha256, "case=${case.name} pre-gzip 字节不一致")

            // 2. 解码语义：解压 .bin 后 Delta 展开 == expectedPoints 绝对值
            val bin = readGoldenVector("cases/${case.name}.bin")
            if (bin != null) {
                val decoded = GzipCodec.decompress(bin)
                val request = TraceBatchRequest.ADAPTER.decode(decoded)
                val h = requireNotNull(request.header_) { "case=${case.name} 缺批头" }
                assertEquals(case.header.batchId, h.batch_id, "case=${case.name}")
                assertEquals(case.header.base.tsMs, h.base?.ts_ms, "case=${case.name}")
                var prevTs = h.base?.ts_ms ?: 0L
                var prevLat = h.base?.lat_q ?: 0L
                var prevLng = h.base?.lng_q ?: 0L
                assertEquals(rows.size, request.points.size, "case=${case.name} 点数")
                for ((idx, wirePoint) in request.points.withIndex()) {
                    prevTs += wirePoint.d_ts
                    prevLat += wirePoint.d_lat
                    prevLng += wirePoint.d_lng
                    assertEquals(rows[idx].tsMs, prevTs, "case=${case.name} idx=$idx ts")
                    assertEquals(rows[idx].latQ, prevLat, "case=${case.name} idx=$idx lat")
                    assertEquals(rows[idx].lngQ, prevLng, "case=${case.name} idx=$idx lng")
                    // 首点 delta 全 0（proto3 省略语义）
                    if (idx == 0) {
                        assertEquals(0L, wirePoint.d_ts, "case=${case.name} 首点 d_ts")
                    }
                }
            }

            // 3. pointId 派生：UUIDv5(POINT_NS, "{batchId}:{idx}") 与 python 一致
            for ((idx, expectedId) in case.expectedPointIds.withIndex()) {
                assertEquals(expectedId, Ids.pointId(case.header.batchId, idx), "case=${case.name} idx=$idx")
            }
            assertTrue(case.expectedPointIds.isNotEmpty() || rows.isEmpty())
        }
    }
}
