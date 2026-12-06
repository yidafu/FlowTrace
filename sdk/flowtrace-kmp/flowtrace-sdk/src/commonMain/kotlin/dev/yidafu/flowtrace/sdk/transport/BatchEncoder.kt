package dev.yidafu.flowtrace.sdk.transport

import dev.yidafu.flowtrace.sdk.protocol.GzipCodec
import dev.yidafu.flowtrace.sdk.queue.BatchChannel
import dev.yidafu.flowtrace.sdk.queue.PointRow
import dev.yidafu.flowtrace.v1.Channel
import dev.yidafu.flowtrace.v1.GeoBase
import dev.yidafu.flowtrace.v1.LocationSource
import dev.yidafu.flowtrace.v1.SdkInfo
import dev.yidafu.flowtrace.v1.TraceBatchHeader
import dev.yidafu.flowtrace.v1.TraceBatchRequest
import dev.yidafu.flowtrace.v1.TracePointDelta

/**
 * 批编码（02 §4.2 / 05 §6.3）：Protobuf + Delta + GZIP。
 *
 * 编码前置断言：points 1..500、已按 ts 升序、header.base = 首点绝对值、链式增量
 * d[i] = points[i] − prev（首点全 0，proto3 省略）。压缩前上限 1MB（超限拆批的断言）。
 * rows 必须按 batch_idx 排序传入——重试输出与首次完全一致的字节（§4.3 不变式）。
 */
object BatchEncoder {
    const val SCHEMA_VERSION = "1.0"
    const val MAX_POINTS = 500
    const val MAX_RAW_BYTES = 1_048_576 // 1MB（压缩前，编码器断言）

    /** 编码头信息（batchId 已由组批生成；sdk 信息来自 DeviceEnv + config）。 */
    data class HeaderInfo(
        val batchId: String,
        val deviceId: String,
        val userId: String,
        val sessionId: String?,
        val taskId: String?,
        val channel: BatchChannel,
        val sdkVersion: String,
        val appVersion: String,
        val platform: String,
        val osVersion: String,
        val model: String,
        val clientTsMs: Long,
    )

    /** 编码为 pre-gzip protobuf 字节（golden vectors 的一致性锚就是这段字节）。 */
    fun encode(
        header: HeaderInfo,
        rows: List<PointRow>,
    ): ByteArray {
        require(rows.isNotEmpty()) { "空批（points.length in 1..500）" }
        require(rows.size <= MAX_POINTS) { "点数超限：${rows.size} > $MAX_POINTS" }
        for (i in 1 until rows.size) {
            check(rows[i].tsMs >= rows[i - 1].tsMs) { "点未按 ts 升序（idx=$i）" }
        }
        val base = rows.first()
        val wireHeader =
            TraceBatchHeader(
                batch_id = header.batchId,
                schema_version = SCHEMA_VERSION,
                device_id = header.deviceId,
                user_id = header.userId,
                session_id = header.sessionId.orEmpty(),
                task_id = header.taskId.orEmpty(),
                base = GeoBase(ts_ms = base.tsMs, lat_q = base.latQ, lng_q = base.lngQ),
                channel =
                    when (header.channel) {
                        BatchChannel.REALTIME -> Channel.CHANNEL_REALTIME
                        BatchChannel.BACKFILL -> Channel.CHANNEL_BACKFILL
                    },
                sdk =
                    SdkInfo(
                        sdk_version = header.sdkVersion,
                        app_version = header.appVersion,
                        platform = header.platform,
                        os_version = header.osVersion,
                        model = header.model,
                    ),
                client_ts_ms = header.clientTsMs,
            )
        val points =
            rows.mapIndexed { i, p ->
                val prev = if (i == 0) base else rows[i - 1]
                TracePointDelta(
                    d_ts = p.tsMs - prev.tsMs,
                    d_lat = p.latQ - prev.latQ,
                    d_lng = p.lngQ - prev.lngQ,
                    accuracy_cm = p.accuracyCm ?: 0,
                    speed_mps = p.speedMps ?: 0f,
                    bearing_deg = p.bearingDeg ?: 0,
                    altitude_cm = p.altitudeCm ?: 0,
                    source = toWireSource(p.source),
                    flags = p.flags,
                )
            }
        val request = TraceBatchRequest(header_ = wireHeader, points = points)
        val bytes = TraceBatchRequest.ADAPTER.encode(request)
        check(bytes.size <= MAX_RAW_BYTES) { "压缩前批次超 1MB：${bytes.size}B（需拆批）" }
        return bytes
    }

    /** 编码 + GZIP（level 6），即上报请求体。 */
    fun encodeGzipped(
        header: HeaderInfo,
        rows: List<PointRow>,
    ): ByteArray = GzipCodec.compress(encode(header, rows))

    private fun toWireSource(source: Int): LocationSource =
        when (source) {
            1 -> LocationSource.SOURCE_GPS
            2 -> LocationSource.SOURCE_NETWORK
            4 -> LocationSource.SOURCE_MANUAL
            else -> LocationSource.SOURCE_FUSED
        }
}
