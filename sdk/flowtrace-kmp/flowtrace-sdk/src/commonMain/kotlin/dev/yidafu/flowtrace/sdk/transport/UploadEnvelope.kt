package dev.yidafu.flowtrace.sdk.transport

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

/**
 * 上报响应解析（04 §1.4 统一信封 + 05 §6.2 动态调速）。
 * 信封：`{code, message, data, traceId, retryAfterSec?, details?}`（失败 data=null，null 字段必须出现）；
 * data：`{batchId, accepted, deduplicated, nextUploadIntervalSec, serverTsMs}`。
 */
@Serializable
data class UploadEnvelope(
    val code: String,
    val message: String? = null,
    val data: UploadData? = null,
    val traceId: String? = null,
    val retryAfterSec: Long? = null,
    val details: Map<String, kotlinx.serialization.json.JsonElement>? = null,
)

@Serializable
data class UploadData(
    val batchId: String? = null,
    val accepted: Int? = null,
    val deduplicated: Boolean? = null,
    val nextUploadIntervalSec: Int? = null,
    val serverTsMs: Long? = null,
)

object UploadEnvelopeParser {
    private val json =
        Json {
            ignoreUnknownKeys = true
            isLenient = true
        }

    fun parse(body: ByteArray): UploadEnvelope? =
        try {
            json.decodeFromString(UploadEnvelope.serializer(), body.decodeToString())
        } catch (_: Exception) {
            null
        }

    /** nextUploadIntervalSec clamp [10,300]（04 §2.3 / 05 §6.2）。 */
    fun clampIntervalSec(sec: Int?): Int? = sec?.let { it.coerceIn(MIN_INTERVAL_SEC, MAX_INTERVAL_SEC) }

    const val MIN_INTERVAL_SEC = 10
    const val MAX_INTERVAL_SEC = 300
}
