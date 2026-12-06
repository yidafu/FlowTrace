package dev.yidafu.flowtrace.sdk

import dev.yidafu.flowtrace.sdk.inspect.QueueStats
import kotlinx.serialization.Serializable

/**
 * 诊断聚合（05 §2.1 getDiagnostics / §6.1：成功率、attempt 分布、字节数——运营对账「上报成功率 >99%」）。
 * 【待评审】文档未给完整字段定义，就地定最小集合；只含计数与状态，不含坐标（§7）。
 */
@Serializable
data class Diagnostics(
    val started: Boolean,
    val mode: String,
    val nextIntervalSec: Int?,
    val queue: QueueStats,
    val uploadTotal: Long,
    val uploadOk: Long,
    /** ok / total（total=0 时为 null）。 */
    val uploadSuccessRate: Double?,
    val bytesSent: Long,
    /** attempt 次数直方图（键为第 N 次失败后的重试，0 = 一次成功）。 */
    val attemptsHistogram: Map<Int, Long>,
    val lastError: String?,
)
