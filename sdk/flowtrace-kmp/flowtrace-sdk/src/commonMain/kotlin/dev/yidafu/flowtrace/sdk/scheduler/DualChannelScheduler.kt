package dev.yidafu.flowtrace.sdk.scheduler

import dev.yidafu.flowtrace.sdk.FlowtraceEvent
import dev.yidafu.flowtrace.sdk.config.FlowtraceConfig
import dev.yidafu.flowtrace.sdk.protocol.GzipCodec
import dev.yidafu.flowtrace.sdk.protocol.Ids
import dev.yidafu.flowtrace.sdk.queue.BatchChannel
import dev.yidafu.flowtrace.sdk.queue.QueueRepository
import dev.yidafu.flowtrace.sdk.system.NetworkMonitor
import dev.yidafu.flowtrace.sdk.system.PowerMonitor
import dev.yidafu.flowtrace.sdk.transport.BatchEncoder
import dev.yidafu.flowtrace.sdk.transport.Uploader
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlin.concurrent.Volatile
import kotlin.random.Random
import kotlin.time.Clock

/**
 * 双通道调度器（05 §5）。
 *
 * 实时通道（§5.1）：T1 定时（intervalSec，被 200 响应 nextUploadIntervalSec 覆盖 clamp [10,300]）、
 * T2 攒够 20 点、T3 模式切换、T4 围栏 enter 立即；去抖 1s；失败按 backoffMs ×(1±0.2 抖动) 退避，
 * attempt 与补传通道独立；退避耗尽 → ABANDONED 静默，等唤醒（网络变化/前台/手动 flush）。
 *
 * 补传通道（§5.2）：准入 WiFi+充电 + 积压（≥200 点或最老 ≥10min）；≤500 点 / ≤256KB（编码后断言，
 * 超限缩批重组）；串行直至清空或让路；flush(force) 跳过准入；后台入口 [runBackfillRound] 供
 * FGS/WorkManager/BGTask 进程内直调。
 *
 * 虚假时钟/随机可注入（§13 测试策略）。
 */
class DualChannelScheduler(
    private val config: FlowtraceConfig,
    private val queue: QueueRepository,
    private val uploader: Uploader,
    private val network: NetworkMonitor,
    private val power: PowerMonitor,
    private val headerProvider: () -> BatchEncoder.HeaderInfo,
    private val clock: Clock = Clock.System,
    private val random: Random = Random.Default,
    private val onEvent: suspend (FlowtraceEvent) -> Unit,
) {
    // ---- 通道状态（内存；intervalSec/lastSuccess 持久化到 meta）----
    private val stateMutex = Mutex()
    private var lastSuccessMs = 0L
    private var intervalSec = config.realtime.minIntervalSec
    private var realtimeBackoffUntilMs = 0L
    private var backfillBackoffUntilMs = 0L
    private var lastRealtimeAttemptMs = 0L // 去抖 1s
    private var realtimeInFlight = false
    private var backfillInFlight = false

    @Volatile private var triggerPending = false // T2/T3 事件驱动请求

    // 诊断（§6.1）
    private var uploadTotal = 0L
    private var uploadOk = 0L
    private var bytesSent = 0L
    private val attemptsHistogram = mutableMapOf<Int, Long>()
    private var lastError: String? = null

    private var ticker: Job? = null

    fun nowMs(): Long = clock.now().toEpochMilliseconds()

    /** 启动 T1 定时循环（1s tick；FGS/前台协程内调用）。 */
    fun start(scope: CoroutineScope) {
        if (ticker?.isActive == true) return
        ticker =
            scope.launch {
                while (isActive) {
                    delay(1_000)
                    try {
                        tick()
                    } catch (e: Exception) {
                        onEvent(FlowtraceEvent.Error("SCHEDULER_TICK", e.message ?: "tick 异常", fatal = false))
                    }
                }
            }
    }

    fun stop() {
        ticker?.cancel()
        ticker = null
    }

    /** meta 恢复（client 启动时调用一次）：nextIntervalSec / lastSuccessTsMs。 */
    suspend fun restoreFromMeta() {
        queue.getMeta(META_NEXT_INTERVAL)?.toIntOrNull()?.let {
            intervalSec = clampIntervalSec(it)
        }
        queue.getMeta(META_LAST_SUCCESS)?.toLongOrNull()?.let { lastSuccessMs = it }
    }

    private fun clampIntervalSec(sec: Int): Int = sec.coerceIn(10, 300)

    /** T1 定时判定：到点且有 PENDING 新点 → 实时一轮。 */
    internal suspend fun tick() {
        if (realtimeInFlight) return
        val now = nowMs()
        if (now < realtimeBackoffUntilMs) return
        val counts = queue.counts()
        if (counts.pending == 0) return
        if (now - lastSuccessMs >= intervalSec * 1000L) {
            realtimeOnce("T1")
        }
    }

    /** T2/T3：新 PENDING 点（含 MOTION_CHANGE）→ 事件驱动立即尝试（去抖规则仍生效）。 */
    suspend fun notifyPoints(hasMotionChange: Boolean) {
        triggerPending = true
        if (!realtimeInFlight && nowMs() >= realtimeBackoffUntilMs) {
            val counts = queue.counts()
            if (counts.pending >= config.realtime.triggerPoints || hasMotionChange) {
                triggerPending = false
                realtimeOnce(if (hasMotionChange) "T3" else "T2")
            }
        }
    }

    /** T4：围栏 enter，关键点优先立即上报。 */
    suspend fun notifyGeofenceEnter() {
        triggerPending = false
        realtimeOnce("T4")
    }

    /** 手动「立即上报」（管理页面/flush('realtime')）：跳过 T1 到点判定，仍受退避约束。 */
    suspend fun flushRealtime() {
        triggerPending = false
        realtimeOnce("flush")
    }

    /** 唤醒：网络变化/前台切换/手动 flush(force)——ABANDONED 批复位 attempt 回 OPEN。 */
    suspend fun wake() {
        queue.wakeAbandonedBatches(nowMs())
        stateMutex.withLock {
            realtimeBackoffUntilMs = 0
            backfillBackoffUntilMs = 0
        }
    }

    /**
     * 后台补传入口（§5.3）：FGS 存活循环 / WorkManager worker / iOS BGTask 进程内直调。
     * [maxBatches] 每轮批数上限（iOS 每任务 ≤2 批）；[force] 跳过 WiFi/充电与积压准入。
     */
    suspend fun runBackfillRound(
        maxBatches: Int = Int.MAX_VALUE,
        force: Boolean = false,
    ) {
        if (backfillInFlight) return
        if (!force && nowMs() < backfillBackoffUntilMs) return
        backfillInFlight = true
        try {
            if (!force && !backfillAdmitted()) return
            var done = 0
            while (done < maxBatches) {
                if (!force && nowMs() < backfillBackoffUntilMs) break
                // 仅成功算进度：失败/无批即停轮（失败批靠退避与 wake 恢复，不在本轮死循环重试）
                val uploaded = backfillOnce()
                if (!uploaded) break
                done++
            }
        } finally {
            backfillInFlight = false
        }
    }

    /** flush('backfill', { force }): force 跳过准入并唤醒静默（§9.2「立即补传」路径）。 */
    suspend fun flushBackfill(force: Boolean) {
        if (force) wake()
        runBackfillRound(maxBatches = Int.MAX_VALUE, force = force)
    }

    // ------------------------------------------------------------------ 实时通道

    private suspend fun realtimeOnce(trigger: String) {
        if (realtimeInFlight) return
        val now = nowMs()
        if (now - lastRealtimeAttemptMs < 1_000) return // 去抖 1s
        realtimeInFlight = true
        try {
            doRealtimeOnce(trigger)
        } finally {
            realtimeInFlight = false
        }
    }

    private suspend fun doRealtimeOnce(trigger: String) {
        lastRealtimeAttemptMs = nowMs()
        val batch =
            queue.retryOldestBatch(BatchChannel.REALTIME, nowMs())
                ?: queue.assembleNewBatch(
                    BatchChannel.REALTIME,
                    config.realtime.maxBatchPoints,
                    Ids.uuid7(nowMs(), random),
                    nowMs(),
                )
                ?: return
        val header = headerProvider().copy(batchId = batch.batchId, channel = BatchChannel.REALTIME)
        val body =
            try {
                GzipCodec.compress(BatchEncoder.encode(header, batch.rows))
            } catch (e: Exception) {
                // 编码断言失败（空批/乱序/超限）：本地毒丸隔离
                queue.discardBatch(batch.batchId, "ENCODE_ERROR", nowMs())
                onEvent(FlowtraceEvent.Error("ENCODE_ERROR", e.message ?: "编码失败", fatal = false))
                return
            }

        var result = uploader.upload(body)
        if (result is Uploader.UploadResult.Rejected && result.httpCode == 401) {
            // 401 → 重新取 token 重试一次（§6.1）
            result = uploader.upload(body, forceRefreshToken = true)
        }
        finishUpload(batch.batchId, batch.rows.size, body.size, result, BatchChannel.REALTIME)
    }

    // ------------------------------------------------------------------ 补传通道

    private suspend fun backfillAdmitted(): Boolean {
        if (config.backfill.requireWifi && !network.isUnmetered()) return false
        if (config.backfill.requireCharging && !power.isCharging()) return false
        val counts = queue.counts()
        val oldest = queue.oldestPendingTsMs()
        val backlogOk =
            counts.pending >= config.backfill.minBacklogPoints ||
                (oldest != null && nowMs() - oldest >= config.backfill.minBacklogAgeMs)
        return backlogOk
    }

    private suspend fun backfillOnce(): Boolean {
        var current =
            queue.retryOldestBatch(BatchChannel.BACKFILL, nowMs())
                ?: queue.assembleNewBatch(
                    BatchChannel.BACKFILL,
                    config.backfill.maxBatchPoints,
                    Ids.uuid7(nowMs(), random),
                    nowMs(),
                )
                ?: return false

        // ≤500 点 / ≤256KB（编码后断言）：超限释放缩批重组（不计 attempts）
        var body: ByteArray? = null
        var shrinkTries = 0
        while (shrinkTries < 5) {
            val header = headerProvider().copy(batchId = current.batchId, channel = BatchChannel.BACKFILL)
            val candidate =
                try {
                    GzipCodec.compress(BatchEncoder.encode(header, current.rows))
                } catch (e: Exception) {
                    queue.discardBatch(current.batchId, "ENCODE_ERROR", nowMs())
                    onEvent(FlowtraceEvent.Error("ENCODE_ERROR", e.message ?: "编码失败", fatal = false))
                    return false
                }
            if (candidate.size <= config.backfill.maxBatchBytes) {
                body = candidate
                break
            }
            // 超限：释放后按半数缩批
            queue.releaseBatch(current.batchId)
            val half = (current.rows.size / 2).coerceAtLeast(1)
            current =
                queue.assembleNewBatch(BatchChannel.BACKFILL, half, Ids.uuid7(nowMs(), random), nowMs())
                    ?: return false
            if (current.rows.size == 1) {
                // 单点仍超限（理论上不可能）：验证后毒丸丢弃
                val single =
                    try {
                        GzipCodec.compress(BatchEncoder.encode(header, current.rows))
                    } catch (e: Exception) {
                        queue.discardBatch(current.batchId, "ENCODE_ERROR", nowMs())
                        onEvent(FlowtraceEvent.Error("ENCODE_ERROR", e.message ?: "编码失败", fatal = false))
                        return false
                    }
                if (single.size > config.backfill.maxBatchBytes) {
                    queue.discardBatch(current.batchId, "PAYLOAD_TOO_LARGE", nowMs())
                    onEvent(FlowtraceEvent.Error("PAYLOAD_TOO_LARGE", "单点编码超限", fatal = false))
                    return false
                }
                body = single
                break
            }
            shrinkTries++
        }
        val payload = body ?: return false

        var result = uploader.upload(payload)
        if (result is Uploader.UploadResult.Rejected && result.httpCode == 401) {
            result = uploader.upload(payload, forceRefreshToken = true)
        }
        finishUpload(current.batchId, current.rows.size, payload.size, result, BatchChannel.BACKFILL)
        // 仅成功算进度（含 dedup）：失败批回 OPEN 进退避，本轮不再重试
        return result is Uploader.UploadResult.Success
    }

    // ------------------------------------------------------------------ 结果与退避

    private suspend fun finishUpload(
        batchId: String,
        pointCount: Int,
        bytes: Int,
        result: Uploader.UploadResult,
        channel: BatchChannel,
    ) {
        uploadTotal++
        bytesSent += bytes
        when (result) {
            is Uploader.UploadResult.Success -> {
                uploadOk++
                queue.markBatchSent(batchId, nowMs())
                attemptsHistogram[0] = (attemptsHistogram[0] ?: 0) + 1
                lastError = null
                if (channel == BatchChannel.REALTIME) {
                    stateMutex.withLock {
                        lastSuccessMs = nowMs()
                        result.nextIntervalSec?.let {
                            intervalSec = it
                            queue.putMeta(META_NEXT_INTERVAL, it.toString())
                        }
                        realtimeBackoffUntilMs = 0
                    }
                    queue.putMeta(META_LAST_SUCCESS, lastSuccessMs.toString())
                }
                onEvent(
                    FlowtraceEvent.Upload(
                        channel = channel.name.lowercase(),
                        ok = true,
                        points = pointCount,
                        attempts = 0,
                        nextIntervalSec = result.nextIntervalSec,
                    ),
                )
            }

            is Uploader.UploadResult.Rejected -> {
                lastError = "HTTP_${result.httpCode}" + (result.code?.let { ":$it" } ?: "")
                when (result.httpCode) {
                    403 -> {
                        // DEVICE_DISABLED/FORBIDDEN：停通道 + fatal 事件（§6.1）
                        queue.markBatchFailed(batchId, lastError ?: "HTTP_403", nowMs())
                        onEvent(
                            FlowtraceEvent.Error(
                                result.code ?: "FORBIDDEN",
                                result.message ?: "设备被禁用或身份不匹配，上报通道已停止",
                                fatal = true,
                            ),
                        )
                    }

                    422 -> {
                        // 422 毒丸：整批放弃（§6.1）；点级明细拆分由服务端 details 决定，P 阶段批级处理
                        queue.discardBatch(batchId, lastError ?: "HTTP_422", nowMs())
                        onEvent(FlowtraceEvent.Error(result.code ?: "HTTP_422", result.message ?: "批校验失败，整批放弃", fatal = false))
                    }

                    400 -> {
                        // INVALID_GZIP/INVALID_PROTOBUF：本地毒丸隔离
                        queue.discardBatch(batchId, lastError ?: "HTTP_400", nowMs())
                        onEvent(FlowtraceEvent.Error(result.code ?: "HTTP_400", result.message ?: "编码毒丸，丢弃该批", fatal = false))
                    }

                    429 -> {
                        queue.markBatchFailed(batchId, lastError ?: "HTTP_429", nowMs())
                        val retryAfterMs = (result.retryAfterSec ?: 30) * 1000L
                        if (channel == BatchChannel.REALTIME) {
                            stateMutex.withLock { realtimeBackoffUntilMs = nowMs() + retryAfterMs }
                        } else {
                            stateMutex.withLock { backfillBackoffUntilMs = nowMs() + retryAfterMs }
                        }
                        onEvent(FlowtraceEvent.Error("RATE_LIMITED", result.message ?: "触发限流", fatal = false))
                    }

                    else -> {
                        // 401（重试后仍失败）/ 413 / 404 等：按失败进退避
                        applyBackoff(batchId, channel, lastError ?: "HTTP_${result.httpCode}")
                    }
                }
                val attemptsNow = queue.getBatchRow(batchId)?.attempts ?: 0
                if (attemptsNow > 0) attemptsHistogram[attemptsNow] = (attemptsHistogram[attemptsNow] ?: 0) + 1
                onEvent(
                    FlowtraceEvent.Upload(
                        channel = channel.name.lowercase(),
                        ok = false,
                        points = pointCount,
                        attempts = attemptsNow,
                        nextIntervalSec = null,
                    ),
                )
            }

            is Uploader.UploadResult.Transient -> {
                lastError = if (result.httpCode != null) "HTTP_${result.httpCode}" else "NETWORK"
                applyBackoff(batchId, channel, lastError ?: "NETWORK")
                onEvent(
                    FlowtraceEvent.Upload(
                        channel = channel.name.lowercase(),
                        ok = false,
                        points = pointCount,
                        attempts = queue.getBatchRow(batchId)?.attempts ?: 0,
                        nextIntervalSec = null,
                    ),
                )
            }
        }
    }

    /** 失败 → attempts+=1 回 OPEN；超退避序列 → ABANDONED 静默（等 wake 唤醒）。 */
    private suspend fun applyBackoff(
        batchId: String,
        channel: BatchChannel,
        errorLabel: String,
    ) {
        queue.markBatchFailed(batchId, errorLabel, nowMs())
        val attempts = queue.getBatchRow(batchId)?.attempts ?: 1
        val backoffList = config.realtime.backoffMs
        val untilMs =
            if (attempts >= backoffList.size) {
                queue.markBatchAbandoned(batchId, nowMs())
                Long.MAX_VALUE // 静默：仅 wake()（网络变化/前台/手动 flush）可唤醒
            } else {
                val base = backoffList[attempts - 1]
                val jitter = 0.8 + random.nextDouble() * 0.4 // ±20%
                nowMs() + (base * jitter).toLong()
            }
        if (channel == BatchChannel.REALTIME) {
            stateMutex.withLock { realtimeBackoffUntilMs = untilMs }
        } else {
            stateMutex.withLock { backfillBackoffUntilMs = untilMs }
        }
    }

    // ---- 诊断快照（client getDiagnostics 用）----

    suspend fun snapshot(): SchedulerStats {
        val total = uploadTotal
        val ok = uploadOk
        return SchedulerStats(
            intervalSec = intervalSec,
            mode = modeName,
            lastSuccessMs = lastSuccessMs.takeIf { it > 0 },
            uploadTotal = total,
            uploadOk = ok,
            successRate = if (total == 0L) null else ok.toDouble() / total,
            bytesSent = bytesSent,
            attemptsHistogram = attemptsHistogram.toMap(),
            lastError = lastError,
        )
    }

    /** 当前采样模式名（client 随 Sampler 切换更新；供 Inspector/诊断展示）。 */
    var modeName: String = "still"

    fun lastSuccessAtMs(): Long? = lastSuccessMs.takeIf { it > 0 }

    fun lastErrorLabel(): String? = lastError

    /** 当前实时通道调速间隔（Inspector/诊断展示；非挂起访问）。 */
    fun currentIntervalSec(): Int = intervalSec

    data class SchedulerStats(
        val intervalSec: Int,
        val mode: String,
        val lastSuccessMs: Long?,
        val uploadTotal: Long,
        val uploadOk: Long,
        val successRate: Double?,
        val bytesSent: Long,
        val attemptsHistogram: Map<Int, Long>,
        val lastError: String?,
    )

    companion object {
        const val META_NEXT_INTERVAL = "nextIntervalSec"
        const val META_LAST_SUCCESS = "lastSuccessTsMs"
    }
}
