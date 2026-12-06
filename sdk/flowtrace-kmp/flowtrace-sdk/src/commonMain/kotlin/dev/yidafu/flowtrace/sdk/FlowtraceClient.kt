package dev.yidafu.flowtrace.sdk

import dev.yidafu.flowtrace.sdk.config.FlowtraceConfig
import dev.yidafu.flowtrace.sdk.inspect.QueueStats
import dev.yidafu.flowtrace.sdk.inspect.TraceInspector
import dev.yidafu.flowtrace.sdk.inspect.TraceInspectorImpl
import dev.yidafu.flowtrace.sdk.location.CoordConverter
import dev.yidafu.flowtrace.sdk.location.GeofenceDef
import dev.yidafu.flowtrace.sdk.location.GeofenceEvent
import dev.yidafu.flowtrace.sdk.location.GeofenceResult
import dev.yidafu.flowtrace.sdk.location.LocationEngine
import dev.yidafu.flowtrace.sdk.location.PollingGeofenceSource
import dev.yidafu.flowtrace.sdk.protocol.Ids
import dev.yidafu.flowtrace.sdk.protocol.PointFlags
import dev.yidafu.flowtrace.sdk.queue.BatchChannel
import dev.yidafu.flowtrace.sdk.queue.PointRow
import dev.yidafu.flowtrace.sdk.queue.PointStatus
import dev.yidafu.flowtrace.sdk.queue.QueueCounts
import dev.yidafu.flowtrace.sdk.queue.QueueRepository
import dev.yidafu.flowtrace.sdk.sampling.MotionSource
import dev.yidafu.flowtrace.sdk.sampling.Sampler
import dev.yidafu.flowtrace.sdk.sampling.SpeedInferenceMotionSource
import dev.yidafu.flowtrace.sdk.scheduler.DualChannelScheduler
import dev.yidafu.flowtrace.sdk.system.AppLifecycle
import dev.yidafu.flowtrace.sdk.system.AppState
import dev.yidafu.flowtrace.sdk.system.AuthorizationState
import dev.yidafu.flowtrace.sdk.system.DeviceEnv
import dev.yidafu.flowtrace.sdk.system.NetworkMonitor
import dev.yidafu.flowtrace.sdk.system.PermissionMonitor
import dev.yidafu.flowtrace.sdk.system.PowerMonitor
import dev.yidafu.flowtrace.sdk.system.defaultHttpClient
import dev.yidafu.flowtrace.sdk.transport.AuthTokenGateway
import dev.yidafu.flowtrace.sdk.transport.BatchEncoder
import dev.yidafu.flowtrace.sdk.transport.Uploader
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlin.concurrent.Volatile
import kotlin.math.abs
import kotlin.random.Random
import kotlin.time.Clock

/**
 * 门面（05 §2.4）：唯一 ObjC/Swift/JVM 导出面（XCFramework export 仅此包）。
 *
 * 单进程单例；内部 scope = SupervisorJob + Dispatchers.Default（§3.4）。
 * 职责接线：引擎修复流 → 归一化 → INBOX 入库 → Sampler 判定 → PENDING → 调度器双通道上报；
 * 围栏事件 → 关键点强制 KEEP + T4 立即上报 + 提频；运动观测 → 迟滞确认 + applyProfile；
 * 授权撤回 → stop + purgePending（§7）；前台/网络恢复 → wake 唤醒静默批。
 */
class FlowtraceClient(
    val config: FlowtraceConfig,
    tokenGateway: AuthTokenGateway,
    queue: QueueRepository,
    private val engine: LocationEngine,
    private val geofenceSource: dev.yidafu.flowtrace.sdk.location.GeofenceSource,
    private val motionSource: MotionSource,
    private val network: NetworkMonitor,
    private val power: PowerMonitor,
    private val deviceEnv: DeviceEnv,
    private val lifecycle: AppLifecycle,
    private val permission: PermissionMonitor,
    private val clock: Clock = Clock.System,
    private val random: Random = Random.Default,
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val queue: QueueRepository = queue
    private val hub = EventHub()

    private var sampler: Sampler? = null
    private val scheduler =
        DualChannelScheduler(
            config = config,
            queue = queue,
            uploader = Uploader(config.endpoint, tokenGateway, defaultHttpClient(), config.realtime.requestTimeoutMs),
            network = network,
            power = power,
            headerProvider = { headerInfo() },
            clock = clock,
            random = random,
            onEvent = { hub.emit(it) },
        )

    val inspect: TraceInspector =
        TraceInspectorImpl(
            queue = queue,
            modeProvider = { scheduler.modeName },
            nextIntervalProvider = { scheduler.currentIntervalSec() },
            lastSuccessProvider = { scheduler.lastSuccessAtMs() },
            lastErrorProvider = { scheduler.lastErrorLabel() },
        )

    private val jobs = mutableListOf<Job>()

    @Volatile private var started = false

    /** 低电量/低功耗缓存（Sampler 的判定 lambda 非挂起，evictLoop 周期刷新）。 */
    @Volatile private var lowPowerNow = false

    /** 当前采集会话（start(opts) 提供/生成；批头 session_id）。 */
    @Volatile private var sessionId: String? = null

    @Volatile private var taskId: String? = null

    // ------------------------------------------------------------------ 公开 API

    data class StartOpts(
        val sessionId: String? = null,
        val taskId: String? = null,
    )

    suspend fun start(opts: StartOpts = StartOpts()) {
        if (started) return
        check(permission.authorization.value != AuthorizationState.DENIED) { "定位授权被拒，无法启动采集" }
        started = true

        // 崩溃恢复（§4.3）：INFLIGHT → PENDING；meta 恢复调速
        queue.recoverInflight()
        scheduler.restoreFromMeta()
        sessionId = opts.sessionId ?: queue.getMeta(META_SESSION_ID)?.takeIf { it.isNotEmpty() }
            ?: Ids.uuid7(clock.now().toEpochMilliseconds(), random)
        taskId = opts.taskId
        queue.putMeta(META_SESSION_ID, sessionId.orEmpty())
        queue.putMeta(META_BOOTED_AT, clock.now().toEpochMilliseconds().toString())

        sampler = Sampler(config.sampling) { lowPowerNow }
        lowPowerNow = isLowPower()
        scheduler.modeName = currentSampler().mode.name.lowercase()

        launchLoops()
        scheduler.start(scope)
        hub.emit(FlowtraceEvent.Status(started = true, authorization = permission.authorization.value.name))
        hub.emit(FlowtraceEvent.QueueDepth(depth = queue.counts().unreported, oldestPendingMs = queue.oldestPendingTsMs()))
    }

    /** 停采集与上报，队列保留（§2.1）。 */
    suspend fun stop() {
        if (!started) return
        started = false
        scheduler.stop()
        jobs.forEach { it.cancel() }
        jobs.clear()
        hub.emit(FlowtraceEvent.Status(started = false, authorization = permission.authorization.value.name))
    }

    suspend fun addGeofence(
        id: String,
        latQ: Long,
        lngQ: Long,
        radiusM: Int,
    ): GeofenceResult = geofenceSource.add(GeofenceDef(id, latQ, lngQ, radiusM))

    suspend fun removeGeofence(id: String) = geofenceSource.remove(id)

    /** 立即组批上传一轮（§2.1 flush）。force=true：补传跳过准入并唤醒静默批。 */
    suspend fun flush(
        channel: String = "realtime",
        force: Boolean = false,
    ) {
        when (channel) {
            "realtime" -> scheduler.flushRealtime()
            "backfill" -> scheduler.flushBackfill(force)
            else -> throw IllegalArgumentException("未知通道：$channel")
        }
    }

    /** 隐私：清空未上报数据（INBOX/PENDING/INFLIGHT，§7）。 */
    suspend fun purgePending(): Int = queue.purgePending()

    /** 清空本地全部数据（含 SENT 历史与台账）。 */
    suspend fun purgeAll(): Int = queue.purgeAll()

    /**
     * 后台补传入口（§5.3）：Android WorkManager worker / iOS BGTask 进程内直调。
     * [maxBatches] 每轮批数上限（iOS 每任务 ≤2 批）；[force] 跳过 WiFi/充电与积压准入。
     */
    suspend fun runBackfillRound(
        maxBatches: Int = Int.MAX_VALUE,
        force: Boolean = false,
    ) = scheduler.runBackfillRound(maxBatches, force)

    suspend fun getDiagnostics(): Diagnostics {
        val stats = scheduler.snapshot()
        return Diagnostics(
            started = started,
            mode = stats.mode,
            nextIntervalSec = stats.intervalSec,
            queue = queueStats(scheduler.snapshot()),
            uploadTotal = stats.uploadTotal,
            uploadOk = stats.uploadOk,
            uploadSuccessRate = stats.successRate,
            bytesSent = stats.bytesSent,
            attemptsHistogram = stats.attemptsHistogram,
            lastError = stats.lastError,
        )
    }

    /** 订阅事件（对应 JS on(event)：返回取消句柄）。 */
    fun on(onEvent: (FlowtraceEvent) -> Unit): AutoCloseable = hub.subscribe(scope, onEvent)

    val events = hub.events

    // ------------------------------------------------------------------ 内部接线

    private fun launchLoops() {
        jobs += scope.launch { fixLoop() }
        jobs += scope.launch { inboxLoop() }
        jobs += scope.launch { evictLoop() }
        jobs += scope.launch { motionLoop() }
        jobs += scope.launch { geofenceLoop() }
        jobs += scope.launch { lifecycleLoop() }
        jobs += scope.launch { permissionLoop() }
    }

    /** 修复流：归一化（D24，写 INBOX 前）→ 入库 → 软件围栏判距/提频。 */
    private suspend fun fixLoop() {
        val s = currentSampler()
        engine.fixes(s.profileFor(s.mode)).collect { fix ->
            val normalized = CoordConverter.toWgs84(fix)
            val now = clock.now().toEpochMilliseconds()
            queue.insertInbox(
                PointRow(
                    id = Ids.uuid7(now, random),
                    sessionId = sessionId,
                    taskId = taskId,
                    tsMs = normalized.tsMs,
                    latQ = normalized.latQ,
                    lngQ = normalized.lngQ,
                    accuracyCm = normalized.accuracyCm,
                    speedMps = normalized.speedMps,
                    bearingDeg = normalized.bearingDeg,
                    altitudeCm = normalized.altitudeCm,
                    source = normalized.source,
                    flags = if (isLowPower()) PointFlags.LOW_BATTERY else 0,
                    createdAtMs = now,
                ),
            )
            geofenceSource.onFix(normalized)
            // 提频判定（PollingGeofenceSource 才有判距能力；vendor 围栏无距离信息跳过）
            if (geofenceSource is PollingGeofenceSource) {
                val minDist = geofenceSource.minDistanceMeters(normalized)
                val boost = minDist != null && minDist <= config.sampling.geofenceBoostRadiusM
                if (boost != s.boostActive) {
                    s.boostActive = boost
                    engine.applyProfile(s.profileFor(s.mode))
                }
            }
            // 速度分档推断兜底（无 vendor/平台运动识别时）
            if (motionSource is SpeedInferenceMotionSource) {
                motionSource.onSpeed(normalized.speedMps, normalized.tsMs)
            }
        }
    }

    /** INBOX 判定循环：Sampler 状态机逐点判定 → KEEP 进 PENDING / DROP 删除；T2/T3 触发上报。 */
    private suspend fun inboxLoop() {
        while (currentCoroutineContext().isActive) {
            try {
                val inbox = queue.inboxWindow(200)
                if (inbox.isNotEmpty()) {
                    var hasMotionChange = false
                    val keepIds = mutableListOf<String>()
                    val motionIds = mutableListOf<String>()
                    val dropIds = mutableListOf<String>()
                    for (p in inbox) {
                        val d = currentSampler().process(p)
                        if (d.keep) {
                            keepIds += p.id
                            if (d.flagsAdded and PointFlags.MOTION_CHANGE != 0) {
                                hasMotionChange = true
                                motionIds += p.id
                            }
                        } else {
                            dropIds += p.id
                        }
                    }
                    if (dropIds.isNotEmpty()) queue.deletePoints(dropIds)
                    if (keepIds.isNotEmpty()) queue.markPending(keepIds - motionIds.toSet())
                    if (motionIds.isNotEmpty()) queue.markPending(motionIds, PointFlags.MOTION_CHANGE)
                    scheduler.notifyPoints(hasMotionChange)
                    hub.emit(
                        FlowtraceEvent.QueueDepth(
                            depth = queue.counts().unreported,
                            oldestPendingMs = queue.oldestPendingTsMs(),
                        ),
                    )
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                hub.emit(FlowtraceEvent.Error("INBOX_LOOP", e.message ?: "INBOX 判定异常", fatal = false))
            }
            delay(1_000)
        }
    }

    /** FIFO 淘汰（§4.2）：每分钟一轮；顺带刷新低功耗缓存。 */
    private suspend fun evictLoop() {
        while (currentCoroutineContext().isActive) {
            delay(60_000)
            try {
                lowPowerNow =
                    power.isLowPowerMode() ||
                    (power.batteryPct()?.let { it <= config.sampling.lowBattery.thresholdPct } ?: false)
                queue.evict(
                    nowMs = clock.now().toEpochMilliseconds(),
                    maxAgeDays = config.queue.maxAgeDays,
                    maxPoints = config.queue.maxPoints,
                    sentKeepHours = config.queue.sentKeepHours,
                    sentMaxRows = config.queue.sentMaxRows,
                )
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                // 淘汰失败不打断主链路
            }
        }
    }

    /** 运动观测 → 迟滞确认 → 模式切换事件 + applyProfile。 */
    private suspend fun motionLoop() {
        motionSource.transitions.collect { obs ->
            val s = currentSampler()
            val before = s.mode
            s.observeMotion(obs)
            if (s.mode != before) {
                scheduler.modeName = s.mode.name.lowercase()
                queue.putMeta(META_MOTION_MODE, s.mode.name)
                hub.emit(FlowtraceEvent.Mode(s.mode.name.lowercase(), "motion-confirmed"))
                engine.applyProfile(s.profileFor(s.mode))
            }
        }
    }

    /** 围栏事件：enter/exit 关键点强制 KEEP（§3.2），enter 触发 T4 立即上报。 */
    private suspend fun geofenceLoop() {
        geofenceSource.events.collect { event ->
            hub.emit(
                FlowtraceEvent.Geofence(
                    id = event.id,
                    event = if (event is GeofenceEvent.Enter) "enter" else "exit",
                    tsMs = event.tsMs,
                ),
            )
            forceKeepNearest(event)
            if (event is GeofenceEvent.Enter) {
                scheduler.notifyGeofenceEnter()
            }
        }
    }

    /** 对应时刻最近的 INBOX 点强制 KEEP 并打 flag；无 INBOX 点则 singleFix() 补点。 */
    private suspend fun forceKeepNearest(event: GeofenceEvent) {
        val flag = if (event is GeofenceEvent.Enter) PointFlags.ENTER_RADIUS else PointFlags.EXIT_RADIUS
        val inbox = queue.inboxWindow(50)
        val nearest = inbox.minByOrNull { abs(it.tsMs - event.tsMs) }
        if (nearest != null && abs(nearest.tsMs - event.tsMs) <= 10_000) {
            queue.markPending(listOf(nearest.id), flag or PointFlags.FORCED)
        } else {
            // 无 INBOX 点：引擎补点 → 关键点直接 PENDING
            val fix = engine.singleFix() ?: return
            val normalized = CoordConverter.toWgs84(fix)
            val now = clock.now().toEpochMilliseconds()
            val row =
                PointRow(
                    id = Ids.uuid7(now, random),
                    sessionId = sessionId,
                    taskId = taskId,
                    tsMs = normalized.tsMs,
                    latQ = normalized.latQ,
                    lngQ = normalized.lngQ,
                    accuracyCm = normalized.accuracyCm,
                    speedMps = normalized.speedMps,
                    bearingDeg = normalized.bearingDeg,
                    altitudeCm = normalized.altitudeCm,
                    source = normalized.source,
                    flags = flag or PointFlags.FORCED,
                    status = PointStatus.PENDING,
                    createdAtMs = now,
                )
            queue.insertInbox(row)
            queue.markPending(listOf(row.id))
        }
    }

    /** 前台切换 → wake（ABANDONED 复位 + 补传机会性重跑）。 */
    private suspend fun lifecycleLoop() {
        lifecycle.state.collect { state ->
            if (state == AppState.FOREGROUND) {
                scheduler.wake()
                scheduler.runBackfillRound()
            }
        }
    }

    /** 授权撤回 → 立即 stop()；purgeOnRevoke=true 时 purgePending()（§7）。 */
    private suspend fun permissionLoop() {
        var lastState = permission.authorization.value
        permission.authorization.collect { state ->
            if (state == AuthorizationState.DENIED && lastState != AuthorizationState.DENIED && started) {
                hub.emit(FlowtraceEvent.Error("PERMISSION_REVOKED", "定位授权被撤回，停止采集并清理未上报数据", fatal = false))
                stop()
                if (config.purgeOnRevoke) purgePending()
            }
            lastState = state
        }
    }

    private fun currentSampler(): Sampler = sampler ?: Sampler(config.sampling) { false }

    private suspend fun isLowPower(): Boolean =
        power.isLowPowerMode() ||
            (power.batteryPct()?.let { it <= config.sampling.lowBattery.thresholdPct } ?: false)

    /** 批头信息（batchId/channel 由调度器按批覆盖；userId 须与 token sub 一致）。 */
    private fun headerInfo(): BatchEncoder.HeaderInfo =
        BatchEncoder.HeaderInfo(
            batchId = "",
            deviceId = config.deviceId,
            userId = config.userId,
            sessionId = sessionId,
            taskId = taskId,
            channel = BatchChannel.REALTIME,
            sdkVersion = config.sdkVersion,
            appVersion = deviceEnv.appVersion.ifEmpty { config.appVersion },
            platform = deviceEnv.platform,
            osVersion = deviceEnv.osVersion,
            model = deviceEnv.model,
            clientTsMs = clock.now().toEpochMilliseconds(),
        )

    private suspend fun queueStats(stats: DualChannelScheduler.SchedulerStats): QueueStats {
        val counts: QueueCounts = queue.counts()
        return QueueStats(
            inbox = counts.inbox,
            pending = counts.pending,
            inflight = counts.inflight,
            sent = counts.sent,
            oldestPendingMs = queue.oldestPendingTsMs(),
            dbBytes = queue.dbBytes(),
            mode = stats.mode,
            nextIntervalSec = stats.intervalSec,
            lastSuccessAtMs = stats.lastSuccessMs,
            lastError = stats.lastError,
        )
    }

    companion object {
        const val META_SESSION_ID = "sessionId"
        const val META_BOOTED_AT = "bootedAtMs"
        const val META_MOTION_MODE = "motionMode"
    }
}
