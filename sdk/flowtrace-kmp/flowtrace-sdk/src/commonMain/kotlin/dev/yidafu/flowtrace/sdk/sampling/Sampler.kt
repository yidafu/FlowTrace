package dev.yidafu.flowtrace.sdk.sampling

import dev.yidafu.flowtrace.sdk.config.SamplingConfig
import dev.yidafu.flowtrace.sdk.location.AccuracyTier
import dev.yidafu.flowtrace.sdk.location.GeoMath
import dev.yidafu.flowtrace.sdk.location.SamplingProfile
import dev.yidafu.flowtrace.sdk.protocol.PointFlags
import dev.yidafu.flowtrace.sdk.queue.PointRow

/**
 * 采样状态机（05 §3.2 判定规则，core 逻辑）。
 *
 * 对每个 INBOX 点（按 ts 升序，维护 lastKept）：
 * 1. 精度 > accuracyDropM 且 lastKept 距今 <10min → DROP（例外收纳）；
 * 2. flags 带 FORCED/ENTER_RADIUS/EXIT_RADIUS → KEEP（flags 透传）；
 * 3. 档位 = 确认后的运动模式（连续 motionConfirmCount 次一致才切换）；低电量 interval ×multiplier 并钳到 maxIntervalMs；
 * 4. lastKept 为空 → KEEP；否则 ts 距 ≥ intervalMs 且 haversine 距 ≥ minDistM → KEEP，否则 DROP；
 * 5. KEEP 后 lastKept = p；若为模式切换后首点 → flags |= MOTION_CHANGE。
 *
 * 非线程安全：由 FlowtraceClient 单协程驱动。围栏事件由 client 在喂入前打 flags
 * （无 INBOX 点则触发引擎 singleFix() 补点）；enter 同时触发实时上报（T4）与提频（boostActive）。
 */
class Sampler(
    private val config: SamplingConfig,
    private val isLowPower: () -> Boolean = { false },
) {
    data class Decision(
        val keep: Boolean,
        /** KEEP 时附加的 flags（与点原 flags 合并，如 MOTION_CHANGE）。 */
        val flagsAdded: Int = 0,
        /** KEEP 时当前生效的采样档（client 据此 applyProfile）。 */
        val profile: SamplingProfile? = null,
    )

    private var lastKept: PointRow? = null
    private var confirmedMode = MotionMode.STILL
    private val pendingObservations = ArrayDeque<MotionMode>()
    private var modeChanged = false

    /** 围栏提频（geofenceBoostRadiusM 内切 VEHICLE 档），由 client 随围栏距离维护。 */
    var boostActive = false

    /** 确认后的当前运动模式。 */
    val mode: MotionMode get() = confirmedMode

    /** 喂入原生运动观测（迟滞确认）。 */
    fun observeMotion(obs: MotionObservation) {
        if (obs.mode == confirmedMode) {
            pendingObservations.clear()
            return
        }
        if (pendingObservations.isNotEmpty() && pendingObservations.last() != obs.mode) {
            pendingObservations.clear()
        }
        pendingObservations.addLast(obs.mode)
        if (pendingObservations.size >= config.motionConfirmCount) {
            confirmedMode = obs.mode
            modeChanged = true
            pendingObservations.clear()
        }
    }

    /** 对单个 INBOX 点做 KEEP/DROP 判定。 */
    fun process(p: PointRow): Decision {
        // 1. 精度过滤（accuracyCm → 米；例外：超过 10min 无保留点则收纳）
        val accuracyM = p.accuracyCm?.let { it / 100.0 }
        if (accuracyM != null && accuracyM > config.accuracyDropM) {
            val gapMs = lastKept?.let { p.tsMs - it.tsMs } ?: Long.MAX_VALUE
            if (gapMs < 10 * 60_000L) return Decision(keep = false)
        }
        // 2. 关键点强制保留（flags 透传）
        val forcedMask = PointFlags.FORCED or PointFlags.ENTER_RADIUS or PointFlags.EXIT_RADIUS
        if (p.flags and forcedMask != 0) return keep(p)
        // 3. 首个保留点
        val last = lastKept ?: return keep(p)
        // 4. 间隔 + 距离
        val prof = profileFor(confirmedMode)
        val distM = GeoMath.distMetersQ(p.latQ, p.lngQ, last.latQ, last.lngQ)
        return if (p.tsMs - last.tsMs >= prof.intervalMs && distM >= prof.minDistM) {
            keep(p, prof)
        } else {
            Decision(keep = false)
        }
    }

    /** INBOX 回放（宿主进程重启场景，§3.3）：恢复后 sampler 为新实例，对积压 INBOX 顺序扫描。 */
    fun replay(points: List<PointRow>): List<Decision> = points.map { process(it) }

    fun reset() {
        lastKept = null
        confirmedMode = MotionMode.STILL
        pendingObservations.clear()
        modeChanged = false
    }

    /** 当前模式（含提频/低电量调整）的采样档。 */
    fun profileFor(mode: MotionMode): SamplingProfile {
        val mp =
            when (mode) {
                MotionMode.STILL -> config.modes.still
                MotionMode.WALK -> config.modes.walk
                MotionMode.RUN -> config.modes.run
                MotionMode.BICYCLE -> config.modes.bicycle
                MotionMode.VEHICLE -> config.modes.vehicle
            }
        var intervalMs = mp.intervalMs
        var tier =
            when (mode) {
                MotionMode.STILL -> AccuracyTier.LOW
                MotionMode.VEHICLE -> AccuracyTier.HIGH
                else -> AccuracyTier.BALANCED
            }
        if (boostActive) {
            // 提频：切 VEHICLE 档（geofenceBoostRadiusM 内）
            intervalMs = minOf(intervalMs, config.modes.vehicle.intervalMs)
            tier = AccuracyTier.HIGH
        }
        if (isLowPower()) {
            intervalMs = minOf(intervalMs * config.lowBattery.multiplier, config.lowBattery.maxIntervalMs)
        }
        return SamplingProfile(intervalMs, mp.minDistM, tier, stillMode = mode == MotionMode.STILL)
    }

    private fun keep(
        p: PointRow,
        prof: SamplingProfile? = null,
    ): Decision {
        lastKept = p
        val effective = prof ?: profileFor(confirmedMode)
        return if (modeChanged) {
            modeChanged = false
            Decision(keep = true, flagsAdded = PointFlags.MOTION_CHANGE, profile = effective)
        } else {
            Decision(keep = true, flagsAdded = 0, profile = effective)
        }
    }
}
