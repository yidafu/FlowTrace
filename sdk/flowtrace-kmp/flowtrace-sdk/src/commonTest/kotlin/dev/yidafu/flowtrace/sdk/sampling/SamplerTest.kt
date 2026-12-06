package dev.yidafu.flowtrace.sdk.sampling

import dev.yidafu.flowtrace.sdk.config.SamplingConfig
import dev.yidafu.flowtrace.sdk.protocol.PointFlags
import dev.yidafu.flowtrace.sdk.queue.PointRow
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Sampler 状态机表驱动测试（05 §3.2 / §11）。 */
class SamplerTest {
    private val config = SamplingConfig()

    private fun point(
        tsMs: Long,
        latQ: Long = 39_908_700_000L,
        lngQ: Long = 116_397_500_000L,
        accuracyCm: Int? = null,
        flags: Int = 0,
    ) = PointRow(
        id = "p$tsMs",
        tsMs = tsMs,
        latQ = latQ,
        lngQ = lngQ,
        accuracyCm = accuracyCm,
        flags = flags,
        createdAtMs = tsMs,
    )

    @Test
    fun `首点必保留`() {
        val sampler = Sampler(config)
        assertTrue(sampler.process(point(1000)).keep)
    }

    @Test
    fun `步行档_间隔与距离双条件`() {
        val sampler = Sampler(config)
        // 先确认 WALK 档（默认 STILL：20s/40s 均不满足 300s 间隔）
        sampler.observeMotion(MotionObservation(MotionMode.WALK, 0))
        sampler.observeMotion(MotionObservation(MotionMode.WALK, 1))
        sampler.process(point(0))
        // 20s 间隔满足但距离不足（<20m）→ DROP
        val near = point(20_000, latQ = 39_908_700_000L + 50) // ~5.5m
        assertFalse(sampler.process(near).keep)
        // 距离够（>20m）但间隔不足（15s < 20s）→ DROP
        val farButSoon = point(15_000, latQ = 39_908_710_000L) // ~1100m
        assertFalse(sampler.process(farButSoon).keep)
        // 双条件满足 → KEEP
        val ok = point(40_000, latQ = 39_908_710_000L)
        assertTrue(sampler.process(ok).keep)
    }

    @Test
    fun `迟滞确认_连续两次一致才切换`() {
        val sampler = Sampler(config)
        assertEquals(MotionMode.STILL, sampler.mode)
        sampler.observeMotion(MotionObservation(MotionMode.VEHICLE, 0))
        assertEquals(MotionMode.STILL, sampler.mode) // 一次不足
        sampler.observeMotion(MotionObservation(MotionMode.WALK, 1)) // 抖动重置
        sampler.observeMotion(MotionObservation(MotionMode.VEHICLE, 2))
        sampler.observeMotion(MotionObservation(MotionMode.VEHICLE, 3))
        assertEquals(MotionMode.VEHICLE, sampler.mode) // 连续 2 次确认
    }

    @Test
    fun `模式切换后首个保留点带MOTION_CHANGE`() {
        val sampler = Sampler(config)
        sampler.process(point(0))
        sampler.observeMotion(MotionObservation(MotionMode.VEHICLE, 1_000))
        sampler.observeMotion(MotionObservation(MotionMode.VEHICLE, 1_100))
        // VEHICLE 档 5s/30m：切换后 6s 处、>30m 距离的点
        val decision = sampler.process(point(6_000, latQ = 39_908_710_000L))
        assertTrue(decision.keep)
        assertEquals(PointFlags.MOTION_CHANGE, decision.flagsAdded)
        // 后续点不再附加
        assertEquals(0, sampler.process(point(12_000, latQ = 39_908_720_000L)).flagsAdded)
    }

    @Test
    fun `低电量_间隔拉长`() {
        val lowPower = Sampler(config) { true }
        lowPower.process(point(0))
        // WALK 档 20s×3=60s（未超 maxInterval 60s）；55s 处距离虽够仍 DROP
        assertFalse(lowPower.process(point(55_000, latQ = 39_908_720_000L)).keep)
        assertTrue(lowPower.process(point(61_000, latQ = 39_908_720_000L)).keep)
        // interval 被 maxIntervalMs 钳制：STILL 300s×3=900s → 60s
        assertEquals(60_000L, lowPower.profileFor(MotionMode.STILL).intervalMs)
    }

    @Test
    fun `精度丢弃_10分钟兜底例外`() {
        val sampler = Sampler(config)
        sampler.process(point(0))
        // 精度 >100m 且距 lastKept <10min → DROP
        assertFalse(sampler.process(point(60_000, accuracyCm = 20_000)).keep)
        // 超过 10min 无保留点 → 收纳（精度过滤豁免，STILL 档 minDist=0 → KEEP）
        assertTrue(sampler.process(point(10 * 60_000L + 1, accuracyCm = 20_000)).keep)
    }

    @Test
    fun `关键点flags强制保留且透传`() {
        val sampler = Sampler(config)
        sampler.process(point(0))
        // 间隔/距离全不满足，但 FORCED flag → KEEP
        val forced = point(1_000, flags = PointFlags.FORCED)
        assertTrue(sampler.process(forced).keep)
        assertEquals(0, sampler.process(forced).flagsAdded)
        val enter = point(2_000, flags = PointFlags.ENTER_RADIUS)
        assertTrue(sampler.process(enter).keep)
    }

    @Test
    fun `回放与在线逐点判定一致`() {
        val points =
            listOf(
                point(0),
                point(5_000),
                point(20_000, latQ = 39_908_710_000L),
                point(25_000, latQ = 39_908_715_000L),
                point(40_000, latQ = 39_908_710_000L),
            )
        val online = Sampler(config)
        val onlineDecisions = points.map { online.process(it).keep }
        val replay = Sampler(config)
        val replayDecisions = replay.replay(points).map { it.keep }
        assertEquals(onlineDecisions, replayDecisions)
    }

    @Test
    fun `围栏提频切VEHICLE档`() {
        val sampler = Sampler(config)
        val walkProfile = sampler.profileFor(MotionMode.WALK)
        assertEquals(20_000L, walkProfile.intervalMs)
        sampler.boostActive = true
        val boosted = sampler.profileFor(MotionMode.WALK)
        assertEquals(5_000L, boosted.intervalMs) // 切 VEHICLE 5s 档
    }
}
