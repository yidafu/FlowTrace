package dev.yidafu.flowtrace.sdk.scheduler

import dev.yidafu.flowtrace.sdk.config.FlowtraceConfig
import dev.yidafu.flowtrace.sdk.queue.BatchChannel
import dev.yidafu.flowtrace.sdk.queue.BatchStatus
import dev.yidafu.flowtrace.sdk.queue.InMemoryQueue
import dev.yidafu.flowtrace.sdk.queue.PointRow
import dev.yidafu.flowtrace.sdk.system.NetworkMonitor
import dev.yidafu.flowtrace.sdk.system.PowerMonitor
import dev.yidafu.flowtrace.sdk.transport.AuthTokenGateway
import dev.yidafu.flowtrace.sdk.transport.BatchEncoder
import dev.yidafu.flowtrace.sdk.transport.Uploader
import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.time.Clock
import kotlin.time.Instant

/**
 * 双通道调度器测试（05 §5/§11）：T1~T4 触发、动态调速 clamp、422/429/401 错误语义、
 * 退避耗尽 ABANDONED 与 wake 复位、补传准入与 force 跳过、dedup 视为成功。
 * 虚假时钟 + MockEngine 响应队列 + 固定种子随机（§13 虚假时钟可测）。
 */
class DualChannelSchedulerTest {
    /** 虚假时钟（测试直接推 nowMs）。 */
    private class FakeClock(
        var nowMs: Long = 1_000_000L,
    ) : Clock {
        override fun now(): Instant = Instant.fromEpochMilliseconds(nowMs)
    }

    private class FakeNetwork : NetworkMonitor {
        override suspend fun isOnline() = true

        override suspend fun isUnmetered() = true
    }

    private class FakePower : PowerMonitor {
        override suspend fun isCharging() = true

        override suspend fun batteryPct(): Int? = 80

        override suspend fun isLowPowerMode() = false
    }

    private class FakeTokenGateway : AuthTokenGateway {
        var refreshCalls = 0

        override suspend fun token(forceRefresh: Boolean): String {
            if (forceRefresh) refreshCalls++
            return "token"
        }
    }

    private val queue = InMemoryQueue()
    private val responses = ArrayDeque<Pair<Int, ByteArray>>()

    private fun okBody(
        accepted: Int,
        nextInterval: Int? = null,
        deduplicated: Boolean = false,
    ): ByteArray {
        val interval = nextInterval?.let { "," + "\"nextUploadIntervalSec\":$it" } ?: ""
        val dedup = if (deduplicated) "," + "\"deduplicated\":true" else ""
        return """{"code":"OK","message":"ok","data":{"batchId":"x","accepted":$accepted$dedup$interval},"traceId":"t"}"""
            .encodeToByteArray()
    }

    private fun errBody(
        code: String,
        retryAfterSec: Long? = null,
    ): ByteArray {
        val ra = retryAfterSec?.let { "," + "\"retryAfterSec\":$it" } ?: ""
        return """{"code":"$code","message":"$code","data":null,"traceId":"t"$ra}""".encodeToByteArray()
    }

    private fun makeScheduler(
        clock: FakeClock,
        tokenGateway: FakeTokenGateway = FakeTokenGateway(),
    ): DualChannelScheduler {
        val http =
            HttpClient(
                MockEngine { _ ->
                    val (status, body) =
                        responses.removeFirstOrNull()
                            ?: (500 to """{"code":"INTERNAL","message":"无预设响应"}""".encodeToByteArray())
                    val headers =
                        if (status == 429) headersOf("Retry-After", "30") else headersOf()
                    respond(body, HttpStatusCode.fromValue(status), headers)
                },
            )
        val config = FlowtraceConfig(endpoint = "http://t/v1", deviceId = "d", userId = "u")
        return DualChannelScheduler(
            config = config,
            queue = queue,
            uploader = Uploader(config.endpoint, tokenGateway, http, requestTimeoutMs = 5_000),
            network = FakeNetwork(),
            power = FakePower(),
            headerProvider = {
                BatchEncoder.HeaderInfo(
                    batchId = "",
                    deviceId = "d",
                    userId = "u",
                    sessionId = null,
                    taskId = null,
                    channel = BatchChannel.REALTIME,
                    sdkVersion = "0.1.0",
                    appVersion = "",
                    platform = "test",
                    osVersion = "",
                    model = "",
                    clientTsMs = 0,
                )
            },
            clock = clock,
            random = Random(0),
            onEvent = { _ -> },
        )
    }

    /** 造 [count] 条 PENDING：时间戳贴近 [clock] 当前时刻（积压时长 <10min，不触发补传年龄准入）。 */
    private suspend fun seedPending(
        count: Int,
        clock: FakeClock,
    ) {
        repeat(count) { i ->
            val ts = clock.nowMs - (count - i) * 1000L
            queue.insertInbox(
                PointRow(id = "p$i", tsMs = ts, latQ = 39_908_700_000L, lngQ = 116_397_500_000L, createdAtMs = ts),
            )
            queue.markPending(listOf("p$i"))
        }
    }

    /** 调度器动作逃逸出 runTest 虚拟时钟：Uploader 的 withTimeout 需真实时间（MockEngine 真线程响应）。 */
    private suspend fun <T> real(block: suspend () -> T): T = withContext(Dispatchers.Default) { block() }

    @Test
    fun `T1_到点且有PENDING_上报成功标SENT`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(3, clock)
            responses.addLast(200 to okBody(accepted = 3))

            real { scheduler.tick() }
            assertEquals(0, queue.counts().pending)
            assertEquals(3, queue.counts().sent)
            assertNotNull(queue.getMeta(DualChannelScheduler.META_LAST_SUCCESS))
        }

    @Test
    fun `动态调速_响应interval覆盖并clamp到300`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(2, clock)
            responses.addLast(200 to okBody(accepted = 2, nextInterval = 999))

            real { scheduler.tick() }
            assertEquals(300, scheduler.currentIntervalSec())
        }

    @Test
    fun `T2_攒够triggerPoints事件驱动触发`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(20, clock)
            responses.addLast(200 to okBody(accepted = 20))

            real { scheduler.notifyPoints(hasMotionChange = false) }
            assertEquals(20, queue.counts().sent)
        }

    @Test
    fun `T4_围栏enter立即触发`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(1, clock)
            responses.addLast(200 to okBody(accepted = 1))

            real { scheduler.notifyGeofenceEnter() }
            assertEquals(1, queue.counts().sent)
        }

    @Test
    fun `连续失败_退避耗尽ABANDONED_wake复位后恢复`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(1, clock)
            repeat(5) { responses.addLast(500 to errBody("INTERNAL")) }

            // 5 轮 tick（每轮推时钟过退避期）→ attempts 1..5 → 第 5 次耗尽 ABANDONED
            real { scheduler.tick() }
            var gap = 10_000L
            repeat(4) {
                clock.nowMs += gap
                gap *= 6
                real { scheduler.tick() }
            }
            assertEquals(1, queue.listBatches(listOf(BatchStatus.ABANDONED)).size)
            assertEquals(1, queue.counts().pending) // 点行保持 PENDING
            assertEquals(0, queue.counts().inflight)

            // 退避静默：即使时钟推进很久，tick 不再触发（Long.MAX_VALUE 静默）
            clock.nowMs += 10 * 60_000L
            real { scheduler.tick() }
            assertEquals(1, queue.counts().pending)

            // wake：ABANDONED → OPEN、attempts 复位；下一轮 tick 成功
            real { scheduler.wake() }
            responses.addLast(200 to okBody(accepted = 1))
            real { scheduler.tick() }
            assertEquals(1, queue.counts().sent)
        }

    @Test
    fun `_422毒丸_整批放弃点行删除`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(2, clock)
            responses.addLast(422 to errBody("TS_OUT_OF_WINDOW"))

            real { scheduler.tick() }
            assertEquals(0, queue.counts().pending)
            val ledger = queue.listBatches(listOf(BatchStatus.DISCARDED))
            assertEquals(1, ledger.size)
            assertEquals("HTTP_422:TS_OUT_OF_WINDOW", ledger.first().lastError)
        }

    @Test
    fun `_429按RetryAfter挂起_期满恢复`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(2, clock)
            responses.addLast(429 to errBody("RATE_LIMITED", retryAfterSec = 120))
            responses.addLast(200 to okBody(accepted = 2))

            real { scheduler.tick() }
            assertEquals(2, queue.counts().pending) // 回 PENDING 进退避

            real { scheduler.tick() } // 退避期内不触发
            assertEquals(2, queue.counts().pending)

            clock.nowMs += 121_000 // 过 Retry-After
            real { scheduler.tick() }
            assertEquals(2, queue.counts().sent)
        }

    @Test
    fun `dedup视为成功`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(1, clock)
            responses.addLast(200 to okBody(accepted = 0, deduplicated = true))

            real { scheduler.tick() }
            assertEquals(1, queue.counts().sent)
        }

    @Test
    fun `_401刷新token重试一次`() =
        runTest {
            val clock = FakeClock()
            val gateway = FakeTokenGateway()
            val scheduler = makeScheduler(clock, gateway)
            seedPending(1, clock)
            responses.addLast(401 to errBody("UNAUTHORIZED"))
            responses.addLast(200 to okBody(accepted = 1))

            real { scheduler.tick() }
            assertEquals(1, queue.counts().sent)
            assertEquals(1, gateway.refreshCalls)
        }

    @Test
    fun `去抖_1秒内不重复触发`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(1, clock)
            responses.addLast(200 to okBody(accepted = 1))

            real { scheduler.notifyGeofenceEnter() } // 成功，lastAttempt = now
            clock.nowMs += 500 // <1s 去抖窗口
            real { scheduler.notifyGeofenceEnter() } // 去抖跳过
            assertEquals(1, queue.counts().sent)
        }

    @Test
    fun `补传准入_积压不足不跑_force跳过后成功`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(5, clock) // 低于 minBacklogPoints=200 且积压时长 <10min

            real { scheduler.runBackfillRound() } // 准入不通过 → 无上传
            assertEquals(5, queue.counts().pending)

            responses.addLast(200 to okBody(accepted = 5))
            real { scheduler.flushBackfill(force = true) } // force 跳过准入（§9.2 立即补传路径）
            assertEquals(5, queue.counts().sent)
        }

    @Test
    fun `补传500点大批_缩批或直发清空积压`() =
        runTest {
            val clock = FakeClock()
            val scheduler = makeScheduler(clock)
            seedPending(500, clock)
            responses.addLast(200 to okBody(accepted = 500))

            real { scheduler.flushBackfill(force = true) }
            assertEquals(500, queue.counts().sent)
        }
}
