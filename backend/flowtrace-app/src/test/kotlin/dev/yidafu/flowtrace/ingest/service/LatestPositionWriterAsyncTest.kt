package dev.yidafu.flowtrace.ingest.service

import dev.yidafu.flowtrace.ingest.config.UploadAsyncConfig
import dev.yidafu.flowtrace.ingest.config.UploadProperties
import dev.yidafu.flowtrace.ingest.metrics.UploadMetrics
import dev.yidafu.flowtrace.shared.cache.LatestPosition
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import dev.yidafu.flowtrace.shared.cache.TombstoneStore
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.asCoroutineDispatcher
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/**
 * 回归：实时位置投影必须真正走异步消费者协程、队列有界、Redis 故障不外溢（06 §4 / D20）。
 *
 * 守的五个点：
 * 1. `submit` 立即返回，写入跑在 `latest-position-writer-` 专用线程上——位置写不能进受理延迟；
 * 2. 队列满时 `submit` 返回 `false` 并计入 `dropped`，**绝不阻塞**请求线程；
 * 3. Redis 抛异常只丢本次更新（计入 `failed`），**不向调用方传播**——否则一次抖动会被端侧重试放大；
 * 4. 旧批（ts 更小）被 `writeIfNewer` 拒掉时计入 `skipped`，不算失败；
 * 5. 停机排空把已入队的位置写完。
 */
class LatestPositionWriterAsyncTest {
    private val registry = SimpleMeterRegistry()
    private val metrics = UploadMetrics(registry)
    private val props = UploadProperties()

    @Test
    fun `submit 立即返回且写入在专用线程上执行`() {
        val done = CountDownLatch(1)
        val store = RecordingStore(onWrite = { done.countDown() })

        withWriter(store) { writer ->
            val callerThread = Thread.currentThread().name
            val startNs = System.nanoTime()
            val accepted = writer.submit(samplePosition())
            val submitCostMs = (System.nanoTime() - startNs) / 1_000_000

            assertTrue(accepted, "空队列必须收下该位置")
            assertTrue(done.await(5, TimeUnit.SECONDS), "消费者未在 5s 内写完位置")
            assertNotEquals(callerThread, store.threadName, "协程调度失效：位置写跑在调用方线程上")
            assertTrue(
                store.threadName!!.startsWith("latest-position-writer-"),
                "未使用 UploadAsyncConfig 的专用线程池，实际线程：${store.threadName}",
            )
            assertTrue(submitCostMs < 1_000, "submit 未立即返回（耗时 ${submitCostMs}ms）")
        }
    }

    @Test
    fun `队列满时 submit 返回 false 且计入 dropped`() {
        // 卡住全部消费者：此时只有 Channel 的缓冲容量在吸收新位置
        val release = CountDownLatch(1)
        val blocked = CountDownLatch(UploadAsyncConfig.POSITION_PARALLELISM)
        val store =
            RecordingStore(
                onWrite = {
                    blocked.countDown()
                    release.await(10, TimeUnit.SECONDS)
                },
            )

        withWriter(store) { writer ->
            // 先用 POSITION_PARALLELISM 条把消费者全部占住（阻塞点会让单线程只吃一条）
            repeat(UploadAsyncConfig.POSITION_PARALLELISM) { assertTrue(writer.submit(samplePosition())) }
            assertTrue(blocked.await(5, TimeUnit.SECONDS), "消费者没起来")

            var accepted = 0
            var rejected = false
            repeat(UploadAsyncConfig.POSITION_QUEUE_CAPACITY + 16) {
                if (!rejected) {
                    if (writer.submit(samplePosition())) accepted++ else rejected = true
                }
            }

            assertTrue(rejected, "队列满后 submit 必须返回 false（满了就丢，不能反压受理）")
            assertEquals(
                UploadAsyncConfig.POSITION_QUEUE_CAPACITY,
                accepted,
                "消费者全被占住时缓冲应正好收满 capacity 条",
            )
            assertEquals(1.0, count("dropped"), "丢弃必须可见，否则排队丢位置是静默的")
            release.countDown()
        }
    }

    @Test
    fun `Redis 异常只丢本次更新不向调用方传播`() {
        val attempted = CountDownLatch(1)
        val store = RecordingStore(failWith = IllegalStateException("redis down"), onWrite = { attempted.countDown() })

        withWriter(store) { writer ->
            // submit 本身不能抛：位置写失败不能让一次已进 Kafka 的上报变成 5xx
            assertTrue(writer.submit(samplePosition()))
            assertTrue(attempted.await(5, TimeUnit.SECONDS), "消费者未尝试写入")
            awaitCount("failed", 1.0)
        }
    }

    @Test
    fun `旧批被 ts 比较拒掉时计入 skipped 而不是失败`() {
        val rejected = CountDownLatch(1)
        // 存储里已有更新的位置（ts 更大），本次投递必然被 writeIfNewer 拒掉
        val store = RecordingStore(newestTs = Long.MAX_VALUE, onWrite = { rejected.countDown() })

        withWriter(store) { writer ->
            assertTrue(writer.submit(samplePosition()))
            assertTrue(rejected.await(5, TimeUnit.SECONDS), "消费者未尝试写入")
            awaitCount("skipped", 1.0)
            assertEquals(0.0, count("failed"), "被 ts 比较拒绝是正常路径（补传旧批），不能算失败")
        }
    }

    @Test
    fun `停机排空把队列里剩余位置写完`() {
        val persisted = AtomicInteger()
        val store = RecordingStore(onWrite = { persisted.incrementAndGet() })

        withWriter(store) { writer ->
            repeat(50) { assertTrue(writer.submit(samplePosition())) }
            writer.drain()

            assertEquals(50, persisted.get(), "停机前已入队的位置必须写完（否则最新位置会停在重启前）")
        }
    }

    // ------------------------------------------------------------------ 测试脚手架

    /** 起一个用专用线程池调度器的 writer，用完先排空再关调度器（避免测试进程残留线程）。 */
    private fun withWriter(
        store: LatestPositionStore,
        block: (LatestPositionWriter) -> Unit,
    ) {
        val dispatcher = UploadAsyncConfig.latestPositionWriterThreadPool().asCoroutineDispatcher()
        val writer = LatestPositionWriter(store, NeverTombstone(), props, metrics, dispatcher)
        try {
            block(writer)
        } finally {
            // drain 幂等：队列已关时只是再 join 一次消费者
            writer.drain()
            dispatcher.close()
        }
    }

    /**
     * `ft_position_writes_total{result}` 的当前计数（未注册视为 0）。
     *
     * 走 `registry.meters` 而不是 `registry.get(name).counter()`：后者在指标未注册时抛
     * `MeterNotFoundException`，断言「某档没被记过」的用例反而会炸在这里。
     */
    private fun count(result: String): Double =
        registry.meters
            .filterIsInstance<Counter>()
            .firstOrNull { it.id.name == "ft.position.writes" && it.id.getTag("result") == result }
            ?.count() ?: 0.0

    /** 消费是异步的：等到计数到 [expected] 再断言，避免固定 sleep 造成的偶发失败。 */
    private fun awaitCount(
        result: String,
        expected: Double,
    ) {
        val deadlineNs = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (System.nanoTime() < deadlineNs) {
            if (count(result) >= expected) return
            Thread.sleep(10)
        }
        assertEquals(expected, count(result), "5s 内未见 result=$result 的计数")
    }

    private fun samplePosition(): LatestPosition =
        LatestPosition(
            userId = "u-1",
            deviceId = "dev-1",
            tsMs = 1_700_000_000_000,
            latQ = 390_000_000,
            lngQ = 1_160_000_000,
            accuracyCm = 500,
            speedMps = 1.5,
            bearingDeg = 90.0,
            updatedAtMs = 1_700_000_000_500,
        )

    /**
     * 存储替身：记录线程名与调用次数；`newestTs` 模拟 Redis 里已有的位置（决定 `writeIfNewer` 是否命中）；
     * `failWith` 模拟 Redis 不可用。
     */
    private class RecordingStore(
        private val newestTs: Long = Long.MIN_VALUE,
        private val failWith: Throwable? = null,
        private val onWrite: () -> Unit = {},
    ) : LatestPositionStore {
        @Volatile
        var threadName: String? = null
        val writtenTs = mutableListOf<Long>()

        override fun writeIfNewer(
            position: LatestPosition,
            ttlSec: Long,
        ): Boolean {
            threadName = Thread.currentThread().name
            onWrite()
            failWith?.let { throw it }
            if (position.tsMs <= newestTs) return false
            writtenTs += position.tsMs
            return true
        }

        override fun find(userId: String): LatestPosition? = null

        override fun findAll(userIds: Collection<String>): Map<String, LatestPosition> = emptyMap()

        override fun deleteUser(userId: String) = Unit
    }

    /** 墓碑替身：本文件不覆盖删除流，永远「无墓碑」（墓碑命中路径由删除作业侧测试覆盖）。 */
    private class NeverTombstone : TombstoneStore {
        override fun has(userId: String): Boolean = false

        override fun filterTombstoned(userIds: Collection<String>): Set<String> = emptySet()

        override fun mark(
            userId: String,
            jobId: String,
            ttl: Duration,
        ) = Unit
    }
}
