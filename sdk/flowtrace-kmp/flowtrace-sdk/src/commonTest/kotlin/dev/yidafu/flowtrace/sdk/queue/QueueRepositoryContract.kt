package dev.yidafu.flowtrace.sdk.queue

import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/**
 * 队列仓储契约测试（05 §13「InMemoryQueue 与 SQLDelight 内存 driver 跑同一套件」）：
 * 批分配不变式（§4.3）、FIFO 淘汰（§4.2）、崩溃恢复、隐私清理。
 * InMemory 实例全目标跑；SQLDelight 实例挂 iosTest（android 单测无 Robolectric 不挂真驱动）。
 */
abstract class QueueRepositoryContract {
    abstract fun createQueue(): QueueRepository

    private fun row(
        ts: Long,
        flags: Int = 0,
        status: PointStatus = PointStatus.INBOX,
    ) = PointRow(
        id = "row-$ts-$flags-${status.code}",
        tsMs = ts,
        latQ = 39_908_700_000L,
        lngQ = 116_397_500_000L,
        accuracyCm = 1000,
        source = 3,
        flags = flags,
        status = status,
        createdAtMs = ts,
    )

    @Test
    fun `组批不变式_按ts升序赋idx并置INFLIGHT`() =
        runTest {
            val q = createQueue()
            for (ts in listOf(3_000L, 1_000L, 2_000L)) q.insertInbox(row(ts))
            q.markPending(listOf("row-3000-0-0", "row-1000-0-0", "row-2000-0-0"))

            val batch = q.assembleNewBatch(BatchChannel.REALTIME, maxPoints = 10, batchId = "b1", nowMs = 10_000)
            assertNotNull(batch)
            assertEquals("b1", batch.batchId)
            assertEquals(3, batch.rows.size)
            // 按 ts 升序赋 idx 0..n-1
            assertEquals(listOf(1_000L, 2_000L, 3_000L), batch.rows.map { it.tsMs })
            assertEquals(listOf(0, 1, 2), batch.rows.map { it.batchIdx })
            assertEquals(listOf(PointStatus.INFLIGHT, PointStatus.INFLIGHT, PointStatus.INFLIGHT), batch.rows.map { it.status })

            val ledger = q.getBatchRow("b1")
            assertNotNull(ledger)
            assertEquals(BatchStatus.OPEN, ledger.status)
            assertEquals(3, ledger.pointCount)
        }

    @Test
    fun `重试复批_沿用原batchId与idx_字节可重放`() =
        runTest {
            val q = createQueue()
            for (ts in listOf(1_000L, 2_000L)) q.insertInbox(row(ts))
            q.markPending(listOf("row-1000-0-0", "row-2000-0-0"))
            val first = q.assembleNewBatch(BatchChannel.REALTIME, 10, "b1", 10_000)!!
            // 失败回 PENDING（batch_id/idx 保留），attempts+1
            q.markBatchFailed("b1", "HTTP_500", 11_000)
            assertEquals(PointStatus.PENDING, q.getPoint("row-1000-0-0")?.status)
            assertEquals("b1", q.getPoint("row-1000-0-0")?.batchId)
            assertEquals(1, q.getBatchRow("b1")?.attempts)

            // 复批：同 batchId + 同 idx
            val retried = q.retryOldestBatch(BatchChannel.REALTIME, 12_000)!!
            assertEquals(first.batchId, retried.batchId)
            assertEquals(first.rows.map { it.batchIdx }, retried.rows.map { it.batchIdx })
            assertEquals(listOf(1_000L, 2_000L), retried.rows.map { it.tsMs })
        }

    @Test
    fun `上报成功_点行SENT台账SUCCEEDED`() =
        runTest {
            val q = createQueue()
            q.insertInbox(row(1_000))
            q.markPending(listOf("row-1000-0-0"))
            q.assembleNewBatch(BatchChannel.REALTIME, 10, "b1", 10_000)
            q.markBatchSent("b1", sentAtMs = 12_000)
            val point = q.getPoint("row-1000-0-0")
            assertEquals(PointStatus.SENT, point?.status)
            assertEquals(12_000L, point?.sentAtMs)
            assertEquals(BatchStatus.SUCCEEDED, q.getBatchRow("b1")?.status)
        }

    @Test
    fun `退避耗尽ABANDONED_点行保持PENDING_wake复位`() =
        runTest {
            val q = createQueue()
            q.insertInbox(row(1_000))
            q.markPending(listOf("row-1000-0-0"))
            q.assembleNewBatch(BatchChannel.REALTIME, 10, "b1", 10_000)
            q.markBatchFailed("b1", "NETWORK", 11_000)
            q.markBatchAbandoned("b1", 12_000)
            assertEquals(BatchStatus.ABANDONED, q.getBatchRow("b1")?.status)
            assertEquals(PointStatus.PENDING, q.getPoint("row-1000-0-0")?.status)

            assertEquals(1, q.wakeAbandonedBatches(13_000))
            assertEquals(BatchStatus.OPEN, q.getBatchRow("b1")?.status)
            assertEquals(0, q.getBatchRow("b1")?.attempts)
        }

    @Test
    fun `_422毒丸_点行删除台账DISCARDED`() =
        runTest {
            val q = createQueue()
            q.insertInbox(row(1_000))
            q.markPending(listOf("row-1000-0-0"))
            q.assembleNewBatch(BatchChannel.REALTIME, 10, "b1", 10_000)
            q.discardBatch("b1", "HTTP_422", 11_000)
            assertNull(q.getPoint("row-1000-0-0"))
            assertEquals(BatchStatus.DISCARDED, q.getBatchRow("b1")?.status)
            assertEquals("HTTP_422", q.getBatchRow("b1")?.lastError)
        }

    @Test
    fun `崩溃恢复_INFLIGHT复位PENDING保留batchId`() =
        runTest {
            val q = createQueue()
            q.insertInbox(row(1_000))
            q.markPending(listOf("row-1000-0-0"))
            q.assembleNewBatch(BatchChannel.REALTIME, 10, "b1", 10_000)
            // 模拟崩溃后重启
            assertEquals(1, q.recoverInflight())
            val point = q.getPoint("row-1000-0-0")
            assertEquals(PointStatus.PENDING, point?.status)
            assertEquals("b1", point?.batchId) // batch_id 保留（§4.3 崩溃重组沿用原 id）
            assertEquals(0, q.recoverInflight()) // 二次调用无副作用
        }

    @Test
    fun `FIFO淘汰_超量删最老_INFLIGHT豁免`() =
        runTest {
            val q = createQueue()
            // 5 条 PENDING + 1 条 INFLIGHT（豁免）
            for (ts in 1..5L) {
                q.insertInbox(row(ts * 1_000))
            }
            q.markPending((1..5L).map { "row-${it * 1000}-0-0" })
            q.assembleNewBatch(BatchChannel.REALTIME, maxPoints = 1, batchId = "b1", nowMs = 10_000) // 最老 1 条 INFLIGHT

            val stats = q.evict(nowMs = 20_000, maxAgeDays = 7, maxPoints = 3, sentKeepHours = 72, sentMaxRows = 100)
            assertEquals(1, stats.unreportedDeleted) // 4 PENDING 超 maxPoints=3 → 删最老 1 条（INFLIGHT 豁免）
            val counts = q.counts()
            assertEquals(3, counts.pending)
            assertEquals(1, counts.inflight)
        }

    @Test
    fun `FIFO淘汰_按maxAgeDays过期删除`() =
        runTest {
            val q = createQueue()
            q.insertInbox(row(0)) // created_at = 0
            q.insertInbox(row(100_000))
            q.markPending(listOf("row-0-0-0", "row-100000-0-0"))
            // 7 天窗口：created_at < now-7d 严格小于才删；now-7d == 100_000 → row-100000 保留
            q.evict(nowMs = 100_000 + 7 * 86_400_000L, maxAgeDays = 7, maxPoints = 100, sentKeepHours = 72, sentMaxRows = 100)
            assertNull(q.getPoint("row-0-0-0"))
            assertNotNull(q.getPoint("row-100000-0-0"))
        }

    @Test
    fun `SENT独立短窗口淘汰`() =
        runTest {
            val q = createQueue()
            q.insertInbox(row(0))
            q.markPending(listOf("row-0-0-0"))
            q.assembleNewBatch(BatchChannel.REALTIME, 10, "b1", 0)
            q.markBatchSent("b1", sentAtMs = 1_000)
            // 72h 内保留
            q.evict(nowMs = 1_000 + 71 * 3_600_000L, maxAgeDays = 7, maxPoints = 100, sentKeepHours = 72, sentMaxRows = 100)
            assertNotNull(q.getPoint("row-0-0-0"))
            // 72h 后删除
            q.evict(nowMs = 1_000 + 73 * 3_600_000L, maxAgeDays = 7, maxPoints = 100, sentKeepHours = 72, sentMaxRows = 100)
            assertNull(q.getPoint("row-0-0-0"))
        }

    @Test
    fun `隐私purgePending_清未上报留SENT`() =
        runTest {
            val q = createQueue()
            q.insertInbox(row(1_000))
            q.insertInbox(row(2_000))
            q.markPending(listOf("row-2000-0-0"))
            q.assembleNewBatch(BatchChannel.REALTIME, 1, "b1", 3_000) // row-1000 → INFLIGHT
            // 造一条 SENT
            q.insertInbox(row(4_000))
            q.markPending(listOf("row-4000-0-0"))
            val b2 = q.assembleNewBatch(BatchChannel.REALTIME, 1, "b2", 5_000)
            q.markBatchSent(b2!!.batchId, 6_000)

            val purged = q.purgePending()
            assertEquals(2, purged) // INBOX(row-1000) + INFLIGHT(row-2000) 全清，SENT(row-4000) 保留
            assertNull(q.getPoint("row-1000-0-0"))
            assertNull(q.getPoint("row-2000-0-0"))
            assertNotNull(q.getPoint("row-4000-0-0")) // SENT 保留
            assertNull(q.getBatchRow("b1")) // OPEN 台账清
            assertNotNull(q.getBatchRow("b2")) // SUCCEEDED 台账保留
        }

    @Test
    fun `Inspector分页_游标倒序翻页`() =
        runTest {
            val q = createQueue()
            for (ts in 1..5L) q.insertInbox(row(ts * 1_000))
            val page1 = q.queryPoints(listOf(PointStatus.INBOX), 0, Long.MAX_VALUE, 2, null)
            assertEquals(listOf(5_000L, 4_000L), page1.rows.map { it.tsMs })
            assertNotNull(page1.nextCursor)

            val page2 = q.queryPoints(listOf(PointStatus.INBOX), 0, Long.MAX_VALUE, 2, page1.nextCursor)
            assertEquals(listOf(3_000L, 2_000L), page2.rows.map { it.tsMs })

            val page3 = q.queryPoints(listOf(PointStatus.INBOX), 0, Long.MAX_VALUE, 2, page2.nextCursor)
            assertEquals(listOf(1_000L), page3.rows.map { it.tsMs })
            assertNull(page3.nextCursor)
        }

    @Test
    fun `meta读写_覆盖语义`() =
        runTest {
            val q = createQueue()
            assertNull(q.getMeta("k"))
            q.putMeta("k", "v1")
            assertEquals("v1", q.getMeta("k"))
            q.putMeta("k", "v2")
            assertEquals("v2", q.getMeta("k"))
        }
}
