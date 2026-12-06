package dev.yidafu.flowtrace.sdk.queue

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * InMemory 队列实现（测试与 iOS 模拟器快速验证用；05 §13 与 SQLDelight 实现跑同一契约套件）。
 * 语义与 SQLDelight 版本逐条对齐：批分配不变式、FIFO 淘汰、崩溃恢复。
 */
class InMemoryQueue : QueueRepository {
    private val mutex = Mutex()
    private val points = mutableListOf<PointRow>()
    private val batches = LinkedHashMap<String, BatchRow>()
    private val meta = mutableMapOf<String, String>()

    override suspend fun insertInbox(point: PointRow) = mutex.withLock { points += point.copy(status = PointStatus.INBOX) }

    override suspend fun inboxWindow(limit: Int): List<PointRow> =
        mutex.withLock {
            points.filter { it.status == PointStatus.INBOX }.sortedBy { it.tsMs }.take(limit)
        }

    override suspend fun markPending(
        ids: List<String>,
        addFlags: Int,
    ) = mutex.withLock {
        val idSet = ids.toSet()
        for (i in points.indices) {
            val p = points[i]
            if (p.id in idSet && p.status == PointStatus.INBOX) {
                points[i] = p.copy(status = PointStatus.PENDING, flags = p.flags or addFlags)
            }
        }
    }

    override suspend fun deletePoints(ids: List<String>) {
        mutex.withLock { points.removeAll { it.id in ids.toSet() } }
    }

    override suspend fun assembleNewBatch(
        channel: BatchChannel,
        maxPoints: Int,
        batchId: String,
        nowMs: Long,
    ): AssembledBatch? =
        mutex.withLock {
            val candidates =
                points
                    .filter { it.status == PointStatus.PENDING && it.batchId == null }
                    .sortedBy { it.tsMs }
                    .take(maxPoints)
            if (candidates.isEmpty()) return@withLock null
            val rows =
                candidates.mapIndexed { idx, p ->
                    val updated = p.copy(status = PointStatus.INFLIGHT, batchId = batchId, batchIdx = idx)
                    replace(updated)
                    updated
                }
            batches[batchId] =
                BatchRow(
                    batchId = batchId,
                    channel = channel,
                    status = BatchStatus.OPEN,
                    pointCount = rows.size,
                    attempts = 0,
                    lastError = null,
                    createdAtMs = nowMs,
                    updatedAtMs = nowMs,
                )
            AssembledBatch(batchId, channel, rows)
        }

    override suspend fun retryOldestBatch(
        channel: BatchChannel,
        nowMs: Long,
    ): AssembledBatch? =
        mutex.withLock {
            val candidates =
                batches.values
                    .filter {
                        it.channel == channel && (it.status == BatchStatus.OPEN || it.status == BatchStatus.ABANDONED)
                    }.sortedBy { it.createdAtMs }
            for (row in candidates) {
                val members =
                    points
                        .filter { it.batchId == row.batchId && it.status == PointStatus.PENDING }
                        .sortedBy { it.batchIdx ?: 0 }
                if (members.isEmpty()) continue
                val updated =
                    members.map { p ->
                        val w = p.copy(status = PointStatus.INFLIGHT)
                        replace(w)
                        w
                    }
                // ABANDONED 唤醒回 OPEN（attempts 保留，退避由调度器继续计）
                batches[row.batchId] = row.copy(status = BatchStatus.OPEN, updatedAtMs = nowMs)
                return@withLock AssembledBatch(row.batchId, row.channel, updated)
            }
            null
        }

    override suspend fun markBatchSent(
        batchId: String,
        sentAtMs: Long,
    ) {
        mutex.withLock {
            for (i in points.indices) {
                val p = points[i]
                if (p.batchId == batchId && p.status == PointStatus.INFLIGHT) {
                    points[i] = p.copy(status = PointStatus.SENT, sentAtMs = sentAtMs)
                }
            }
            batches[batchId]?.let { batches[batchId] = it.copy(status = BatchStatus.SUCCEEDED, updatedAtMs = sentAtMs) }
        }
    }

    override suspend fun markBatchFailed(
        batchId: String,
        lastError: String,
        nowMs: Long,
    ) {
        mutex.withLock {
            for (i in points.indices) {
                val p = points[i]
                if (p.batchId == batchId && p.status == PointStatus.INFLIGHT) {
                    points[i] = p.copy(status = PointStatus.PENDING) // batch_id/idx 保留
                }
            }
            batches[batchId]?.let {
                batches[batchId] =
                    it.copy(
                        attempts = it.attempts + 1,
                        lastError = lastError,
                        status = BatchStatus.OPEN,
                        updatedAtMs = nowMs,
                    )
            }
        }
    }

    override suspend fun markBatchAbandoned(
        batchId: String,
        nowMs: Long,
    ) {
        mutex.withLock {
            batches[batchId]?.let { batches[batchId] = it.copy(status = BatchStatus.ABANDONED, updatedAtMs = nowMs) }
        }
    }

    override suspend fun discardBatch(
        batchId: String,
        lastError: String,
        nowMs: Long,
    ) {
        mutex.withLock {
            points.removeAll { it.batchId == batchId && it.status != PointStatus.SENT }
            batches[batchId]?.let {
                batches[batchId] = it.copy(status = BatchStatus.DISCARDED, lastError = lastError, updatedAtMs = nowMs)
            }
        }
    }

    override suspend fun releaseBatch(batchId: String) {
        mutex.withLock {
            for (i in points.indices) {
                val p = points[i]
                if (p.batchId == batchId && p.status == PointStatus.INFLIGHT) {
                    points[i] = p.copy(status = PointStatus.PENDING) // batch_id/idx 保留
                }
            }
            batches.remove(batchId)
        }
    }

    override suspend fun wakeAbandonedBatches(nowMs: Long): Int =
        mutex.withLock {
            val woken =
                batches.values.filter { it.status == BatchStatus.ABANDONED }.map { it.batchId }
            for (id in woken) {
                batches[id] = batches.getValue(id).copy(status = BatchStatus.OPEN, attempts = 0, updatedAtMs = nowMs)
            }
            woken.size
        }

    override suspend fun recoverInflight(): Int =
        mutex.withLock {
            var n = 0
            for (i in points.indices) {
                val p = points[i]
                if (p.status == PointStatus.INFLIGHT) {
                    points[i] = p.copy(status = PointStatus.PENDING) // batch_id 保留
                    n++
                }
            }
            n
        }

    override suspend fun evict(
        nowMs: Long,
        maxAgeDays: Int,
        maxPoints: Int,
        sentKeepHours: Int,
        sentMaxRows: Int,
    ): EvictionStats =
        mutex.withLock {
            val unreportedBefore = points.count { it.status == PointStatus.INBOX || it.status == PointStatus.PENDING }
            // 未上报：按 created_at 过期（INFLIGHT 豁免）
            val agedCutoff = nowMs - maxAgeDays * 86_400_000L
            points.removeAll { (it.status == PointStatus.INBOX || it.status == PointStatus.PENDING) && it.createdAtMs < agedCutoff }
            // 未上报超量：按最老超额删除
            var remaining = points.count { it.status == PointStatus.INBOX || it.status == PointStatus.PENDING }
            if (remaining > maxPoints) {
                val excess = remaining - maxPoints
                val oldest =
                    points
                        .filter { it.status == PointStatus.INBOX || it.status == PointStatus.PENDING }
                        .sortedWith(compareBy({ it.createdAtMs }, { it.tsMs }))
                        .take(excess)
                        .map { it.id }
                        .toSet()
                points.removeAll { it.id in oldest }
                remaining -= excess
            }
            val unreportedDeleted = unreportedBefore - remaining
            // SENT：独立短窗口
            val sentCutoff = nowMs - sentKeepHours * 3_600_000L
            val sentBefore = points.count { it.status == PointStatus.SENT }
            points.removeAll { it.status == PointStatus.SENT && (it.sentAtMs ?: 0) < sentCutoff }
            var sentRemaining = points.count { it.status == PointStatus.SENT }
            if (sentRemaining > sentMaxRows) {
                val excess = sentRemaining - sentMaxRows
                val oldest =
                    points
                        .filter { it.status == PointStatus.SENT }
                        .sortedBy { it.sentAtMs ?: 0 }
                        .take(excess)
                        .map { it.id }
                        .toSet()
                points.removeAll { it.id in oldest }
                sentRemaining -= excess
            }
            val sentDeleted = sentBefore - sentRemaining
            // 台账：7d
            val batchCutoff = nowMs - 7 * 86_400_000L
            val batchBefore = batches.size
            batches.filterValues { it.updatedAtMs < batchCutoff }.keys.forEach { batches.remove(it) }
            EvictionStats(unreportedDeleted, sentDeleted, batchBefore - batches.size)
        }

    override suspend fun purgePending(): Int =
        mutex.withLock {
            val before = points.size
            points.removeAll { it.status != PointStatus.SENT }
            batches
                .filterValues { it.status == BatchStatus.OPEN || it.status == BatchStatus.ABANDONED }
                .keys
                .forEach { batches.remove(it) }
            before - points.size
        }

    override suspend fun purgeAll(): Int =
        mutex.withLock {
            val n = points.size + batches.size
            points.clear()
            batches.clear()
            n
        }

    override suspend fun counts(): QueueCounts =
        mutex.withLock {
            QueueCounts(
                inbox = points.count { it.status == PointStatus.INBOX },
                pending = points.count { it.status == PointStatus.PENDING },
                inflight = points.count { it.status == PointStatus.INFLIGHT },
                sent = points.count { it.status == PointStatus.SENT },
            )
        }

    override suspend fun oldestPendingTsMs(): Long? =
        mutex.withLock { points.filter { it.status == PointStatus.PENDING }.minOfOrNull { it.tsMs } }

    override suspend fun listBatches(
        statuses: List<BatchStatus>,
        limit: Int,
    ): List<BatchRow> =
        mutex.withLock {
            batches.values
                .filter { statuses.isEmpty() || it.status in statuses }
                .sortedByDescending { it.updatedAtMs }
                .take(limit)
        }

    override suspend fun queryPoints(
        statuses: List<PointStatus>,
        fromTsMs: Long,
        toTsMs: Long,
        limit: Int,
        cursor: String?,
    ): PointPage =
        mutex.withLock {
            val cursorRow = decodeCursor(cursor)
            val rows =
                points
                    .filter { p ->
                        val statusMatch = p.status in statuses && p.tsMs in fromTsMs..toTsMs
                        val cursorMatch =
                            cursorRow == null ||
                                p.tsMs < cursorRow.first ||
                                (p.tsMs == cursorRow.first && p.id < cursorRow.second)
                        statusMatch && cursorMatch
                    }.sortedWith(compareByDescending<PointRow> { it.tsMs }.thenByDescending { it.id })
                    .take(limit)
            // 不满一页即没有下一页（游标协议：仅满页时发出）
            PointPage(rows, if (rows.size < limit) null else encodeCursor(rows.lastOrNull()))
        }

    override suspend fun getPoint(id: String): PointRow? = mutex.withLock { points.firstOrNull { it.id == id } }

    override suspend fun getBatchRow(batchId: String): BatchRow? = mutex.withLock { batches[batchId] }

    override suspend fun dbBytes(): Long = mutex.withLock { points.size * 96L + batches.size * 128L + 512L } // 估算值，仅供诊断展示

    override suspend fun getMeta(key: String): String? = mutex.withLock { meta[key] }

    override suspend fun putMeta(
        key: String,
        value: String,
    ) = mutex.withLock { meta[key] = value }

    private fun replace(updated: PointRow) {
        val idx = points.indexOfFirst { it.id == updated.id }
        if (idx >= 0) points[idx] = updated
    }

    companion object {
        fun encodeCursor(row: PointRow?): String? = row?.let { "${it.tsMs}:${it.id}" }

        /** 无游标返回 null（从头开始）；否则取 (ts, id) 复合游标。 */
        fun decodeCursor(cursor: String?): Pair<Long, String>? {
            if (cursor == null) return null
            val parts = cursor.split(":", limit = 2)
            val ts = parts.getOrNull(0)?.toLongOrNull() ?: return null
            val id = parts.getOrNull(1) ?: ""
            return Pair(ts, id)
        }
    }
}
