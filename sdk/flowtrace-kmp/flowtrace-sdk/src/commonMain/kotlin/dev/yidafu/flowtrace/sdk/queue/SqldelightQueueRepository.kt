package dev.yidafu.flowtrace.sdk.queue

import dev.yidafu.flowtrace.sdk.queue.db.Batch
import dev.yidafu.flowtrace.sdk.queue.db.FlowtraceQueue
import dev.yidafu.flowtrace.sdk.queue.db.Point
import dev.yidafu.flowtrace.sdk.queue.db.flowtracesdk.newInstance
import dev.yidafu.flowtrace.sdk.system.ioDispatcher
import kotlinx.coroutines.withContext

/**
 * SQLDelight 队列实现（05 §4）：android-driver / native-driver 同一 .sq schema。
 *
 * 同步生成 API + `withContext(ioDispatcher)` 包裹；事务块内无挂起点（sqlite 线程本地事务
 * 在单线程块内安全）。批分配不变式（§4.3）的事务边界在 [assembleNewBatch]/[retryOldestBatch]/
 * [markBatchSent]/[markBatchFailed] 等方法内保持。
 */
class SqldelightQueueRepository(
    private val driverFactory: QueueDriverFactory,
    private val dbName: String = "flowtrace.db",
) : QueueRepository {
    private val db: FlowtraceQueue = FlowtraceQueue::class.newInstance(driverFactory.create(dbName))
    private val q get() = db.queueQueries

    override suspend fun insertInbox(point: PointRow) {
        withContext(ioDispatcher) {
            q.insertInbox(
                id = point.id,
                session_id = point.sessionId,
                task_id = point.taskId,
                ts = point.tsMs,
                lat_q = point.latQ,
                lng_q = point.lngQ,
                accuracy_cm = point.accuracyCm?.toLong(),
                speed_mps = point.speedMps?.toDouble(),
                bearing_deg = point.bearingDeg?.toLong(),
                altitude_cm = point.altitudeCm?.toLong(),
                source = point.source.toLong(),
                flags = point.flags.toLong(),
                status = PointStatus.INBOX.code.toLong(),
                batch_id = point.batchId,
                batch_idx = point.batchIdx?.toLong(),
                sent_at = point.sentAtMs,
                created_at = point.createdAtMs,
            )
        }
    }

    override suspend fun inboxWindow(limit: Int): List<PointRow> =
        withContext(ioDispatcher) {
            q.selectOldestInbox(limit.toLong()).executeAsList().map { it.toRow() }
        }

    override suspend fun markPending(
        ids: List<String>,
        addFlags: Int,
    ) {
        if (ids.isEmpty()) return
        withContext(ioDispatcher) { q.markPendingByIds(addFlags.toLong(), ids) }
    }

    override suspend fun deletePoints(ids: List<String>) {
        if (ids.isEmpty()) return
        withContext(ioDispatcher) { q.deletePointsByIds(ids) }
    }

    override suspend fun assembleNewBatch(
        channel: BatchChannel,
        maxPoints: Int,
        batchId: String,
        nowMs: Long,
    ): AssembledBatch? =
        withContext(ioDispatcher) {
            var result: AssembledBatch? = null
            db.transaction {
                val rows = q.selectOldestUnbatchedPending(maxPoints.toLong()).executeAsList()
                if (rows.isEmpty()) return@transaction
                val assigned =
                    rows.mapIndexed { idx, p ->
                        val updated =
                            p.copy(status = PointStatus.INFLIGHT.code.toLong(), batch_id = batchId, batch_idx = idx.toLong())
                        q.markInflight(batchId, idx.toLong(), p.id)
                        updated
                    }
                q.insertBatchOpenIgnore(
                    batch_id = batchId,
                    channel = channel.code.toLong(),
                    point_count = assigned.size.toLong(),
                    created_at = nowMs,
                    updated_at = nowMs,
                )
                q.updateBatchOpen(nowMs, batchId)
                result = AssembledBatch(batchId, channel, assigned.map { it.toRow() })
            }
            result
        }

    override suspend fun retryOldestBatch(
        channel: BatchChannel,
        nowMs: Long,
    ): AssembledBatch? =
        withContext(ioDispatcher) {
            var result: AssembledBatch? = null
            db.transaction {
                val candidates =
                    q
                        .selectOldestRetryBatch(channel.code.toLong())
                        .executeAsList()
                        .filter { it.status == BatchStatus.OPEN.code.toLong() || it.status == BatchStatus.ABANDONED.code.toLong() }
                for (row in candidates) {
                    val members =
                        q.selectBatchMembers(row.batch_id).executeAsList()
                    if (members.isEmpty()) continue
                    for (p in members) {
                        q.markInflight(row.batch_id, p.batch_idx ?: 0L, p.id)
                    }
                    q.updateBatchOpen(nowMs, row.batch_id) // ABANDONED 唤醒回 OPEN
                    result =
                        AssembledBatch(
                            row.batch_id,
                            BatchChannel.fromCode(row.channel.toInt()),
                            members.map { it.toRow().copy(status = PointStatus.INFLIGHT) },
                        )
                    break
                }
            }
            result
        }

    override suspend fun markBatchSent(
        batchId: String,
        sentAtMs: Long,
    ) {
        withContext(ioDispatcher) {
            db.transaction {
                q.markBatchSentRows(sentAtMs, batchId)
                q.markBatchSentRow(sentAtMs, batchId)
            }
        }
    }

    override suspend fun markBatchFailed(
        batchId: String,
        lastError: String,
        nowMs: Long,
    ) {
        withContext(ioDispatcher) {
            db.transaction {
                q.markBatchFailedRows(batchId)
                q.markBatchFailedRow(lastError, nowMs, batchId)
            }
        }
    }

    override suspend fun markBatchAbandoned(
        batchId: String,
        nowMs: Long,
    ) {
        withContext(ioDispatcher) { q.markBatchAbandonedRow(nowMs, batchId) }
    }

    override suspend fun discardBatch(
        batchId: String,
        lastError: String,
        nowMs: Long,
    ) {
        withContext(ioDispatcher) {
            db.transaction {
                q.discardBatchRows(batchId)
                q.discardBatchRow(lastError, nowMs, batchId)
            }
        }
    }

    override suspend fun releaseBatch(batchId: String) {
        withContext(ioDispatcher) {
            db.transaction {
                q.releaseBatchRows(batchId)
                q.releaseBatchRow(batchId)
            }
        }
    }

    override suspend fun wakeAbandonedBatches(nowMs: Long): Int = withContext(ioDispatcher) { q.wakeAbandonedBatches(nowMs).value.toInt() }

    override suspend fun recoverInflight(): Int = withContext(ioDispatcher) { q.recoverInflightPoints().value.toInt() }

    override suspend fun evict(
        nowMs: Long,
        maxAgeDays: Int,
        maxPoints: Int,
        sentKeepHours: Int,
        sentMaxRows: Int,
    ): EvictionStats =
        withContext(ioDispatcher) {
            var unreportedDeleted = 0
            var sentDeleted = 0
            var batchDeleted = 0
            db.transaction {
                val before = q.countUnreported().executeAsOne()
                q.deleteAgedUnreported(nowMs - maxAgeDays * 86_400_000L)
                val remaining = q.countUnreported().executeAsOne()
                unreportedDeleted += (before - remaining).toInt()
                if (remaining > maxPoints) {
                    val excess = remaining - maxPoints
                    val deleted = q.deleteOldestUnreported(excess).value
                    unreportedDeleted += deleted.toInt()
                }
                val sentBefore = q.countSent().executeAsOne()
                q.deleteAgedSent(nowMs - sentKeepHours * 3_600_000L)
                val sentRemaining = q.countSent().executeAsOne()
                sentDeleted += (sentBefore - sentRemaining).toInt()
                if (sentRemaining > sentMaxRows) {
                    val excess = sentRemaining - sentMaxRows
                    val deleted = q.deleteOldestSent(excess).value
                    sentDeleted += deleted.toInt()
                }
                batchDeleted += q.deleteAgedBatches(nowMs - 7 * 86_400_000L).value.toInt()
            }
            EvictionStats(unreportedDeleted, sentDeleted, batchDeleted)
        }

    override suspend fun purgePending(): Int =
        withContext(ioDispatcher) {
            var n = 0
            db.transaction {
                n = q.purgeUnreported().value.toInt()
                q.purgeOpenBatches()
            }
            n
        }

    override suspend fun purgeAll(): Int =
        withContext(ioDispatcher) {
            var n = 0
            db.transaction {
                n = q.purgeAllPoints().value.toInt() + q.purgeAllBatches().value.toInt()
            }
            n
        }

    override suspend fun counts(): QueueCounts =
        withContext(ioDispatcher) {
            val map = q.countByStatus().executeAsList().associate { it.status.toInt() to it.cnt.toInt() }
            QueueCounts(
                inbox = map[PointStatus.INBOX.code] ?: 0,
                pending = map[PointStatus.PENDING.code] ?: 0,
                inflight = map[PointStatus.INFLIGHT.code] ?: 0,
                sent = map[PointStatus.SENT.code] ?: 0,
            )
        }

    override suspend fun oldestPendingTsMs(): Long? = withContext(ioDispatcher) { q.oldestPendingTs().executeAsOne().MIN }

    override suspend fun listBatches(
        statuses: List<BatchStatus>,
        limit: Int,
    ): List<BatchRow> =
        withContext(ioDispatcher) {
            val rows =
                if (statuses.isEmpty()) {
                    q.listAllBatches(limit.toLong()).executeAsList()
                } else {
                    q.listBatchesByStatus(statuses.map { it.code.toLong() }, limit.toLong()).executeAsList()
                }
            rows.map { it.toRow() }
        }

    override suspend fun queryPoints(
        statuses: List<PointStatus>,
        fromTsMs: Long,
        toTsMs: Long,
        limit: Int,
        cursor: String?,
    ): PointPage =
        withContext(ioDispatcher) {
            val cursorRow = InMemoryQueue.decodeCursor(cursor)
            val rows =
                q
                    .queryPointsPage(
                        statuses = statuses.map { it.code.toLong() },
                        fromTs = fromTsMs,
                        toTs = toTsMs,
                        cursorTs = cursorRow?.first,
                        cursorId = cursorRow?.second ?: "",
                        limit = limit.toLong(),
                    ).executeAsList()
            val mapped = rows.map { it.toRow() }
            // 不满一页即没有下一页（游标协议：仅满页时发出）
            PointPage(mapped, if (mapped.size < limit) null else InMemoryQueue.encodeCursor(mapped.lastOrNull()))
        }

    override suspend fun getPoint(id: String): PointRow? =
        withContext(ioDispatcher) {
            q
                .getPointById(id)
                .executeAsList()
                .firstOrNull()
                ?.toRow()
        }

    override suspend fun getBatchRow(batchId: String): BatchRow? =
        withContext(ioDispatcher) {
            q
                .getBatchById(batchId)
                .executeAsList()
                .firstOrNull()
                ?.toRow()
        }

    override suspend fun dbBytes(): Long = withContext(ioDispatcher) { driverFactory.fileSizeBytes(dbName) }

    override suspend fun getMeta(key: String): String? =
        withContext(ioDispatcher) {
            q
                .getMeta(key)
                .executeAsList()
                .firstOrNull()
                ?.value_
        }

    override suspend fun putMeta(
        key: String,
        value: String,
    ) {
        withContext(ioDispatcher) {
            q.insertMetaIgnore(key, value)
            q.updateMeta(value, key)
        }
    }

    private fun Point.toRow(): PointRow =
        PointRow(
            id = id,
            sessionId = session_id,
            taskId = task_id,
            tsMs = ts,
            latQ = lat_q,
            lngQ = lng_q,
            accuracyCm = accuracy_cm?.toInt(),
            speedMps = speed_mps?.toFloat(),
            bearingDeg = bearing_deg?.toInt(),
            altitudeCm = altitude_cm?.toInt(),
            source = source.toInt(),
            flags = flags.toInt(),
            status = PointStatus.fromCode(status.toInt()),
            batchId = batch_id,
            batchIdx = batch_idx?.toInt(),
            sentAtMs = sent_at,
            createdAtMs = created_at,
        )

    private fun Batch.toRow(): BatchRow =
        BatchRow(
            batchId = batch_id,
            channel = BatchChannel.fromCode(channel.toInt()),
            status = BatchStatus.fromCode(status.toInt()),
            pointCount = point_count.toInt(),
            attempts = attempts.toInt(),
            lastError = last_error,
            createdAtMs = created_at,
            updatedAtMs = updated_at,
        )
}
