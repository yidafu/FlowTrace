package dev.yidafu.flowtrace.sdk.queue

/**
 * 本地队列仓储（05 §4，commonMain 契约）。
 *
 * 双实现：SQLDelight（生产，android-driver/native-driver 同一 .sq schema）与 InMemoryQueue（测试）。
 * 所有操作天然 suspend（SQLDelight coroutines 扩展）；组批类操作必须事务化（§4.3 批分配不变式）。
 */
interface QueueRepository {
    // ---- 采集落库（引擎直接写 INBOX，05 §3.3）----

    /** 引擎修复直接入库（status=INBOX）。 */
    suspend fun insertInbox(point: PointRow)

    /** 最老的 INBOX 行（ts 升序），Sampler 判定输入。 */
    suspend fun inboxWindow(limit: Int): List<PointRow>

    /** Sampler KEEP：INBOX → PENDING，可附加 flags（如 MOTION_CHANGE）。 */
    suspend fun markPending(
        ids: List<String>,
        addFlags: Int = 0,
    )

    /** Sampler DROP / 422 点级丢弃。 */
    suspend fun deletePoints(ids: List<String>)

    // ---- 组批与批生命周期（05 §4.3 批分配不变式）----

    /**
     * 新组批：取最老 ≤[maxPoints] 条**未带 batch_id** 的 PENDING 行，赋 idx 0..n-1 与
     * [batchId]，置 INFLIGHT，UPSERT 台账 OPEN。无可用行返回 null。
     */
    suspend fun assembleNewBatch(
        channel: BatchChannel,
        maxPoints: Int,
        batchId: String,
        nowMs: Long,
    ): AssembledBatch?

    /**
     * 复批重试：取本通道最老的 OPEN/ABANDONED 台账批，其 PENDING 成员按原 batch_id/batch_idx
     * 重组（ABANDONED 唤醒回 OPEN），保证重试字节与首次一致。无候选返回 null。
     */
    suspend fun retryOldestBatch(
        channel: BatchChannel,
        nowMs: Long,
    ): AssembledBatch?

    /** 上报成功：点行 → SENT + sent_at；台账 → SUCCEEDED。 */
    suspend fun markBatchSent(
        batchId: String,
        sentAtMs: Long,
    )

    /** 上报失败：点行 → PENDING（batch_id/idx 保留）；attempts+=1、last_error，台账回 OPEN。 */
    suspend fun markBatchFailed(
        batchId: String,
        lastError: String,
        nowMs: Long,
    )

    /** 退避耗尽静默：台账 → ABANDONED（点行保持 PENDING）。 */
    suspend fun markBatchAbandoned(
        batchId: String,
        nowMs: Long,
    )

    /** 422 毒丸：点行删除；台账 → DISCARDED（不再重试）。 */
    suspend fun discardBatch(
        batchId: String,
        lastError: String,
        nowMs: Long,
    )

    /** 释放整批：点行回 PENDING（batch_id/idx 保留）、台账行删除。用于补传超限缩批（不计 attempts）。 */
    suspend fun releaseBatch(batchId: String)

    /** 手动 flush(force) 唤醒：全部 ABANDONED 台账 → OPEN、attempts 复位。返回唤醒批数。 */
    suspend fun wakeAbandonedBatches(nowMs: Long): Int

    /** 崩溃恢复（启动时一次）：status=2 → 1（batch_id 保留）。返回复位行数。 */
    suspend fun recoverInflight(): Int

    // ---- FIFO 淘汰与隐私（05 §4.2 / §7）----

    /** 三类行独立淘汰：未上报（7d/10万，INFLIGHT 豁免）、SENT（72h/2万）、台账（7d）。 */
    suspend fun evict(
        nowMs: Long,
        maxAgeDays: Int,
        maxPoints: Int,
        sentKeepHours: Int,
        sentMaxRows: Int,
    ): EvictionStats

    /** 隐私：清空未上报数据（INBOX/PENDING/INFLIGHT）+ 对应 OPEN/ABANDONED 台账。 */
    suspend fun purgePending(): Int

    /** 清空本地全部数据（含 SENT 历史与台账；meta 保留 schemaVersion）。 */
    suspend fun purgeAll(): Int

    // ---- 状态查询（调度器 / Inspector）----

    suspend fun counts(): QueueCounts

    /** 最老 PENDING 点的 ts（补传积压准入判定）。 */
    suspend fun oldestPendingTsMs(): Long?

    /** 全部 ABANDONED/OPEN 台账批（管理页失败批摘要；statuses 为空表示全部）。 */
    suspend fun listBatches(
        statuses: List<BatchStatus> = emptyList(),
        limit: Int = 100,
    ): List<BatchRow>

    /** Inspector 分页查询（走 idx_point_status_ts；statuses 必填，倒序 (ts,id) 复合游标）。 */
    suspend fun queryPoints(
        statuses: List<PointStatus>,
        fromTsMs: Long,
        toTsMs: Long,
        limit: Int,
        cursor: String?,
    ): PointPage

    suspend fun getPoint(id: String): PointRow?

    suspend fun getBatchRow(batchId: String): BatchRow?

    /** 库体积（InMemory 返回估算值）。 */
    suspend fun dbBytes(): Long

    // ---- meta（lastSuccessTsMs / nextIntervalSec / motionMode / schemaVersion / bootedAtMs）----

    suspend fun getMeta(key: String): String?

    suspend fun putMeta(
        key: String,
        value: String,
    )
}
