package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.admin.config.AdminProperties
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import dev.yidafu.flowtrace.shared.cache.OnlineUserIndex
import dev.yidafu.flowtrace.shared.cache.TombstoneStore
import dev.yidafu.flowtrace.shared.model.JobStatus
import dev.yidafu.flowtrace.shared.model.JobType
import dev.yidafu.flowtrace.shared.persistence.repository.AuditActions
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import dev.yidafu.flowtrace.shared.persistence.repository.DirtyDayRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRow
import dev.yidafu.flowtrace.shared.persistence.repository.TraceBatchRepository
import dev.yidafu.flowtrace.shared.persistence.repository.TracePointRepository
import dev.yidafu.flowtrace.shared.persistence.repository.TraceSegmentRepository
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.boot.context.event.ApplicationReadyEvent
import org.springframework.context.event.EventListener
import org.springframework.stereotype.Component
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.util.UUID

/**
 * 用户轨迹删除作业（03 §10，D14）：协程后台执行，逐分区删除、断点可重跑。
 *
 * 顺序：墓碑（拦在途 Kafka + ingest 旁路）→ 批次/dirty_day → 按天块删点与段（每块独立事务，
 * 单块天数 `delete-days-per-batch`）→ Redis 位置与在线索引 → 审计 → DONE。
 * Kafka 不删（72h 自然过期 + 墓碑拦截），Parquet 冷数据因归档作业尚未接入暂不清理。
 *
 * 同用户同时只允许一个运行中作业：应用层 `findActive` 复用 + DB 部分唯一索引
 * `job_one_active_idx ((target,type) WHERE status IN ('QUEUED','RUNNING'))` 兜底并发窗口。
 * 启动期把进程中断遗留的 QUEUED/RUNNING 置 FAILED（[@failInterruptedJobs]），否则死作业
 * 会被幂等复用逻辑永久吞掉该用户的删除入口。
 *
 * **墓碑 TTL 覆盖整个作业执行期是拦截正确性的前提**：每块迭代续期墓碑，
 * TTL 过期后 processor/ingest 会恢复写入已删日期的分区。
 */
@Component
class DeleteJobService(
    private val jobs: JobRepository,
    private val points: TracePointRepository,
    private val segments: TraceSegmentRepository,
    private val batches: TraceBatchRepository,
    private val dirtyDays: DirtyDayRepository,
    private val positions: LatestPositionStore,
    private val userIndex: OnlineUserIndex,
    private val tombstone: TombstoneStore,
    private val audit: AuditLogRepository,
    private val properties: AdminProperties,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO + CoroutineName("trace-delete-job"))

    /** 受理删除请求：同用户已有 QUEUED/RUNNING 作业时直接复用其 jobId。 */
    fun start(
        userId: String,
        start: Instant?,
        end: Instant?,
        actor: String,
    ): JobRow {
        val target = "user:$userId"
        jobs.findActive(JobType.USER_TRACES_DELETE, target)?.let { return it }
        val now = Instant.now()
        val from = start ?: now.minus(Duration.ofDays(properties.deleteDefaultRangeDays.toLong()))
        val to = end ?: now.plus(Duration.ofDays(1))
        val totalDays = ((to.toEpochMilli() - from.toEpochMilli() + DAY_MS - 1) / DAY_MS).toInt()
        val job =
            insertOrReuseActive(
                JobRow(
                    jobId = newJobId(),
                    type = JobType.USER_TRACES_DELETE,
                    status = JobStatus.QUEUED,
                    target = target,
                    actor = actor,
                    progressJson =
                        mapper.writeValueAsString(
                            mapOf(
                                "totalDays" to totalDays,
                                "doneDays" to 0,
                                "deletedPoints" to 0,
                                "startMs" to from.toEpochMilli(),
                                "endMs" to to.toEpochMilli(),
                            ),
                        ),
                    error = null,
                    createdAt = now,
                    updatedAt = now,
                ),
            )
        scope.launch { execute(job.jobId, userId, from, to, totalDays, actor) }
        return job
    }

    /**
     * check-then-act 有并发窗口：两请求同时 `findActive` 为空 → 都 insert。
     * DB 侧由部分唯一索引兜底，撞索引的请求回读既有作业返回同一 jobId（04 §4 幂等契约：
     * 调用方拿到的必须是同一个 jobId，而不是两个互相覆盖进度的作业）。
     */
    private fun insertOrReuseActive(row: JobRow): JobRow {
        repeat(2) {
            try {
                return jobs.insert(row)
            } catch (ex: Exception) {
                if (isUniqueViolation(ex)) {
                    jobs.findActive(JobType.USER_TRACES_DELETE, row.target)?.let { return it }
                } else {
                    throw ex
                }
            }
        }
        throw IllegalStateException("插入作业反复撞唯一索引且读不到活动作业: ${row.target}")
    }

    private fun isUniqueViolation(ex: Throwable): Boolean =
        generateSequence(ex as Throwable?) { it.cause }.any { it is SQLException && it.sqlState == UNIQUE_VIOLATION_SQLSTATE }

    /** 作业主体；internal 供测试直接驱动，生产只从 [start] 的协程入口调用。 */
    internal suspend fun execute(
        jobId: String,
        userId: String,
        from: Instant,
        to: Instant,
        totalDays: Int,
        actor: String,
    ): Unit =
        withContext(Dispatchers.IO) {
            try {
                // RUNNING 置位必须在 try 内：DB 抖动时作业要落 FAILED 可重跑，而不是卡死在 QUEUED
                jobs.updateStatus(jobId, JobStatus.RUNNING)
                // 墓碑必须先立：执行期间到达的 Kafka 批次会被 processor 丢弃，ingest 旁路
                // （LatestPositionWriter / TraceBatchWriter）也在消费侧检查墓碑
                tombstone.mark(userId, jobId, Duration.ofMillis(properties.tombstoneTtlMs))
                batches.deleteByUser(userId)
                dirtyDays.deleteByUser(userId)

                var deletedPoints = 0L
                val chunkDays = properties.deleteDaysPerBatch.coerceAtLeast(1)
                var chunk = 0
                while (chunk < totalDays) {
                    ensureActive()
                    // 续期墓碑：「TTL 覆盖整个作业执行期」是拦截正确性的前提——长作业跑超 TTL 后
                    // processor/ingest 会恢复写入已删日期的分区，而作业却照常报 DONE
                    tombstone.mark(userId, jobId, Duration.ofMillis(properties.tombstoneTtlMs))
                    val chunkFrom = from.toEpochMilli() + chunk * DAY_MS
                    val chunkTo = minOf(chunkFrom + chunkDays * DAY_MS, to.toEpochMilli())
                    deletedPoints += points.deleteByUser(userId, chunkFrom, chunkTo)
                    segments.deleteByUser(userId, chunkFrom, chunkTo)
                    chunk += chunkDays
                    jobs.updateProgress(
                        jobId,
                        mapper.writeValueAsString(
                            mapOf(
                                "totalDays" to totalDays,
                                "doneDays" to minOf(chunk, totalDays),
                                "deletedPoints" to deletedPoints,
                                "startMs" to from.toEpochMilli(),
                                "endMs" to to.toEpochMilli(),
                            ),
                        ),
                    )
                }

                positions.deleteUser(userId)
                userIndex.remove(userId)
                audit.append(
                    actor = actor,
                    action = AuditActions.USER_TRACES_DELETE,
                    target = userId,
                    detailJson = mapper.writeValueAsString(mapOf("jobId" to jobId, "deletedPoints" to deletedPoints)),
                )
                jobs.updateStatus(jobId, JobStatus.DONE)
                log.info("用户轨迹删除完成 jobId={} userId={} days={} points={}", jobId, userId, totalDays, deletedPoints)
            } catch (ex: CancellationException) {
                jobs.updateStatus(jobId, JobStatus.FAILED, "作业被取消，可重跑")
                throw ex
            } catch (ex: Exception) {
                jobs.updateStatus(jobId, JobStatus.FAILED, ex.message?.take(MAX_ERROR_CHARS))
                log.error("用户轨迹删除失败 jobId={} userId={} cause={}", jobId, userId, ex.message, ex)
            }
        }

    /**
     * 启动期恢复：进程被 SIGKILL/OOM/强杀时 [@PreDestroy] 不会执行，遗留的 QUEUED/RUNNING
     * 作业永远不会再推进，而 `start()` 的幂等复用会把它当成「运行中」原样返回——该用户的
     * 隐私删除入口被永久堵死。置 FAILED 走「可重跑」路径（03 §10、04 §4）。
     * 失败不阻塞启动（遗留作业可手工处置）。
     */
    @EventListener(ApplicationReadyEvent::class)
    fun failInterruptedJobs() {
        try {
            val stale = jobs.findActiveByType(JobType.USER_TRACES_DELETE)
            for (job in stale) {
                jobs.updateStatus(job.jobId, JobStatus.FAILED, "进程重启中断，可重跑")
                log.warn("遗留删除作业置为 FAILED（进程重启中断，可重跑） jobId={} target={}", job.jobId, job.target)
            }
        } catch (ex: Exception) {
            log.error("启动期删除作业恢复失败（不阻塞启动） cause={}", ex.message, ex)
        }
    }

    /** 停机时取消在跑的作业；job 表状态留 FAILED 可重跑。 */
    @PreDestroy
    fun close() {
        scope.cancel()
    }

    internal fun isShutdown(): Boolean = !scope.isActive

    private fun newJobId(): String = "j-${UUID.randomUUID()}"

    private companion object {
        val mapper = jacksonObjectMapper()
        const val DAY_MS = 86_400_000L
        const val MAX_ERROR_CHARS = 500
        const val UNIQUE_VIOLATION_SQLSTATE = "23505"
    }
}
