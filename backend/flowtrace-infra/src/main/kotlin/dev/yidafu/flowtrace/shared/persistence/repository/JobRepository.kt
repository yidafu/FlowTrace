package dev.yidafu.flowtrace.shared.persistence.repository

import dev.yidafu.flowtrace.shared.model.JobStatus
import dev.yidafu.flowtrace.shared.model.JobType
import dev.yidafu.flowtrace.shared.persistence.table.JobTable
import org.jetbrains.exposed.v1.core.ResultRow
import org.jetbrains.exposed.v1.core.SortOrder
import org.jetbrains.exposed.v1.core.SqlExpressionBuilder.eq
import org.jetbrains.exposed.v1.core.SqlExpressionBuilder.inList
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import org.springframework.stereotype.Repository
import java.time.Instant

/** `job` 的一行。 */
data class JobRow(
    val jobId: String,
    val type: JobType,
    val status: JobStatus,
    val target: String,
    val actor: String,
    val progressJson: String,
    val error: String?,
    val createdAt: Instant,
    val updatedAt: Instant,
)

/** 作业表读写（06 §6）。所有写路径都在单条 SQL 上完成，不使用长事务。 */
@Repository
open class JobRepository {
    fun insert(row: JobRow): JobRow =
        transaction {
            JobTable.insert {
                it[JobTable.jobId] = row.jobId
                it[JobTable.type] = row.type.name
                it[JobTable.status] = row.status.name
                it[JobTable.target] = row.target
                it[JobTable.actor] = row.actor
                it[JobTable.progress] = row.progressJson
                it[JobTable.error] = row.error
                it[JobTable.createdAt] = row.createdAt
                it[JobTable.updatedAt] = row.updatedAt
            }
            row
        }

    fun findById(jobId: String): JobRow? =
        transaction {
            JobTable
                .selectAll()
                .where { JobTable.jobId eq jobId }
                .map(::toJobRow)
                .singleOrNull()
        }

    /** 同 `(target, type)` 的运行中作业（QUEUED/RUNNING）；多个取最新，供幂等复用。 */
    fun findActive(
        type: JobType,
        target: String,
    ): JobRow? =
        transaction {
            JobTable
                .selectAll()
                .where {
                    (JobTable.target eq target) and
                        (JobTable.type eq type.name) and
                        (JobTable.status inList listOf(JobStatus.QUEUED.name, JobStatus.RUNNING.name))
                }.orderBy(JobTable.createdAt to SortOrder.DESC)
                .limit(1)
                .map(::toJobRow)
                .singleOrNull()
        }

    /** 该类型的**全部**活动作业（QUEUED/RUNNING），启动期恢复（进程中断遗留）用。 */
    fun findActiveByType(type: JobType): List<JobRow> =
        transaction {
            JobTable
                .selectAll()
                .where {
                    (JobTable.type eq type.name) and
                        (JobTable.status inList listOf(JobStatus.QUEUED.name, JobStatus.RUNNING.name))
                }.orderBy(JobTable.createdAt to SortOrder.ASC)
                .map(::toJobRow)
        }

    /** 状态流转；[error] 只在 FAILED 时有意义。@return 影响行数 */
    fun updateStatus(
        jobId: String,
        status: JobStatus,
        error: String? = null,
    ): Int =
        transaction {
            JobTable.update({ JobTable.jobId eq jobId }) {
                it[JobTable.status] = status.name
                it[JobTable.error] = error
                it[JobTable.updatedAt] = Instant.now()
            }
        }

    /** 写断点进度（每处理完一个分区/一步提交一次）。@return 影响行数 */
    fun updateProgress(
        jobId: String,
        progressJson: String,
    ): Int =
        transaction {
            JobTable.update({ JobTable.jobId eq jobId }) {
                it[JobTable.progress] = progressJson
                it[JobTable.updatedAt] = Instant.now()
            }
        }

    private fun toJobRow(row: ResultRow): JobRow =
        JobRow(
            jobId = row[JobTable.jobId],
            type = JobType.from(row[JobTable.type]),
            status = JobStatus.from(row[JobTable.status]),
            target = row[JobTable.target],
            actor = row[JobTable.actor],
            progressJson = row[JobTable.progress],
            error = row[JobTable.error],
            createdAt = row[JobTable.createdAt],
            updatedAt = row[JobTable.updatedAt],
        )
}
