package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.admin.dlq.DlqRecordReader
import dev.yidafu.flowtrace.admin.dto.ReprocessResponse
import dev.yidafu.flowtrace.shared.model.DirtyDayReason
import dev.yidafu.flowtrace.shared.model.JobStatus
import dev.yidafu.flowtrace.shared.model.JobType
import dev.yidafu.flowtrace.shared.persistence.repository.AuditActions
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import dev.yidafu.flowtrace.shared.persistence.repository.DirtyDayRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRow
import dev.yidafu.flowtrace.shared.persistence.repository.TraceBatchRepository
import org.apache.kafka.clients.producer.ProducerRecord
import org.springframework.beans.factory.annotation.Value
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.TimeUnit

/**
 * 重处理（06 §3.6 / §3.7）：
 * - `user-day`：写 dirty_day(MANUAL)，由 process 包的重算任务消费；
 * - `dlq`：从 DLQ 读原字节重投主 topic，并把受影响日期写 dirty_day(LATE_DATA) 让段回补。
 *
 * 两类操作都在同一请求内完成，作业表留痕并供 `GET /v1/jobs/{jobId}` 查询。
 */
@Component
class ReprocessService(
    private val dirtyDays: DirtyDayRepository,
    private val jobs: JobRepository,
    private val audit: AuditLogRepository,
    private val reader: DlqRecordReader,
    private val batches: TraceBatchRepository,
    private val kafkaTemplate: KafkaTemplate<String, ByteArray>,
    @Value("\${flowtrace.upload.topic:trace.batch.v1}") private val mainTopic: String,
    @Value("\${flowtrace.kafka.send-timeout-sec:5}") private val sendTimeoutSec: Long,
) {
    /** 按用户+UTC 日期重算段；入队幂等，重复触发返回同一语义（但生成新 jobId 留痕）。 */
    fun reprocessUserDay(
        userId: String,
        day: LocalDate,
        actor: String,
    ): ReprocessResponse {
        val enqueued = dirtyDays.enqueue(userId, listOf(day), reason = DirtyDayReason.MANUAL)
        val progress = mapper.writeValueAsString(mapOf("userId" to userId, "day" to day.toString(), "enqueued" to enqueued))
        val job =
            jobs.insert(
                JobRow(
                    jobId = newJobId(),
                    type = JobType.REPROCESS,
                    status = JobStatus.DONE,
                    target = "user-day:$userId:$day",
                    actor = actor,
                    progressJson = progress,
                    error = null,
                    createdAt = Instant.now(),
                    updatedAt = Instant.now(),
                ),
            )
        writeAudit(actor, AuditActions.REPROCESS, job.target, progress)
        return ReprocessResponse(jobId = job.jobId, status = job.status.name)
    }

    /**
     * 死信重投：先建 RUNNING 作业，再扫描 DLQ 原字节重投。
     * 未命中的 batchId 原样回给调用方（可能超出扫描窗口，或本就没有死信）。
     */
    fun reprocessDlq(
        batchIds: Collection<String>,
        actor: String,
    ): ReprocessResponse {
        val now = Instant.now()
        val job =
            jobs.insert(
                JobRow(
                    jobId = newJobId(),
                    type = JobType.REPROCESS,
                    status = JobStatus.RUNNING,
                    target = "dlq:${batchIds.size}",
                    actor = actor,
                    progressJson = mapper.writeValueAsString(mapOf("requested" to batchIds.size, "replayed" to 0)),
                    error = null,
                    createdAt = now,
                    updatedAt = now,
                ),
            )
        try {
            val records = reader.read(batchIds)
            val replayed = mutableListOf<String>()
            val affectedDays = mutableMapOf<String, MutableSet<LocalDate>>()
            records.forEach { record ->
                val sent =
                    ProducerRecord<String, ByteArray>(
                        mainTopic,
                        record.key,
                        record.payload,
                    ).apply {
                        headers().add(HEADER_BATCH_ID, record.batchId.toByteArray(Charsets.UTF_8))
                    }
                kafkaTemplate.send(sent).get(sendTimeoutSec, TimeUnit.SECONDS)
                replayed += record.batchId
                runCatching { UUID.fromString(record.batchId) }
                    .getOrNull()
                    ?.let { batches.findByBatchId(it) }
                    ?.let { row -> collectDays(row.userId, row.firstTs, row.lastTs, affectedDays) }
            }
            affectedDays.forEach { (userId, days) ->
                dirtyDays.enqueue(userId, days.sorted(), reason = DirtyDayReason.LATE_DATA)
            }

            val notFound = batchIds.toSet() - replayed.toSet()
            val progress =
                mapper.writeValueAsString(
                    mapOf(
                        "requested" to batchIds.size,
                        "replayed" to replayed.size,
                        "notFound" to notFound.size,
                        "affectedDays" to affectedDays.values.sumOf { it.size },
                    ),
                )
            jobs.updateStatus(job.jobId, JobStatus.DONE)
            jobs.updateProgress(job.jobId, progress)
            writeAudit(actor, AuditActions.DLQ_REPLAY, job.jobId, progress)
            return ReprocessResponse(job.jobId, JobStatus.DONE.name, replayed, notFound.toList())
        } catch (ex: Exception) {
            jobs.updateStatus(job.jobId, JobStatus.FAILED, ex.message?.take(MAX_ERROR_CHARS))
            throw ex
        }
    }

    /** 批覆盖的 UTC 日（含首尾），上限 31 天防止坏批把重算队列刷爆。 */
    private fun collectDays(
        userId: String,
        firstTs: Instant,
        lastTs: Instant,
        into: MutableMap<String, MutableSet<LocalDate>>,
    ) {
        val first = firstTs.atZone(ZoneOffset.UTC).toLocalDate()
        val last = lastTs.atZone(ZoneOffset.UTC).toLocalDate()
        if (last.isBefore(first) || last.toEpochDay() - first.toEpochDay() > MAX_RECALC_DAYS) return
        val days = into.getOrPut(userId) { mutableSetOf() }
        var day = first
        while (!day.isAfter(last)) {
            days += day
            day = day.plusDays(1)
        }
    }

    private fun writeAudit(
        actor: String,
        action: String,
        target: String,
        detail: String,
    ) {
        try {
            audit.append(actor = actor, action = action, target = target, detailJson = detail)
        } catch (ex: Exception) {
            // 审计是旁路，不能让已完成的重处理失败
            org.slf4j.LoggerFactory
                .getLogger(javaClass)
                .error("重处理审计写入失败 action={} target={} cause={}", action, target, ex.message, ex)
        }
    }

    private fun newJobId(): String = "j-${UUID.randomUUID()}"

    private companion object {
        val mapper = jacksonObjectMapper()
        const val HEADER_BATCH_ID = "bId"
        const val MAX_RECALC_DAYS = 31L
        const val MAX_ERROR_CHARS = 500
    }
}
