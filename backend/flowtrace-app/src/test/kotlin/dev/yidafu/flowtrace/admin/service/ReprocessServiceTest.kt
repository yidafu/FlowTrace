package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.admin.dlq.DlqRecord
import dev.yidafu.flowtrace.admin.dlq.DlqRecordReader
import dev.yidafu.flowtrace.shared.model.Channel
import dev.yidafu.flowtrace.shared.model.DirtyDayReason
import dev.yidafu.flowtrace.shared.model.JobStatus
import dev.yidafu.flowtrace.shared.model.TraceBatchStatus
import dev.yidafu.flowtrace.shared.persistence.repository.AuditActions
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import dev.yidafu.flowtrace.shared.persistence.repository.DirtyDayRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRow
import dev.yidafu.flowtrace.shared.persistence.repository.TraceBatchRepository
import dev.yidafu.flowtrace.shared.persistence.repository.TraceBatchRow
import org.apache.kafka.clients.producer.ProducerRecord
import org.mockito.Mockito
import org.mockito.Mockito.`when`
import org.mockito.invocation.Invocation
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import java.time.Instant
import java.time.LocalDate
import java.util.UUID
import java.util.concurrent.CompletableFuture
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** 重处理业务：user-day 入队、DLQ 原字节重投、未命中回传、段回补入队。 */
class ReprocessServiceTest {
    private val dirtyDays: DirtyDayRepository = Mockito.mock(DirtyDayRepository::class.java)
    private val jobs: JobRepository =
        Mockito.mock(JobRepository::class.java) { invocation ->
            if (invocation.method.name == "insert") invocation.arguments[0] else Mockito.RETURNS_DEFAULTS.answer(invocation)
        }
    private val audit: AuditLogRepository = Mockito.mock(AuditLogRepository::class.java)
    private val reader: DlqRecordReader = Mockito.mock(DlqRecordReader::class.java)
    private val batches: TraceBatchRepository = Mockito.mock(TraceBatchRepository::class.java)
    private val kafkaTemplate: KafkaTemplate<String, ByteArray> =
        Mockito.mock(KafkaTemplate::class.java) { invocation ->
            if (invocation.method.name == "send") {
                val future = CompletableFuture<SendResult<String, ByteArray>>()
                future.complete(null)
                future
            } else {
                Mockito.RETURNS_DEFAULTS.answer(invocation)
            }
        } as KafkaTemplate<String, ByteArray>

    private val service =
        ReprocessService(dirtyDays, jobs, audit, reader, batches, kafkaTemplate, "trace.batch.v1", 5L)

    private val day = LocalDate.parse("2026-11-21")
    private val batchId = UUID.randomUUID()

    private fun calls(
        mock: Any,
        name: String,
    ): List<Invocation> = Mockito.mockingDetails(mock).invocations.filter { it.method.name == name }

    @Test
    fun `user-day 入队后作业立即完成并写审计`() {
        val result = service.reprocessUserDay("u-1", day, "u-admin")
        assertEquals(JobStatus.DONE.name, result.status)
        assertEquals(0, result.notFoundBatchIds.size)
        assertEquals(listOf(day), calls(dirtyDays, "enqueue").single().arguments[1])
        assertEquals(DirtyDayReason.MANUAL, calls(dirtyDays, "enqueue").single().arguments[2])
        assertEquals(JobStatus.DONE, (calls(jobs, "insert").single().arguments[0] as JobRow).status)
        assertEquals(AuditActions.REPROCESS, calls(audit, "append").single().arguments[1])
    }

    @Test
    fun `dlq 重投原字节并把覆盖日期写入 dirty_day`() {
        val record =
            DlqRecord(
                batchId = batchId.toString(),
                key = "dev-1",
                payload = byteArrayOf(1, 2, 3),
                errorCode = "INVALID_PROTOBUF",
            )
        `when`(reader.read(listOf(batchId.toString()))).thenReturn(listOf(record))
        `when`(batches.findByBatchId(batchId)).thenReturn(
            TraceBatchRow(
                batchId = batchId,
                userId = "u-1",
                deviceId = "dev-1",
                channel = Channel.REALTIME,
                pointCount = 3,
                firstTs = Instant.parse("2026-11-20T23:59:00Z"),
                lastTs = Instant.parse("2026-11-21T00:01:00Z"),
                clientTs = Instant.parse("2026-11-21T00:01:00Z"),
                receivedAt = Instant.parse("2026-11-21T00:01:05Z"),
                sdkVersion = "1.0",
                platform = "android",
                status = TraceBatchStatus.DLQ,
                errorCode = "INVALID_PROTOBUF",
            ),
        )

        val result = service.reprocessDlq(listOf(batchId.toString()), "u-admin")

        assertEquals(listOf(batchId.toString()), result.replayedBatchIds)
        assertTrue(result.notFoundBatchIds.isEmpty())
        @Suppress("UNCHECKED_CAST")
        val sent = calls(kafkaTemplate, "send").single().arguments[0] as ProducerRecord<String, ByteArray>
        assertEquals("trace.batch.v1", sent.topic())
        assertEquals("dev-1", sent.key())
        assertTrue(sent.value().contentEquals(byteArrayOf(1, 2, 3)))
        val enqueue = calls(dirtyDays, "enqueue").single()
        assertEquals("u-1", enqueue.arguments[0])
        assertEquals(listOf(LocalDate.parse("2026-11-20"), LocalDate.parse("2026-11-21")), enqueue.arguments[1])
        assertEquals(DirtyDayReason.LATE_DATA, enqueue.arguments[2])
        assertEquals(AuditActions.DLQ_REPLAY, calls(audit, "append").single().arguments[1])
    }

    @Test
    fun `扫描未命中的 batchId 原样回传且作业标记完成`() {
        val missing = UUID.randomUUID().toString()
        `when`(reader.read(listOf(missing))).thenReturn(emptyList())
        val result = service.reprocessDlq(listOf(missing), "u-admin")
        assertEquals(listOf(missing), result.notFoundBatchIds)
        assertEquals(JobStatus.DONE, calls(jobs, "updateStatus").single().arguments[1])
        assertTrue(calls(kafkaTemplate, "send").isEmpty())
        assertTrue(calls(dirtyDays, "enqueue").isEmpty())
    }
}
