package dev.yidafu.flowtrace.admin.dlq

import dev.yidafu.flowtrace.admin.config.AdminProperties
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.header.Header
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.time.Duration

/**
 * 从 `trace.batch.dlq.v1` 有界扫描原消息（06 §3.7）。
 *
 * 为什么不用消费组订阅：DLQ 无常驻消费者，重放只关心指定 batchId，位点必须每次从
 * `now - dlqScanWindowMs` 重新定位；用 `assign + seek` 绕开消费组位点与 rebalance。
 * 扫描上限 [AdminProperties.dlqScanMaxRecords] 框住一次管理操作的耗时与内存，
 * 未命中的 batchId 由调用方报给运维。
 */
@Component
class KafkaDlqRecordReader(
    @Value("\${spring.kafka.bootstrap-servers:localhost:9092}") private val bootstrapServers: String,
    @Value("\${flowtrace.processor.dlq-topic:trace.batch.dlq.v1}") private val topic: String,
    private val properties: AdminProperties,
) : DlqRecordReader {
    override fun read(batchIds: Collection<String>): List<DlqRecord> {
        val targets = batchIds.toSet()
        if (targets.isEmpty()) return emptyList()
        val consumer = KafkaConsumer<String, ByteArray>(consumerProperties())
        try {
            val partitions =
                consumer
                    .partitionsFor(topic)
                    .orEmpty()
                    .map { TopicPartition(topic, it.partition()) }
            if (partitions.isEmpty()) return emptyList()
            consumer.assign(partitions)

            val fromMs = System.currentTimeMillis() - properties.dlqScanWindowMs
            val offsets = consumer.offsetsForTimes(partitions.associateWith { fromMs })
            offsets.forEach { (partition, offset) ->
                if (offset == null) consumer.seekToBeginning(listOf(partition)) else consumer.seek(partition, offset.offset())
            }

            val found = LinkedHashMap<String, DlqRecord>()
            var scanned = 0
            while (found.size < targets.size && scanned < properties.dlqScanMaxRecords) {
                val records = consumer.poll(Duration.ofMillis(properties.dlqPollTimeoutMs))
                if (records.isEmpty()) break
                for (record in records) {
                    scanned++
                    val batchId = record.headers().lastHeader(HEADER_BATCH_ID)?.let(::stringOf) ?: continue
                    if (batchId in targets && batchId !in found) {
                        found[batchId] =
                            DlqRecord(
                                batchId = batchId,
                                key = record.key(),
                                payload = record.value(),
                                errorCode = record.headers().lastHeader(HEADER_ERROR_CODE)?.let(::stringOf),
                            )
                    }
                    if (scanned >= properties.dlqScanMaxRecords) break
                }
            }
            return found.values.toList()
        } finally {
            consumer.close()
        }
    }

    private fun consumerProperties(): Map<String, Any> =
        mapOf(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
            ConsumerConfig.GROUP_ID_CONFIG to properties.dlqConsumerGroup,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG to ByteArrayDeserializer::class.java,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
            ConsumerConfig.MAX_POLL_RECORDS_CONFIG to 500,
        )

    private fun stringOf(header: Header): String = String(header.value(), Charsets.UTF_8)

    private companion object {
        const val HEADER_BATCH_ID = "bId"
        const val HEADER_ERROR_CODE = "error.code"
    }
}
