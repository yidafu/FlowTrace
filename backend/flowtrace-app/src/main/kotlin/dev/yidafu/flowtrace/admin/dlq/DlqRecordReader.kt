package dev.yidafu.flowtrace.admin.dlq

/**
 * DLQ 原消息读取出口（06 §3.7）：按 batchId 集合做有界扫描。
 *
 * 抽成接口是为了让重放服务能在没有 Kafka 的单测里覆盖「命中 / 未命中 / 部分命中」，
 * 生产实现是 [KafkaDlqRecordReader]。
 */
interface DlqRecordReader {
    /** 返回按 batchId 去重的原消息；扫描不到或窗口外的一律不返回。 */
    fun read(batchIds: Collection<String>): List<DlqRecord>
}

/** 一条死信原消息：value 字节原样保留，key 仍是 deviceId。 */
data class DlqRecord(
    val batchId: String,
    val key: String?,
    val payload: ByteArray,
    val errorCode: String?,
)
