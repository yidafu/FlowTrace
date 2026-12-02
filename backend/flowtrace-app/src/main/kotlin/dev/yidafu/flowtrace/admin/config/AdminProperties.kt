package dev.yidafu.flowtrace.admin.config

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.stereotype.Component

/** 管理域配置（`flowtrace.admin.*`，07 §3）。 */
@Component
@ConfigurationProperties(prefix = "flowtrace.admin")
class AdminProperties {
    /** 分区预建天数（含今天），03 §7 默认今天起未来 3 天。 */
    var partitionPrecreateDays: Int = 3

    /** DLQ 扫描窗口：只扫最近这段时间的死信，避免每次重放都从头扫 7 天 retention。 */
    var dlqScanWindowMs: Long = 86_400_000L

    /** 单次 DLQ 扫描的记录上限，框住一次管理操作的耗时与内存。 */
    var dlqScanMaxRecords: Int = 100_000

    /** DLQ 读取组：不提交位点，每次扫描都按时间重新定位，组名只用于标识客户端。 */
    var dlqConsumerGroup: String = "flowtrace-admin-dlq"

    /** 单次 Kafka poll 超时（毫秒）。 */
    var dlqPollTimeoutMs: Long = 1_000L

    /** 删除作业单次迭代覆盖的天数（每个自然日一个分区范围，独立事务）。 */
    var deleteDaysPerBatch: Int = 1

    /** 删除墓碑 TTL（毫秒，03 §10）。 */
    var tombstoneTtlMs: Long = 86_400_000L

    /**
     * 未指定时间范围时向回删除的天数（默认与归档保留 365 天对齐）。
     * Parquet 冷数据尚未接入归档作业，跨过该窗口的历史数据暂不清除。
     */
    var deleteDefaultRangeDays: Int = 365
}
