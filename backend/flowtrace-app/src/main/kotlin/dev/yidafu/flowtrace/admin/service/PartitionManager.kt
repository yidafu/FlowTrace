package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.shared.persistence.config.PartitionedSchema
import dev.yidafu.flowtrace.shared.persistence.repository.AuditActions
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import org.jetbrains.exposed.v1.jdbc.transactions.TransactionManager
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.slf4j.LoggerFactory
import org.springframework.boot.context.event.ApplicationReadyEvent
import org.springframework.context.event.EventListener
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.time.LocalDate

/**
 * 分区调度（03 §7）：启动时 + 每天 00:05 预建未来分区。
 *
 * 多实例用 PG advisory lock 互斥：拿不到锁的实例直接跳过，避免同一个
 * `CREATE TABLE IF NOT EXISTS` 在多个连接上并发执行。
 * 当前**不 DROP 过期分区**——03 §7 要求先归档并校验行数/manifest，
 * 而归档作业（对象存储 Parquet）尚未实现；提前 drop 会丢数据。
 */
@Component
class PartitionManager(
    private val audit: AuditLogRepository,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    /** 每日定时：cron 由配置注入，测试环境可通过 `flowtrace.admin.partition-cron` 改。 */
    @Scheduled(cron = "\${flowtrace.admin.partition-cron:0 5 0 * * *}")
    fun scheduled() = run()

    /** 启动补建：应用刚升级/新实例首次启动时不能等第二天 00:05。 */
    @EventListener(ApplicationReadyEvent::class)
    fun onReady() = run()

    fun run(today: LocalDate = LocalDate.now()) {
        val executed =
            try {
                transaction {
                    val acquired =
                        TransactionManager
                            .current()
                            .exec("SELECT pg_try_advisory_lock($LOCK_ID)") { rs -> rs.next() && rs.getBoolean(1) } == true
                    if (!acquired) {
                        log.info("分区预建由其他实例执行，本实例跳过 date={}", today)
                        false
                    } else {
                        try {
                            PartitionedSchema.createAll(today)
                            true
                        } finally {
                            TransactionManager.current().exec("SELECT pg_advisory_unlock($LOCK_ID)")
                        }
                    }
                }
            } catch (ex: Exception) {
                log.error("分区预建失败 date={} cause={}", today, ex.message, ex)
                return
            }
        if (!executed) return
        try {
            audit.append(
                actor = "system:partition-manager",
                action = AuditActions.PARTITION_CREATE,
                target = today.toString(),
                detailJson = mapper.writeValueAsString(mapOf("date" to today.toString())),
            )
        } catch (ex: Exception) {
            log.error("分区预建审计写入失败 date={} cause={}", today, ex.message, ex)
        }
    }

    private companion object {
        /** 固定整数锁 ID：同集群所有实例必须一致（hash 冲突概率可忽略）。 */
        const val LOCK_ID = 8_120_260_911L
        val mapper = jacksonObjectMapper()
    }
}
