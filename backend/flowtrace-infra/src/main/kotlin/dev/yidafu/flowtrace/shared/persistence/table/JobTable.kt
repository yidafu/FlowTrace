package dev.yidafu.flowtrace.shared.persistence.table

import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.javatime.timestamp

/**
 * `job` 表（06 §6 删除作业 / 04 §4 作业查询，非分区表）。
 *
 * 作业是低频运维对象：主键 job_id 用 UUIDv7 字符串（时间有序，便于按 id 排序）；
 * target 对删除作业是 userId，对重处理是 `userId:day` 或批次集合摘要，
 * actor 是网关注入的操作者 X-User-Id 或 `system:job名`。
 * progress 是 JSON 文本（与 detail/geometry 同样的「文本序列化 + 应用层处理」约定），
 * 存每个作业的断点续跑位置与阶段计数。
 */
object JobTable : Table("job") {
    val jobId = varchar("job_id", 64)
    val type = varchar("type", 32)
    val status = varchar("status", 16)
    val target = varchar("target", 128)
    val actor = varchar("actor", 128)
    val progress = text("progress")
    val error = text("error").nullable()
    val createdAt = timestamp("created_at")
    val updatedAt = timestamp("updated_at")

    override val primaryKey = PrimaryKey(jobId)

    init {
        // 「同 target 的同类作业只允许一个在运行」的幂等查询走这个索引
        index(customIndexName = "job_target_type_status_idx", false, target, type, status)
    }
}
