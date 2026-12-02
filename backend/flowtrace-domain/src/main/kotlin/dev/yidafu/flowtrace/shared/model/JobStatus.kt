package dev.yidafu.flowtrace.shared.model

/**
 * 管理作业状态（04 §4 `GET /v1/jobs/{jobId}`）：
 * QUEUED → RUNNING → DONE / FAILED；FAILED 可原样重跑（删除与重算本身幂等）。
 */
enum class JobStatus {
    QUEUED,
    RUNNING,
    DONE,
    FAILED,
    ;

    val isActive: Boolean
        get() = this == QUEUED || this == RUNNING

    companion object {
        fun from(value: String): JobStatus =
            entries.firstOrNull { it.name == value }
                ?: throw IllegalArgumentException("未知作业状态: $value")
    }
}
