package dev.yidafu.flowtrace.shared.model

/** 管理作业类型（04 §4）：删除轨迹、重处理、归档。归档作业当前未实现。 */
enum class JobType {
    USER_TRACES_DELETE,
    REPROCESS,
    ARCHIVE_RUN,
    ;

    companion object {
        fun from(value: String): JobType =
            entries.firstOrNull { it.name == value }
                ?: throw IllegalArgumentException("未知作业类型: $value")
    }
}
