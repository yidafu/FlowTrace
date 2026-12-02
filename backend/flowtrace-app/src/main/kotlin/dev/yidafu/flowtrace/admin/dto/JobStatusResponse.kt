package dev.yidafu.flowtrace.admin.dto

/** 作业状态（04 §4）：progress 是各作业自定义的阶段计数 JSON。 */
data class JobStatusResponse(
    val jobId: String,
    val type: String,
    val status: String,
    val progress: Map<String, Any?>,
    val error: String? = null,
    val createdAtMs: Long,
    val updatedAtMs: Long,
)
