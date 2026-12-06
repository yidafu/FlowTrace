package dev.yidafu.flowtrace.sdk

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.launch

/**
 * SDK 事件（§2.1 union + §2.4 桥面事件列表的合集；桥面 7 类全部在 commonMain 定义，
 * RN 壳 P3 时按桥面约定转发，token-request 为桥内部事件不透出宿主）。
 *
 * 【待评审】§2.1 union 缺 `status` 变体但桥面列表与 on('status') 均含之——以桥面列表为准，
 * Status 载荷就地定义最小集（started/authorization），P3 桥接时再对齐。
 */
sealed interface FlowtraceEvent {
    /** 生命周期/授权状态汇总（桥面事件列表含 status）。 */
    data class Status(
        val started: Boolean,
        val authorization: String,
    ) : FlowtraceEvent

    data class QueueDepth(
        val depth: Int,
        val oldestPendingMs: Long?,
    ) : FlowtraceEvent

    data class Upload(
        val channel: String,
        val ok: Boolean,
        val points: Int,
        val attempts: Int,
        val nextIntervalSec: Int?,
    ) : FlowtraceEvent

    data class Mode(
        val mode: String,
        val reason: String,
    ) : FlowtraceEvent

    data class Geofence(
        val id: String,
        val event: String, // "enter" | "exit"
        val tsMs: Long,
    ) : FlowtraceEvent

    data class Error(
        val code: String,
        val message: String,
        val fatal: Boolean = false,
    ) : FlowtraceEvent

    /** 桥内部事件：KMP 请求 JS tokenProvider（§2.5），不透出宿主。 */
    data class TokenRequest(
        val requestId: String,
    ) : FlowtraceEvent
}

/** 事件枢纽：热流 + 订阅句柄（§2.4；缓冲丢弃策略——JS 挂起期间事件丢弃，数据已落库）。 */
class EventHub {
    private val _events =
        MutableSharedFlow<FlowtraceEvent>(
            extraBufferCapacity = 64,
            onBufferOverflow = kotlinx.coroutines.channels.BufferOverflow.DROP_OLDEST,
        )

    val events: Flow<FlowtraceEvent> = _events

    suspend fun emit(event: FlowtraceEvent) {
        _events.emit(event)
    }

    fun tryEmit(event: FlowtraceEvent): Boolean = _events.tryEmit(event)

    /** 订阅并返回取消句柄（对应 JS on(event): () => void）；[scope] 随调用方生命周期。 */
    fun subscribe(
        scope: CoroutineScope,
        onEvent: (FlowtraceEvent) -> Unit,
    ): AutoCloseable {
        val job =
            scope.launch {
                _events.collect { onEvent(it) }
            }
        return AutoCloseable { job.cancel() }
    }
}
