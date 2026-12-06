package dev.yidafu.flowtrace.sdk.platform

import dev.yidafu.flowtrace.sdk.FlowtraceEvent
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import platform.BackgroundTasks.BGAppRefreshTaskRequest
import platform.BackgroundTasks.BGProcessingTaskRequest
import platform.BackgroundTasks.BGTask
import platform.BackgroundTasks.BGTaskScheduler
import platform.Foundation.NSDate

/**
 * iOS 后台调度（05 §10.6）：BGAppRefreshTask（机会性实时补投 + INBOX 回放）与
 * BGProcessingTask（WiFi+充电约束的补传，每任务 ≤2 批）。
 *
 * 注册时序硬约束：launch handler 必须在宿主 didFinishLaunching 返回前注册 →
 * `registerTasks()` 由宿主 AppDelegate 显式调用（README 集成项）；未注册发 error(fatal=false)。
 */
class FlowtraceBackgroundIos(
    private val scope: CoroutineScope,
    private val runRefreshRound: suspend () -> Unit,
    private val runBackfillRound: suspend (maxBatches: Int) -> Unit,
) {
    private var registered = false

    /**
     * 宿主 AppDelegate didFinishLaunching 内调用；返回 false = 注册失败（后台补传不可用）。
     * [onEvent] 是普通回调（ObjC block 可实现，RN 壳/原生宿主均无需碰 suspend 函数协议）。
     */
    fun registerTasks(onEvent: (FlowtraceEvent) -> Unit): Boolean {
        val scheduler = BGTaskScheduler.sharedScheduler
        val okRefresh =
            scheduler.registerForTaskWithIdentifier(REFRESH_ID, null) { task: BGTask? ->
                handleTask(task) { runRefreshRound() }
            }
        val okBackfill =
            scheduler.registerForTaskWithIdentifier(BACKFILL_ID, null) { task: BGTask? ->
                handleTask(task) { runBackfillRound(2) } // 每任务 ≤2 批（§10.6）
            }
        registered = okRefresh && okBackfill
        if (!registered) {
            scope.launch {
                onEvent(FlowtraceEvent.Error("BGTASK_REGISTER", "BGTask 注册失败，后台补传不可用", fatal = false))
            }
        }
        return registered
    }

    private fun handleTask(
        task: BGTask?,
        body: suspend () -> Unit,
    ) {
        scope.launch {
            try {
                body()
                task?.setTaskCompletedWithSuccess(true)
            } catch (_: Exception) {
                task?.setTaskCompletedWithSuccess(false)
            }
            submitNext()
        }
    }

    /** 提交下次机会性调度（AppRefresh 立即窗口；Processing 约 4h 后）。 */
    fun submitNext() {
        if (!registered) return
        val scheduler = BGTaskScheduler.sharedScheduler
        runCatching { scheduler.submitTaskRequest(BGAppRefreshTaskRequest(identifier = REFRESH_ID), error = null) }
        val backfill = BGProcessingTaskRequest(identifier = BACKFILL_ID)
        backfill.requiresNetworkConnectivity = true
        backfill.requiresExternalPower = true
        backfill.earliestBeginDate = NSDate(timeIntervalSinceReferenceDate = NSDate().timeIntervalSinceReferenceDate + 4 * 3600.0)
        runCatching { scheduler.submitTaskRequest(backfill, error = null) }
    }

    companion object {
        const val REFRESH_ID = "dev.yidafu.flowtrace.refresh"
        const val BACKFILL_ID = "dev.yidafu.flowtrace.backfill"
    }
}
