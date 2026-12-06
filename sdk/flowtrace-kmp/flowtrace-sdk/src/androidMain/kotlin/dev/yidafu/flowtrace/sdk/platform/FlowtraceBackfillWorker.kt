package dev.yidafu.flowtrace.sdk.platform

import android.content.Context
import androidx.work.Constraints
import androidx.work.CoroutineWorker
import androidx.work.ExistingPeriodicWorkPolicy
import androidx.work.NetworkType
import androidx.work.PeriodicWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import dev.yidafu.flowtrace.sdk.FlowtraceClient
import java.util.concurrent.TimeUnit

/** 跨平台组件的进程内句柄（FGS/Worker 直调，不经 headless JS，§5.3）。 */
object FlowtraceClientHolder {
    @Volatile var client: FlowtraceClient? = null
}

/**
 * 补传 Worker（05 §5.3 路径 B）：约束 WiFi（UNMETERED）+ 充电，周期 ≥15min，
 * 进程内直调 `runBackfillRound()`。
 */
class FlowtraceBackfillWorker(
    context: Context,
    params: WorkerParameters,
) : CoroutineWorker(context, params) {
    override suspend fun doWork(): Result {
        val client = FlowtraceClientHolder.client ?: return Result.success()
        return try {
            client.runBackfillRound()
            Result.success()
        } catch (_: Exception) {
            Result.retry()
        }
    }

    companion object {
        private const val WORK_NAME = "flowtrace-backfill"

        fun schedule(context: Context) {
            val request =
                PeriodicWorkRequestBuilder<FlowtraceBackfillWorker>(15, TimeUnit.MINUTES)
                    .setConstraints(
                        Constraints
                            .Builder()
                            .setRequiredNetworkType(NetworkType.UNMETERED)
                            .setRequiresCharging(true)
                            .build(),
                    ).build()
            WorkManager
                .getInstance(context)
                .enqueueUniquePeriodicWork(WORK_NAME, ExistingPeriodicWorkPolicy.KEEP, request)
        }
    }
}
