package dev.yidafu.flowtrace.sdk.queue

import android.content.Context
import app.cash.sqldelight.db.SqlDriver
import app.cash.sqldelight.driver.android.AndroidSqliteDriver
import dev.yidafu.flowtrace.sdk.queue.db.FlowtraceQueue
import java.io.File

/** Android 队列驱动：android-driver（WAL 由 SQLDelight AndroidSqliteDriver 配置）。 */
class AndroidQueueDriverFactory(
    private val context: Context,
) : QueueDriverFactory {
    override fun create(dbName: String): SqlDriver = AndroidSqliteDriver(FlowtraceQueue.Schema, context, dbName)

    override fun fileSizeBytes(dbName: String): Long {
        val db: File = context.getDatabasePath(dbName)
        return if (db.exists()) db.length() else 0L
    }
}
