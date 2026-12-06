package dev.yidafu.flowtrace.sdk.queue

import app.cash.sqldelight.db.SqlDriver
import app.cash.sqldelight.driver.native.NativeSqliteDriver
import dev.yidafu.flowtrace.sdk.queue.db.FlowtraceQueue
import platform.Foundation.NSFileManager
import platform.Foundation.NSHomeDirectory

/**
 * iOS 队列驱动：native-driver（底层系统 sqlite3，单连接 + 专用协程调度，§10.5）。
 * DB 文件落在沙盒根目录（NSHomeDirectory() 下）；迁移与 Android 共用同一 .sq。
 */
class IosQueueDriverFactory : QueueDriverFactory {
    override fun create(dbName: String): SqlDriver = NativeSqliteDriver(FlowtraceQueue.Schema, dbName)

    override fun fileSizeBytes(dbName: String): Long {
        val fm = NSFileManager.defaultManager
        // native-driver 默认路径为进程当前目录 / 沙盒根，两处都查
        val candidates = listOf("${NSHomeDirectory()}/$dbName", dbName)
        for (path in candidates) {
            val attrs = fm.attributesOfItemAtPath(path, error = null) ?: continue
            (attrs[platform.Foundation.NSFileSize] as? Long)?.let { return it }
        }
        return 0L
    }
}
