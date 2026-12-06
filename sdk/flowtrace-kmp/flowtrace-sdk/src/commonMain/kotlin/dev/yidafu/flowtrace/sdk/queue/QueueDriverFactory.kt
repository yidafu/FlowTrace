package dev.yidafu.flowtrace.sdk.queue

import app.cash.sqldelight.db.SqlDriver

/**
 * 队列驱动工厂（android-driver / native-driver 双驱动，同一 .sq schema，05 §4.1/§10.5）。
 * 平台默认实现见 androidMain / iosMain；iOS 测试用内存库实现（iosTest）。
 */
interface QueueDriverFactory {
    fun create(dbName: String): SqlDriver

    /** 库文件体积（QueueStats.dbBytes；InMemory 返回估算值）。 */
    fun fileSizeBytes(dbName: String): Long
}
