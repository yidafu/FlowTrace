package dev.yidafu.flowtrace.sdk.system

import kotlinx.coroutines.CoroutineDispatcher

/**
 * 阻塞 IO 调度器（SQLDelight 同步驱动用）。
 *
 * android/jvm = Dispatchers.IO；K/N 无独立 IO 池（Dispatchers.IO 为 internal），actual 用
 * Dispatchers.Default——K/N 上 sqlite 阻塞调度走 Default 池是惯例（AGENTS 的「禁 Default 阻塞」
 * 约束针对 JVM 后端，K/N 侧无 IO 选项，语义等价地收敛到唯一线程池）。
 */
expect val ioDispatcher: CoroutineDispatcher
