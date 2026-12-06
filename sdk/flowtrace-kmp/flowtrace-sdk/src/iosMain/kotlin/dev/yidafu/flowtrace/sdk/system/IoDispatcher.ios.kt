package dev.yidafu.flowtrace.sdk.system

import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers

/** K/N 无独立 IO 池：sqlite 阻塞调度收敛到 Default（见 [ioDispatcher] KDoc）。 */
actual val ioDispatcher: CoroutineDispatcher = Dispatchers.Default
