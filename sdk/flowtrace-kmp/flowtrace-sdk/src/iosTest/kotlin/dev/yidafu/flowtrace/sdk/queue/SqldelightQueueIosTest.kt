package dev.yidafu.flowtrace.sdk.queue

import platform.Foundation.NSUUID

/**
 * SQLDelight native-driver 契约实例（05 §13「与 InMemoryQueue 跑同一套件」）：
 * 每个实例独立临时库文件（唯一名防跨测试污染），跑 commonTest 的全部契约用例。
 */
class SqldelightQueueIosTest : QueueRepositoryContract() {
    override fun createQueue(): QueueRepository =
        SqldelightQueueRepository(
            driverFactory = IosQueueDriverFactory(),
            dbName = "test-${NSUUID().UUIDString}.db",
        )
}
