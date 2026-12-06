package dev.yidafu.flowtrace.sdk.queue

/** InMemoryQueue 契约实例（全目标跑；05 §13 与 SQLDelight 实现跑同一套件）。 */
class InMemoryQueueTest : QueueRepositoryContract() {
    override fun createQueue(): QueueRepository = InMemoryQueue()
}
