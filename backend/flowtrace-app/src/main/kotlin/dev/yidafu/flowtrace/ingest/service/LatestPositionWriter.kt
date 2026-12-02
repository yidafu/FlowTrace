package dev.yidafu.flowtrace.ingest.service

import dev.yidafu.flowtrace.ingest.config.UploadAsyncConfig
import dev.yidafu.flowtrace.ingest.config.UploadProperties
import dev.yidafu.flowtrace.ingest.metrics.UploadMetrics
import dev.yidafu.flowtrace.shared.cache.LatestPosition
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import dev.yidafu.flowtrace.shared.cache.TombstoneStore
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.stereotype.Component

/**
 * 实时位置投影的异步写入（06 §4，D20）：**ingest 侧旁路写 Redis，取代原 `realtime-group` 消费组
 * （该消费组已删除）**。
 *
 * 为什么从「消费 Kafka」改成「接入处直接投影」：
 * - 消费组是「按 offset 顺序追」的语义，topic 一有积压（processor 落后时必然有），位置就**按积压时长整体滞后**；
 *   而这条链路每批只留 `ts` 最大的点，中间批写了也会被下一批覆盖——顺序追一堆终将被覆盖的旧数据是纯浪费；
 * - 位置是上报批的**函数**，接入处本来就有全部入参（解码后的点列 + receivedTsMs），不必绕一圈 Kafka 再读回来；
 * - 端到端从「消息滞留 + poll + 消费」压到「入队 + 一次 RTT」，且与 processor 的积压彻底解耦。
 *
 * 模型照抄 [TraceBatchWriter]（已验证过的旁路写入形态）：**有界 Channel + 专用线程上的消费者协程**——
 * - [submit] 只做 `trySend`，**不在请求线程上等 Redis**；队列满或正在停机时返回 `false`，
 *   丢弃并计入 `ft_position_writes_total{result="dropped"}`（位置是派生数据，设备下一次上报就自愈）；
 * - Redis 异常只记 WARN + `result="failed"`，**绝不向调用方抛出**：位置写失败不能让一次已经
 *   落进 Kafka 的上报变成 5xx，否则端侧退避重试会把一次 Redis 抖动放大成流量风暴；
 * - 消费者数见 [UploadAsyncConfig.POSITION_PARALLELISM]（2 条 ≈ 6k 条/s，接管 ingest 峰值 2.9k 批/s）。
 *
 * **为什么不在这里做 pipeline 合批**：单条是 `HGET + HSET×2 + EXPIRE×2 + ZADD` 的 Lua（服务端 ~25µs），
 * 加一次 RTT 约 0.3ms，2 条消费者就能吃掉当前峰值的 2 倍。合批（pipeline / 批量 Lua）能把上限再抬
 * 5–10 倍，但会把「脚本缓存失效（Redis 重启后 NOSCRIPT）」「整批原子性阻塞」这些新失败模式引进来——
 * 等实测 batch 速率逼近 5k/s 再加，届时只改本类的 drain 循环，不动控制器与契约（09 §7 的口径）。
 *
 * 停机（[@PreDestroy]）：先 `close()` 不收新位置，再等最多 [UploadAsyncConfig.DRAIN_TIMEOUT_MS] 把存量写完。
 */
@Component
class LatestPositionWriter(
    private val positions: LatestPositionStore,
    private val tombstone: TombstoneStore,
    private val props: UploadProperties,
    private val metrics: UploadMetrics,
    @Qualifier(UploadAsyncConfig.POSITION_DISPATCHER) dispatcher: CoroutineDispatcher,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    /** 有界队列：满即 `trySend` 失败，丢弃并计数（不阻塞、不反压受理）。 */
    private val queue = Channel<LatestPosition>(capacity = UploadAsyncConfig.POSITION_QUEUE_CAPACITY)

    private val scope = CoroutineScope(SupervisorJob() + dispatcher + CoroutineName("latest-position-writer"))

    /** 消费者协程：个数与专用线程数一致；单个消费者意外退出不影响其余（[persist] 已吞掉所有非取消异常）。 */
    private val consumers: List<Job> = List(UploadAsyncConfig.POSITION_PARALLELISM) { scope.launch { drainQueue() } }

    /**
     * 投递一次位置更新，返回是否**入队成功**。
     *
     * 返回 `false` 表示队列已满或已停机，本次更新被丢弃（已计入 `result="dropped"`）；
     * 返回 `true` 只代表入队，是否真的刷新了 Redis 看 `result="updated|skipped"` 的计数。
     */
    fun submit(position: LatestPosition): Boolean {
        val accepted = queue.trySend(position).isSuccess
        if (!accepted) metrics.positionWrite(RESULT_DROPPED)
        return accepted
    }

    /** 消费者主循环：Channel 关闭且排空后 `for-in` 自然结束。 */
    private suspend fun drainQueue() {
        for (position in queue) {
            persist(position)
        }
    }

    /**
     * 写一次位置。`writeIfNewer` 内部是「比较 ts → 写用户/设备 HASH → 刷 TTL → ZADD 在线索引」的 Lua，
     * 乱序到达的补传旧批会返回 `false`（`skipped`），不会回退最新位置。
     *
     * 墓碑检查在**消费侧**（而不是 submit 的请求线程上）：删除作业先立墓碑再删数据，
     * 执行期间与 DONE 后 TTL 内到达的位置更新必须在此丢弃（03 §10「墓碑拦住在途数据」），
     * 否则已删除用户的坐标会在 `positions.deleteUser` 之后复活进 Redis 与在线索引。
     * 检查本身是一次 Redis EXISTS（消费线程承担，不给上报受理路径加 RTT）。
     */
    private fun persist(position: LatestPosition) {
        if (tombstone.has(position.userId)) {
            metrics.positionWrite(RESULT_TOMBSTONED)
            log.debug(
                "用户已被删除（墓碑命中），丢弃位置投影 deviceId={} tsMs={}",
                position.deviceId,
                position.tsMs,
            )
            return
        }
        try {
            val written = positions.writeIfNewer(position, props.positionTtlDays * SECONDS_PER_DAY)
            metrics.positionWrite(if (written) RESULT_UPDATED else RESULT_SKIPPED)
            log.debug(
                "实时位置写入完成 deviceId={} userId={} tsMs={} updated={}",
                position.deviceId,
                position.userId,
                position.tsMs,
                written,
            )
        } catch (ex: CancellationException) {
            // 停机取消：必须原样抛出，否则取消会被当成普通异常吞掉、消费者无法退出
            throw ex
        } catch (ex: Throwable) {
            // Redis 抖动只丢这一次更新：位置是派生数据，设备下一次上报会重新投影（不出坐标，07 §5）
            metrics.positionWrite(RESULT_FAILED)
            log.warn(
                "实时位置写入失败（丢弃本条，等下一次上报自愈） deviceId={} tsMs={} cause={}",
                position.deviceId,
                position.tsMs,
                ex.message,
            )
        }
    }

    /** 停机排空：关闭队列 → 等存量写完（上限 [UploadAsyncConfig.DRAIN_TIMEOUT_MS]）→ 取消协程作用域。 */
    @PreDestroy
    fun drain() {
        queue.close()
        val drained =
            runBlocking {
                withTimeoutOrNull(UploadAsyncConfig.DRAIN_TIMEOUT_MS) {
                    consumers.joinAll()
                    true
                }
            }
        if (drained != true) {
            log.warn(
                "实时位置队列未在 {}ms 内排空，剩余更新丢弃（设备下一次上报会重新投影）",
                UploadAsyncConfig.DRAIN_TIMEOUT_MS,
            )
        }
        scope.cancel()
    }

    private companion object {
        const val SECONDS_PER_DAY = 86_400L

        /** 与 `ft_position_writes_total{result}` 的标签值同源：调用方不拼字符串。 */
        const val RESULT_UPDATED = "updated"
        const val RESULT_SKIPPED = "skipped"
        const val RESULT_FAILED = "failed"
        const val RESULT_DROPPED = "dropped"

        /** 用户已删除（墓碑命中）：有意的丢弃，不算故障（告警只看 failed/dropped）。 */
        const val RESULT_TOMBSTONED = "tombstoned"
    }
}
