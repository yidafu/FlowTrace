package dev.yidafu.flowtrace.ingest.config

import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.asCoroutineDispatcher
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.ThreadFactory
import java.util.concurrent.atomic.AtomicInteger

/**
 * 上报侧两条**旁路写入**的协程调度器：批记录落库（`INSERT trace_batch`）与实时位置投影（`HSET rt:pos:*`）。
 *
 * 为什么还要显式定义：协程不是「免线程池」。`Dispatchers.IO` 是全站共享的 64 线程池，
 * 直接 `scope.launch { 同步 JDBC }` 在 PG 抖动时会把 query / admin 的 IO 也一起挤掉。
 * 这里每条旁路各给一条**专用**的固定线程调度器并命名线程，阻塞点（JDBC / Redis RTT）只在这几个线程上排队。
 *
 * 两条旁路**不共用**调度器：PG 抖动时 JDBC 会把线程占满，共用等于让 Redis 写入跟着饿死——
 * 而实时位置恰恰是最不该被数据库抖动牵连的那条链路。
 *
 * 有界性不在线程池，而在两个 writer 的 `Channel(capacity = ...)`：
 * `trySend` 满了立即返回失败、调用方丢弃该条旁路数据，**绝不在请求线程上排队或写库**——旁路数据
 * 不能反压主上报链路（06 §2.2 第 9 步、§4）。
 *
 * 停机不靠 `awaitTermination`：writer 的 `@PreDestroy` 先 `Channel.close()` 排空存量，
 * 再等 [DRAIN_TIMEOUT_MS]，最后关这条调度器（Spring 按依赖顺序先销毁 writer 再销毁本 bean）。
 */
@Configuration
class UploadAsyncConfig {
    /**
     * 批记录落库的专用调度器。bean 名必须与 [WRITER_DISPATCHER] 一致——writer 按名注入，
     * 改名即断链（`@Qualifier` 解析失败会在启动期直接报错，比运行期静默降级好）。
     */
    @Bean(WRITER_DISPATCHER, destroyMethod = "close")
    fun traceBatchWriterDispatcher(): CoroutineDispatcher = traceBatchWriterThreadPool().asCoroutineDispatcher()

    /**
     * 实时位置投影的专用调度器（06 §4）。与批记录落库分开的理由见类注释：
     * 两条旁路的阻塞点不同，混在一条池里会互相拖累；bean 名即契约，改名即断链。
     */
    @Bean(POSITION_DISPATCHER, destroyMethod = "close")
    fun latestPositionWriterDispatcher(): CoroutineDispatcher = latestPositionWriterThreadPool().asCoroutineDispatcher()

    companion object {
        /** 批记录 writer 注入调度器用的 bean 名；改名即断链。 */
        const val WRITER_DISPATCHER = "traceBatchWriterDispatcher"

        /** 实时位置 writer 注入调度器用的 bean 名；改名即断链。 */
        const val POSITION_DISPATCHER = "latestPositionWriterDispatcher"

        /** 有界队列容量：满即丢弃并告警（沿用旧 `ThreadPoolTaskExecutor` 时代的 2048）。 */
        const val QUEUE_CAPACITY = 2048

        /** 并发消费者数 = 专用线程数，避免「4 个线程、100 个协程」的假并发。 */
        const val PARALLELISM = 4

        /**
         * 实时位置的队列容量：4096 条 ≈ 消费端完全停摆时 ~1.4s 的突发（4096 ÷ 峰值 2.9k 批/s；
         * 消费端全速吸收突发时队列根本不积压，注释声称的正是积压场景）。
         * 位置是派生数据，满了就丢——不像台账还需要事后按 batchId 补齐。
         */
        const val POSITION_QUEUE_CAPACITY = 4096

        /**
         * 实时位置的消费者数 = 专用线程数。
         *
         * 单条 `writeIfNewer` 是服务端 ~25µs 的 Lua 加一次 RTT（~0.3ms），2 条线程 ≈ 6k 条/s，
         * 对 ingest 峰值 2.9k 批/s 有 2 倍余量。**Redis 变慢时加线程没有用**（排在 Redis 侧），
         * 只会让队列更快见底——所以这里刻意不跟着 `concurrency` 一起调。
         */
        const val POSITION_PARALLELISM = 2

        /** 停机排空上限：正常重启时把队列里已返回 200 的台账写完。 */
        const val DRAIN_TIMEOUT_MS = 5_000L

        /** 专用线程池：线程名带前缀，堆栈/线程 dump 里能一眼认出是批记录落库。 */
        fun traceBatchWriterThreadPool(): ExecutorService = threadPool("trace-batch-writer-", PARALLELISM)

        /** 专用线程池：线程名带前缀，堆栈/线程 dump 里能一眼认出是实时位置投影。 */
        fun latestPositionWriterThreadPool(): ExecutorService = threadPool("latest-position-writer-", POSITION_PARALLELISM)

        private fun threadPool(
            prefix: String,
            size: Int,
        ): ExecutorService {
            val seq = AtomicInteger()
            val factory =
                ThreadFactory { runnable ->
                    Thread(runnable, "$prefix${seq.incrementAndGet()}").apply { isDaemon = false }
                }
            return Executors.newFixedThreadPool(size, factory)
        }
    }
}
