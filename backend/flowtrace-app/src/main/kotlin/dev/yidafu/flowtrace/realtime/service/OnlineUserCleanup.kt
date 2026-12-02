package dev.yidafu.flowtrace.realtime.service

import dev.yidafu.flowtrace.realtime.config.RealtimeQueryProperties
import dev.yidafu.flowtrace.shared.cache.OnlineUserIndex
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.time.Clock
import java.util.concurrent.TimeUnit

/**
 * 在线索引的按 score 清理（03 §8）：`ZREMRANGEBYSCORE -inf <now-onlineWindowMs>`。
 *
 * 查询侧本来就按窗口下界过滤，清理是为了阻止陈旧 member 无限堆积；
 * 单实例串行即可，删除是幂等的，多实例重复跑无副作用。
 */
@Component
class OnlineUserCleanup(
    private val userIndex: OnlineUserIndex,
    private val props: RealtimeQueryProperties,
    private val clock: Clock,
) {
    @Scheduled(
        fixedDelayString = $$"${flowtrace.realtime.online-cleanup-interval-sec:60}",
        timeUnit = TimeUnit.SECONDS,
    )
    fun purge() {
        userIndex.purgeBefore(clock.millis() - props.onlineWindowMs)
    }
}
