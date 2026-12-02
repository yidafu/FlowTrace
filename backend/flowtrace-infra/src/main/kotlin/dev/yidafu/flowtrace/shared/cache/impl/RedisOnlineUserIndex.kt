package dev.yidafu.flowtrace.shared.cache.impl

import dev.yidafu.flowtrace.shared.cache.OnlineUserEntry
import dev.yidafu.flowtrace.shared.cache.OnlineUserIndex
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.stereotype.Component
import java.time.Clock

/**
 * [OnlineUserIndex] 的 Redis ZSET 实现。
 *
 * 排序与 04 §3 一致：score（服务端写入时刻）降序，同分 member（userId）按 Redis
 * `ZREVRANGEBYSCORE` 的反向字典序——即 **member 字节的 memcmp 序（UTF-8 字节序）**，
 * 不是 Kotlin String 的 UTF-16 码元序（两者在增补平面字符等场景下不同，见 [compareUtf8]）。
 * 分页用 (score, member) keyset 过滤，绝不使用 offset。
 */
@Component
class RedisOnlineUserIndex(
    private val redis: StringRedisTemplate,
    private val clock: Clock,
) : OnlineUserIndex {
    override fun touch(
        userId: String,
        updatedAtMs: Long,
    ) {
        redis.opsForZSet().add(ZSET_KEY, userId, updatedAtMs.toDouble())
    }

    override fun remove(userId: String) {
        redis.opsForZSet().remove(ZSET_KEY, userId)
    }

    override fun countSince(floorMs: Double): Long = redis.opsForZSet().count(ZSET_KEY, floorMs, clock.millis().toDouble()) ?: 0L

    override fun rangeSince(
        floorMs: Double,
        cursorT: Long,
        cursorU: String?,
        limit: Long,
    ): List<OnlineUserEntry> {
        val upper = minOf(clock.millis().toDouble(), cursorT.toDouble())
        val result = ArrayList<OnlineUserEntry>()
        var offset = 0L
        while (result.size.toLong() < limit) {
            val batchSize = minOf(limit - result.size, MAX_BATCH)
            val batch =
                redis
                    .opsForZSet()
                    .reverseRangeByScoreWithScores(ZSET_KEY, floorMs, upper, offset, batchSize)
                    ?.toList()
            if (batch.isNullOrEmpty()) break
            for (tuple in batch) {
                val userId = tuple.value ?: continue
                val score = tuple.score?.toLong() ?: continue
                // 同分且字节序 ≥ 游标用户的条目已在前一页出现过，跳过（比较必须与 Redis 同分排序同源）
                if (cursorU != null && score == cursorT && compareUtf8(userId, cursorU) >= 0) continue
                result += OnlineUserEntry(userId, score)
                if (result.size.toLong() >= limit) break
            }
            offset += batch.size
            if (batch.size.toLong() < batchSize) break
        }
        return result
    }

    override fun purgeBefore(cutoffMs: Long): Long =
        redis.opsForZSet().removeRangeByScore(ZSET_KEY, Double.NEGATIVE_INFINITY, cutoffMs.toDouble()) ?: 0L

    companion object {
        private const val ZSET_KEY = "online:users"

        /**
         * 单次 `ZREVRANGEBYSCORE` 的批量上限。合法 `limit` 上限是 1000，翻页要取 `limit+1` 条判断
         * hasMore——MAX_BATCH 必须能覆盖 1001，否则 `limit=1000` 必然多轮循环，offset 在并发
         * ZADD/清理下会相对当前排名漂移（单页重复或跳跃）。提到 1001 让循环实际永远单轮完成。
         */
        private const val MAX_BATCH = 1001L

        /** Redis 同分 member 排序是字节 memcmp 序；String.compareTo 是 UTF-16 码元序，两者对增补平面字符不同。 */
        private fun compareUtf8(
            a: String,
            b: String,
        ): Int = java.util.Arrays.compareUnsigned(a.toByteArray(Charsets.UTF_8), b.toByteArray(Charsets.UTF_8))
    }
}
