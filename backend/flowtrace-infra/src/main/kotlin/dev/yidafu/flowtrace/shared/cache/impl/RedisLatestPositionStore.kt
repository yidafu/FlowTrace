package dev.yidafu.flowtrace.shared.cache.impl

import dev.yidafu.flowtrace.shared.cache.LatestPosition
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import org.springframework.data.redis.core.RedisCallback
import org.springframework.data.redis.core.ScanOptions
import org.springframework.data.redis.core.StringRedisTemplate
import org.springframework.data.redis.core.script.DefaultRedisScript
import org.springframework.stereotype.Component

/**
 * [LatestPositionStore] 的 Redis 实现：HASH + Lua 原子写（03 §8、06 §1.5/§4）。
 *
 * `writeIfNewer` 把「比较 ts → 写用户/设备 HASH → 刷新 TTL → ZADD 在线索引」打包成一次 Lua：
 * 补传的旧批不会回退位置，也不会把用户重新标为在线；中途崩溃不会出现位置已写、索引未写的中间态。
 */
@Component
class RedisLatestPositionStore(
    private val redis: StringRedisTemplate,
) : LatestPositionStore {
    override fun writeIfNewer(
        position: LatestPosition,
        ttlSec: Long,
    ): Boolean {
        val updated =
            redis.execute(
                WRITE_IF_NEWER,
                listOf(userKey(position.userId), deviceKey(position.deviceId), ONLINE_INDEX_KEY),
                position.tsMs.toString(),
                position.latQ.toString(),
                position.lngQ.toString(),
                position.deviceId,
                position.accuracyCm.toString(),
                position.speedMps?.toString().orEmpty(),
                position.bearingDeg?.toString().orEmpty(),
                position.updatedAtMs.toString(),
                ttlSec.toString(),
                position.userId,
            )
        return updated == 1L
    }

    override fun find(userId: String): LatestPosition? =
        redis
            .opsForHash<String, String>()
            .entries(userKey(userId))
            ?.takeIf { it.isNotEmpty() }
            ?.toPosition(userId)

    override fun findAll(userIds: Collection<String>): Map<String, LatestPosition> {
        val ids = userIds.toList()
        if (ids.isEmpty()) return emptyMap()
        val serializer = redis.stringSerializer
        // HMGET 逐键 pipeline：limit ≤1000 时避免 N 次往返，又不引入额外存储结构。
        val raw =
            redis.executePipelined(
                RedisCallback<Any?> { connection ->
                    ids.forEach { id -> connection.hashCommands().hGetAll(serializer.serialize(userKey(id))) }
                    null
                },
            )
        val result = LinkedHashMap<String, LatestPosition>()
        raw.forEachIndexed { index, item ->
            if (item !is Map<*, *>) return@forEachIndexed
            // executePipelined 的结果已经过模板反序列化（RedisTemplate#deserializeMixedResults 4.1.2:1189）：
            // StringRedisTemplate 下非空 Map 已是 Map<String, String>，直接按文本取；
            // asByteArray 只用于兜底「空 Map 原样返回之外仍出现裸字节」的防御路径。
            val fields =
                item.entries.associate { (key, value) ->
                    key.asText() to value.asText()
                }
            fields.toPosition(ids[index])?.let { result[ids[index]] = it }
        }
        return result
    }

    /** pipeline 结果项统一转文本：模板已转成 String 时原样，兜底未转换的裸 byte[]。 */
    private fun Any?.asText(): String =
        when (this) {
            is ByteArray -> String(this, Charsets.UTF_8)
            else -> this.toString()
        }

    override fun deleteUser(userId: String) {
        val hash = redis.opsForHash<String, String>()
        redis
            .scan(
                ScanOptions
                    .scanOptions()
                    .match("${DEVICE_KEY_PREFIX}*")
                    .count(500)
                    .build(),
            ).use { cursor ->
                while (cursor.hasNext()) {
                    val key = cursor.next()
                    if (hash.get(key, "userId") == userId) redis.delete(key)
                }
            }
        redis.delete(userKey(userId))
    }

    private fun Map<String, String>.toPosition(fallbackUserId: String): LatestPosition? =
        try {
            LatestPosition(
                userId = this["userId"] ?: fallbackUserId,
                deviceId = this["deviceId"] ?: return null,
                // 字段名即 03 §8 上表：写侧 Lua（本文件 WRITE_IF_NEWER）与读侧必须同源，扩展时只增不改
                tsMs = this["ts"]?.toLong() ?: return null,
                latQ = this["latQ"]?.toInt() ?: return null,
                lngQ = this["lngQ"]?.toInt() ?: return null,
                accuracyCm = this["accuracyCm"]?.toLong() ?: 0L,
                speedMps = this["speedMps"]?.takeIf { it.isNotBlank() }?.toDoubleOrNull(),
                bearingDeg = this["bearingDeg"]?.takeIf { it.isNotBlank() }?.toDoubleOrNull(),
                updatedAtMs = this["updatedAtMs"]?.toLong() ?: return null,
            )
        } catch (ex: NumberFormatException) {
            null
        }

    companion object {
        private const val USER_KEY_PREFIX = "rt:pos:u:"
        private const val DEVICE_KEY_PREFIX = "rt:pos:d:"
        private const val ONLINE_INDEX_KEY = "online:users"

        private fun userKey(userId: String) = "$USER_KEY_PREFIX$userId"

        private fun deviceKey(deviceId: String) = "$DEVICE_KEY_PREFIX$deviceId"

        /**
         * KEYS[1]=用户 HASH，KEYS[2]=设备 HASH，KEYS[3]=在线 ZSET。
         * ARGV: ts, latQ, lngQ, deviceId, accuracyCm, speedMps, bearingDeg, updatedAtMs, ttlSec, userId。
         * speed/bearing 缺省写空串，读侧转 null（proto 里 0 也是缺省）。
         */
        private val WRITE_IF_NEWER =
            DefaultRedisScript<Long>().apply {
                setScriptText(
                    """
                    local old = redis.call('HGET', KEYS[1], 'ts')
                    if old and tonumber(old) >= tonumber(ARGV[1]) then return 0 end
                    local function write_position(key)
                        redis.call('HSET', key,
                            'ts', ARGV[1], 'latQ', ARGV[2], 'lngQ', ARGV[3],
                            'deviceId', ARGV[4], 'accuracyCm', ARGV[5],
                            'speedMps', ARGV[6], 'bearingDeg', ARGV[7],
                            'updatedAtMs', ARGV[8], 'userId', ARGV[10])
                        redis.call('EXPIRE', key, ARGV[9])
                    end
                    write_position(KEYS[1])
                    write_position(KEYS[2])
                    redis.call('ZADD', KEYS[3], ARGV[8], ARGV[10])
                    return 1
                    """.trimIndent(),
                )
                resultType = Long::class.java
            }
    }
}
