package dev.yidafu.flowtrace.shared.cache

/**
 * 最新位置读写契约（06 §1.5 / §4）。实现必须保证：
 * - [writeIfNewer] 原子比较 ts，乱序到达的旧批不得回退最新位置，且位置写入与在线索引
 *   `ZADD online:users` 是同一事务点（Lua），避免两者不一致；
 * - 键遵循 03 §8：`rt:pos:u:{userId}` / `rt:pos:d:{deviceId}`，写入时刷新 TTL；
 * - [deleteUser] 覆盖用户键、该用户的设备键（隐私删除，03 §10）。
 */
interface LatestPositionStore {
    /** 仅当 [position.tsMs] 严格大于现有 ts 时写入；返回是否发生更新。 */
    fun writeIfNewer(
        position: LatestPosition,
        ttlSec: Long,
    ): Boolean

    fun find(userId: String): LatestPosition?

    /** 批量读取（在线清单 `includeLocation=true`），缺失用户不出现在结果中。 */
    fun findAll(userIds: Collection<String>): Map<String, LatestPosition>

    /** 删除用户及关联设备的最新位置；在线索引成员由 [OnlineUserIndex.remove] 负责。 */
    fun deleteUser(userId: String)
}
