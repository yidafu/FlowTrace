package dev.yidafu.flowtrace.shared.cache

/** 在线用户索引契约（`online:users` ZSET：member=userId，score=服务端写入时刻）。 */
interface OnlineUserIndex {
    fun touch(
        userId: String,
        updatedAtMs: Long,
    )

    fun remove(userId: String)

    fun countSince(floorMs: Double): Long

    /**
     * keyset 分页：按 score 降序、同分 member 降序，取 `(score, member) < (cursorT, cursorU)` 之后的一页。
     * [cursorU] 为 null 表示首屏（只受 score 上界约束）。不得把游标当 offset 用。
     */
    fun rangeSince(
        floorMs: Double,
        cursorT: Long,
        cursorU: String?,
        limit: Long,
    ): List<OnlineUserEntry>

    /** 删除 score ≤ [cutoffMs] 的陈旧成员，返回删除数。 */
    fun purgeBefore(cutoffMs: Long): Long
}
