package dev.yidafu.flowtrace.realtime.dto

/**
 * 在线清单 keyset 游标：`(t=lastSeenMs, u=userId)`，与 Redis 有序集合
 * 「score 降序 + 同分 member 降序」的排序一致（04 §3）。
 *
 * 首屏 [u] 为 null，表示不限定同分成员；后续页由服务端从最后一项生成。
 * 字段刻意短，游标是 base64url 不透明串，不属于对外契约。
 */
data class RealtimeOnlineUserCursor(
    val t: Long,
    val u: String? = null,
)
