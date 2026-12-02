package dev.yidafu.flowtrace.realtime.service

import dev.yidafu.flowtrace.realtime.config.RealtimeQueryProperties
import dev.yidafu.flowtrace.realtime.dto.OnlineUser
import dev.yidafu.flowtrace.realtime.dto.OnlineUsersResponse
import dev.yidafu.flowtrace.realtime.dto.RealtimeOnlineUserCursor
import dev.yidafu.flowtrace.realtime.dto.toOnlinePosition
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import dev.yidafu.flowtrace.shared.cache.OnlineUserIndex
import dev.yidafu.flowtrace.shared.web.CursorCodec
import org.springframework.stereotype.Service
import java.time.Clock

/**
 * 在线清单查询（04 §3）：索引给 `(userId, lastSeenMs)`，位置按需从 Redis 批量补。
 *
 * 多取一条判断 `hasMore`，`nextCursor` 由最后一条实际返回的 `(lastSeenMs, userId)` 生成；
 * 在线窗口与 `/location` 的 stale 阈值相互独立，不能混用。
 */
@Service
class OnlineUserQueryService(
    private val userIndex: OnlineUserIndex,
    private val positions: LatestPositionStore,
    private val codec: CursorCodec,
    private val props: RealtimeQueryProperties,
    private val clock: Clock,
) {
    fun listOnlineUsers(
        cursor: RealtimeOnlineUserCursor,
        limit: Int,
        includeLocation: Boolean,
    ): OnlineUsersResponse {
        val serverTsMs = clock.millis()
        val floorMs = serverTsMs - props.onlineWindowMs
        val entries = userIndex.rangeSince(floorMs.toDouble(), cursor.t, cursor.u, limit.toLong() + 1)
        val hasMore = entries.size > limit
        val page = entries.take(limit)
        val positionsById =
            if (includeLocation && page.isNotEmpty()) {
                positions.findAll(page.map { it.userId })
            } else {
                emptyMap()
            }
        val users =
            page.map { entry ->
                val position = positionsById[entry.userId]
                OnlineUser(
                    userId = entry.userId,
                    // 位置键过期而索引项仍在时无 deviceId 可读，置空；在线判定只看 lastSeenMs。
                    deviceId = position?.deviceId.orEmpty(),
                    lastSeenMs = entry.lastSeenMs,
                    position = position?.toOnlinePosition(),
                )
            }
        val last = page.lastOrNull()
        return OnlineUsersResponse(
            users = users,
            totalOnline = userIndex.countSince(floorMs.toDouble()),
            onlineWindowMs = props.onlineWindowMs,
            serverTsMs = serverTsMs,
            nextCursor = if (hasMore && last != null) codec.encode(RealtimeOnlineUserCursor(last.lastSeenMs, last.userId)) else null,
            hasMore = hasMore,
        )
    }
}
