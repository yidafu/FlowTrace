package dev.yidafu.flowtrace.realtime.config

import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.stereotype.Component

/**
 * 查询侧时间窗口（`flowtrace.query.*`）——键名由 04 §3 / 07 §3 约定，
 * 故不迁到 `flowtrace.realtime.*`。两个阈值相互独立：
 * - [onlineWindowMs]：在线清单窗口，必须大于端侧静止降频间隔 5min；
 * - [locationStaleMs]：`/location` 的 stale 判定阈值，过期仍返回 200 + stale=true。
 */
@Component
@ConfigurationProperties(prefix = "flowtrace.query")
class RealtimeQueryProperties {
    var onlineWindowMs: Long = 600_000L
    var locationStaleMs: Long = 300_000L
}
