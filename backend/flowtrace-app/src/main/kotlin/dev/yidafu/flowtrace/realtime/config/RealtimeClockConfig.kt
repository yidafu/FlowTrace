package dev.yidafu.flowtrace.realtime.config

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Clock

/**
 * 全局时钟 Bean：realtime 的 stale 判定、在线窗口、索引清理全走同一时钟，
 * 测试时可注入 `Clock.fixed(...)` 覆盖，避免各处 `now()` 造成边界抖动。
 *
 * 位置写入（含 `updatedAtMs`）已移到 ingest 侧投影（D20），不走这个时钟——那条链路只用
 * `receivedTsMs`，与本包的读侧判定共用同一个时间基准（服务端 wall clock）。
 */
@Configuration
class RealtimeClockConfig {
    @Bean
    fun systemClock(): Clock = Clock.systemUTC()
}
