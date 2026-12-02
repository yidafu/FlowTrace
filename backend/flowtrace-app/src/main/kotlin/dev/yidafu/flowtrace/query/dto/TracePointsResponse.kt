package dev.yidafu.flowtrace.query.dto

/**
 * 轨迹点查询响应的公共契约：`format=geojson` 与 `format=compact` 的载体不同，
 * 但共用 `userId/start/end/...` 分页字段。统一信封中作为 `data` 的静态类型，
 * 避免控制器退回 `Any`（Jackson 按运行时具体类型序列化）。
 */
sealed interface TracePointsResponse
