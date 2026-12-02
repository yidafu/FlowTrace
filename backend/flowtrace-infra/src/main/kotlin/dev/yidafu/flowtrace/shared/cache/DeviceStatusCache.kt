package dev.yidafu.flowtrace.shared.cache

/**
 * 设备状态缓存的失效契约（06 §6）。
 *
 * admin 改状态后必须让 ingest 的状态检查立即看到新值：
 * 同进程直接失效本缓存；多实例部署的跨实例失效留给 `cfg:devver:{deviceId}`
 * 版本号机制（ingest 每批一次 Redis GET 的开销当前不接受，见 2026-11-20 决策）。
 * 接口放在 infra，避免 admin 直接引用 ingest 的实现类（AGENTS.md 包边界）。
 */
interface DeviceStatusCache {
    /** 失效本进程内该设备的状态缓存；不存在时静默。 */
    fun invalidate(deviceId: String)
}
