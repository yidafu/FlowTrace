package dev.yidafu.flowtrace.sdk.transport

/**
 * 鉴权 token 网关（05 §2.5）：RN 模块桥接实现（缓存有效直接用；否则发 token-request 桥事件，
 * JS tokenProvider 取回后经 resolveToken 恢复 suspendCancellableCoroutine）。
 *
 * 边界：JS 挂起（iOS 后台）退化为缓存 token；15s 超时按上报失败进退避；
 * 401 且无 JS 可响应 → 该批进退避等前台。原生 App 直连（§12）可直接实现本接口。
 */
interface AuthTokenGateway {
    /**
     * 取 Bearer token。[forceRefresh] 为 true 时绕过缓存（401 后重试一次的场景）。
     * 实现方应在 15s 内返回或抛异常（超时按上报失败进退避）。
     */
    suspend fun token(forceRefresh: Boolean = false): String
}

/** 固定 token 实现（联调/测试）。 */
class FixedTokenGateway(
    private val token: String,
) : AuthTokenGateway {
    override suspend fun token(forceRefresh: Boolean): String = token
}
