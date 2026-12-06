package dev.yidafu.flowtrace.sdk.location

import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlin.math.min
import kotlin.time.Clock

/**
 * 降级链装饰器（05 §8.3）：主引擎初始化失败/持续无定位 → 回退缺省引擎，恢复后切回。
 * 典型组合：华为设备 `huawei → LocationManager`；选装高德的三星设备 `amap → LocationManager`。
 *
 * 活性判定：主引擎 [noFixTimeoutMs] 内无修复 → 切副引擎；副引擎期间周期性用
 * `primary.singleFix()`（一次性调用，廉价）探测主引擎恢复，恢复即切回。
 * 降级/切回状态经 [degraded] 通知宿主（发 error(fatal=false) 事件的职责在 FlowtraceClient）。
 */
class FallbackLocationEngine(
    private val primary: LocationEngine,
    private val secondary: LocationEngine,
    private val noFixTimeoutMs: Long = 15_000,
    private val probeIntervalMs: Long = 10_000,
) : LocationEngine {
    override val id: String = "${primary.id}+fallback(${secondary.id})"

    override val coordSystem: CoordSystem
        get() = primary.coordSystem

    override val capabilities: Set<Capability>
        get() = primary.capabilities

    /** true = 已降级到副引擎；false = 主引擎工作正常。 */
    val degraded = MutableStateFlow(false)

    override fun fixes(profile: SamplingProfile): Flow<LocationFix> =
        channelFlow {
            val clock = Clock.System
            primary.applyProfile(profile)
            degraded.value = false
            var lastFixAtMs = clock.now().toEpochMilliseconds()

            fun fixCollector(): Job =
                launch {
                    primary.fixes(profile).collect {
                        lastFixAtMs = clock.now().toEpochMilliseconds()
                        send(it)
                    }
                }

            var job = fixCollector()
            val watchdog =
                launch {
                    while (isActive) {
                        delay(min(noFixTimeoutMs, probeIntervalMs))
                        val now = clock.now().toEpochMilliseconds()
                        if (!degraded.value && now - lastFixAtMs >= noFixTimeoutMs) {
                            // 主引擎持续无定位 → 回退副引擎
                            degraded.value = true
                            job.cancel()
                            secondary.applyProfile(profile)
                            job = launch { secondary.fixes(profile).collect { send(it) } }
                        } else if (degraded.value) {
                            // 周期探测主引擎：singleFix 恢复即切回
                            val probe =
                                try {
                                    withTimeout(10_000) { primary.singleFix() }
                                } catch (_: Exception) {
                                    null
                                }
                            if (probe != null) {
                                degraded.value = false
                                job.cancel()
                                primary.applyProfile(profile)
                                lastFixAtMs = clock.now().toEpochMilliseconds()
                                job = fixCollector()
                            }
                        }
                    }
                }
            awaitClose {
                watchdog.cancel()
                job.cancel()
            }
        }

    override suspend fun singleFix(): LocationFix? = primary.singleFix() ?: secondary.singleFix()

    override fun applyProfile(profile: SamplingProfile) {
        primary.applyProfile(profile)
        secondary.applyProfile(profile)
    }
}
