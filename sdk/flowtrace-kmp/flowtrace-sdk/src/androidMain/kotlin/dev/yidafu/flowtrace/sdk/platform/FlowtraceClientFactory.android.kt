package dev.yidafu.flowtrace.sdk.platform

import android.content.Context
import dev.yidafu.flowtrace.sdk.FlowtraceClient
import dev.yidafu.flowtrace.sdk.config.FlowtraceConfig
import dev.yidafu.flowtrace.sdk.location.GeofenceSource
import dev.yidafu.flowtrace.sdk.location.LocationEngine
import dev.yidafu.flowtrace.sdk.location.LocationEngineRegistry
import dev.yidafu.flowtrace.sdk.location.LocationManagerEngine
import dev.yidafu.flowtrace.sdk.location.PollingGeofenceSource
import dev.yidafu.flowtrace.sdk.queue.AndroidQueueDriverFactory
import dev.yidafu.flowtrace.sdk.queue.QueueRepository
import dev.yidafu.flowtrace.sdk.queue.SqldelightQueueRepository
import dev.yidafu.flowtrace.sdk.sampling.MotionSource
import dev.yidafu.flowtrace.sdk.sampling.SpeedInferenceMotionSource
import dev.yidafu.flowtrace.sdk.system.AndroidAppLifecycle
import dev.yidafu.flowtrace.sdk.system.AndroidDeviceEnv
import dev.yidafu.flowtrace.sdk.system.AndroidNetworkMonitor
import dev.yidafu.flowtrace.sdk.system.AndroidPermissionMonitor
import dev.yidafu.flowtrace.sdk.system.AndroidPowerMonitor
import dev.yidafu.flowtrace.sdk.system.AuthorizationState
import dev.yidafu.flowtrace.sdk.transport.AuthTokenGateway

/**
 * Android 平台组装（§12 原生直连 / RN 壳 android 模块共同入口）：
 * 引擎解析（§8.3：显式配置 > Registry 自注册 > 缺省 LocationManager）+ 队列驱动 + 系统探针注入。
 */
object FlowtraceClientFactory {
    fun create(
        context: Context,
        config: FlowtraceConfig,
        tokenGateway: AuthTokenGateway,
        engine: LocationEngine? = null,
        geofenceSource: GeofenceSource? = null,
        motionSource: MotionSource? = null,
        queue: QueueRepository? = null,
        dbName: String = "flowtrace.db",
    ): FlowtraceClient {
        val appContext = context.applicationContext
        val resolution =
            engine?.let { LocationEngineRegistry.Resolution(it, error = null) }
                ?: LocationEngineRegistry.resolve(config.locationProvider) { LocationManagerEngine(appContext) }
        // 配置错误可诊断（§8.3）：由宿主/壳层消费 resolution.error 发 error(fatal=false)

        val lifecycle = AndroidAppLifecycle().also { it.attach() }
        val permissionMonitor = AndroidPermissionMonitor(appContext).also { it.refresh() }

        val client =
            FlowtraceClient(
                config = config,
                tokenGateway = tokenGateway,
                queue =
                    queue
                        ?: SqldelightQueueRepository(AndroidQueueDriverFactory(appContext), dbName),
                engine = resolution.engine,
                geofenceSource = geofenceSource ?: PollingGeofenceSource(),
                motionSource = motionSource ?: SpeedInferenceMotionSource(),
                network = AndroidNetworkMonitor(appContext),
                power = AndroidPowerMonitor(appContext),
                deviceEnv = AndroidDeviceEnv(appContext),
                lifecycle = lifecycle,
                permission = permissionMonitor,
            )
        FlowtraceClientHolder.client = client
        return client
    }

    /** 定位授权检查（start 前置条件；GRANTED_WHEN_IN_USE 即 Android 已授 FINE_LOCATION）。 */
    fun authorization(context: Context): AuthorizationState = AndroidPermissionMonitor(context).authorization.value

    fun startForeground(context: Context) = FlowtraceForegroundService.start(context)

    fun stopForeground(context: Context) = FlowtraceForegroundService.stop(context)

    fun scheduleBackfill(context: Context) = FlowtraceBackfillWorker.schedule(context)
}
