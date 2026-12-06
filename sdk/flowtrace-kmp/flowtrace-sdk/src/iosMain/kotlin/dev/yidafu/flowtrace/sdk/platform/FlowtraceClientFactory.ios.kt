package dev.yidafu.flowtrace.sdk.platform

import dev.yidafu.flowtrace.sdk.FlowtraceClient
import dev.yidafu.flowtrace.sdk.config.FlowtraceConfig
import dev.yidafu.flowtrace.sdk.location.CoreLocationEngine
import dev.yidafu.flowtrace.sdk.location.GeofenceSource
import dev.yidafu.flowtrace.sdk.location.LocationEngine
import dev.yidafu.flowtrace.sdk.location.PollingGeofenceSource
import dev.yidafu.flowtrace.sdk.queue.IosQueueDriverFactory
import dev.yidafu.flowtrace.sdk.queue.QueueRepository
import dev.yidafu.flowtrace.sdk.queue.SqldelightQueueRepository
import dev.yidafu.flowtrace.sdk.sampling.IosMotionSource
import dev.yidafu.flowtrace.sdk.sampling.MotionSource
import dev.yidafu.flowtrace.sdk.system.AuthorizationState
import dev.yidafu.flowtrace.sdk.system.IosAppLifecycle
import dev.yidafu.flowtrace.sdk.system.IosDeviceEnv
import dev.yidafu.flowtrace.sdk.system.IosNetworkMonitor
import dev.yidafu.flowtrace.sdk.system.IosPermissionMonitor
import dev.yidafu.flowtrace.sdk.system.IosPowerMonitor
import dev.yidafu.flowtrace.sdk.transport.AuthTokenGateway
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import platform.CoreLocation.CLLocationManager

/**
 * iOS 平台组装（§12 原生直连 / RN 壳 ios 层共同入口）：CoreLocation 缺省引擎 + 系统探针注入。
 * 运动识别默认 IosMotionSource（被拒降级 SpeedInferenceMotionSource 由 client 内部处理速度兜底）。
 */
object FlowtraceClientFactory {
    /** 工厂自持 scope：[backgroundTasks] 的闭包与 BGTask 回调运行其上（宿主无需自建）。 */
    private val backgroundScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    /**
     * [lifecycle] 缺省内部创建；宿主想自行驱动前后台（K/N 无 UIApplication 通知自注册，
     * README 集成项 mark() 转发）则传入自建实例并持有引用。
     */
    fun create(
        config: FlowtraceConfig,
        tokenGateway: AuthTokenGateway,
        engine: LocationEngine? = null,
        geofenceSource: GeofenceSource? = null,
        motionSource: MotionSource? = null,
        queue: QueueRepository? = null,
        dbName: String = "flowtrace.db",
        lifecycle: IosAppLifecycle? = null,
    ): FlowtraceClient {
        val permissionMonitor = IosPermissionMonitor().also { it.update(CLLocationManager().authorizationStatus.toInt()) }
        val appLifecycle = lifecycle ?: IosAppLifecycle().also { it.attach() }
        val client =
            FlowtraceClient(
                config = config,
                tokenGateway = tokenGateway,
                queue = queue ?: SqldelightQueueRepository(IosQueueDriverFactory(), dbName),
                engine = engine ?: CoreLocationEngine(permissionMonitor),
                geofenceSource = geofenceSource ?: PollingGeofenceSource(),
                motionSource = motionSource ?: IosMotionSource(),
                network = IosNetworkMonitor(),
                power = IosPowerMonitor(),
                deviceEnv = IosDeviceEnv(),
                lifecycle = appLifecycle,
                permission = permissionMonitor,
            )
        return client
    }

    /**
     * iOS 后台调度入口（§10.6）：标准闭包预接线（refresh = 机会性实时补投；
     * backfill = WiFi+充电补传），宿主（RN 壳 ObjC / 原生 App）无需实现 suspend 函数协议。
     */
    fun backgroundTasks(client: FlowtraceClient): FlowtraceBackgroundIos =
        FlowtraceBackgroundIos(
            backgroundScope,
            runRefreshRound = { client.flush("realtime") },
            runBackfillRound = { maxBatches -> client.runBackfillRound(maxBatches) },
        )

    /** 定位授权检查（start 前置条件；原始 CLAuthorizationStatus → 枚举映射）。 */
    fun authorization(): AuthorizationState = IosPermissionMonitor.map(CLLocationManager().authorizationStatus.toInt())
}
