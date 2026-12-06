package dev.yidafu.flowtrace.sdk.config

import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

/**
 * 各运动档位的采样参数（05 §2.2 默认值唯一事实源；TS 层仅镜像类型，缺省由 KMP 兜底）。
 */
@Serializable
data class ModeProfileConfig(
    val intervalMs: Long,
    val minDistM: Int,
)

@Serializable
data class MotionModesConfig(
    val still: ModeProfileConfig = ModeProfileConfig(300_000, 0),
    val walk: ModeProfileConfig = ModeProfileConfig(20_000, 20),
    val run: ModeProfileConfig = ModeProfileConfig(10_000, 15),
    val bicycle: ModeProfileConfig = ModeProfileConfig(10_000, 10),
    // 服务端可调 5~10s（data.nextUploadIntervalSec 间接调节）
    val vehicle: ModeProfileConfig = ModeProfileConfig(5_000, 30),
)

@Serializable
data class LowBatteryConfig(
    val thresholdPct: Int = 20,
    val multiplier: Int = 3,
    val maxIntervalMs: Long = 60_000,
)

@Serializable
data class SamplingConfig(
    val modes: MotionModesConfig = MotionModesConfig(),
    val lowBattery: LowBatteryConfig = LowBatteryConfig(),
    /** 精度劣于此值（米）丢弃；例外：超过 10min 无保留点则收纳。 */
    val accuracyDropM: Int = 100,
    /** 运动状态切换需连续 N 次原生信号确认（防抖）。 */
    val motionConfirmCount: Int = 2,
    /** 进入该半径（米）提前提频（切 VEHICLE 档，驾车场景）。 */
    val geofenceBoostRadiusM: Int = 300,
)

@Serializable
data class RealtimeConfig(
    /** 初始值；被服务端 data.nextUploadIntervalSec 覆盖，clamp [10,300]。 */
    val minIntervalSec: Int = 30,
    val triggerPoints: Int = 20,
    val maxBatchPoints: Int = 50,
    val requestTimeoutMs: Long = 10_000,
    /** 指数退避 + ±20% 抖动（5s/30s/2min/10min/30min）。 */
    val backoffMs: List<Long> = listOf(5_000, 30_000, 120_000, 600_000, 1_800_000),
)

@Serializable
data class BackfillConfig(
    val requireWifi: Boolean = true,
    val requireCharging: Boolean = true,
    val minBacklogPoints: Int = 200,
    val minBacklogAgeMs: Long = 600_000,
    val maxBatchPoints: Int = 500,
    /** 网关 body 上限（压缩后）256KB。 */
    val maxBatchBytes: Int = 262_144,
)

@Serializable
data class QueueConfig(
    /** 未上报行：7 天 / 10 万点 FIFO。 */
    val maxAgeDays: Int = 7,
    val maxPoints: Int = 100_000,
    /** SENT 历史行：72h / 2 万行（供管理页面查看）。 */
    val sentKeepHours: Int = 72,
    val sentMaxRows: Int = 20_000,
)

/**
 * SDK 配置（05 §2.1）。JSON 过桥初始化（§2.4 initialize(configJson)）。
 *
 * 【spec 缺口，待评审】TS 契约 §2.1 未列 `userId`，但批头 `user_id` 必填且须与网关注入的
 * X-User-Id（JWT sub）一致——userId 全链路 String（AGENTS 硬约定），由宿主在配置时显式提供；
 * RN 壳改造（P3）时从宿主登录态带入。
 */
@Serializable
data class FlowtraceConfig(
    val endpoint: String,
    val deviceId: String,
    val userId: String,
    /** 【D23】定位引擎：auto / gms / baidu / amap / huawei。 */
    val locationProvider: String = "auto",
    val sdkVersion: String = "0.1.0",
    val appVersion: String = "",
    val sampling: SamplingConfig = SamplingConfig(),
    val realtime: RealtimeConfig = RealtimeConfig(),
    val backfill: BackfillConfig = BackfillConfig(),
    val queue: QueueConfig = QueueConfig(),
    /** 撤回授权即清未上报数据（默认 true，AGENTS 隐私硬约定）。 */
    val purgeOnRevoke: Boolean = true,
) {
    companion object {
        private val json =
            Json {
                ignoreUnknownKeys = true
                encodeDefaults = false
            }

        /** JSON 初始化（缺省字段由 KMP 兜底）。 */
        fun fromJson(raw: String): FlowtraceConfig = json.decodeFromString(serializer(), raw)
    }
}
