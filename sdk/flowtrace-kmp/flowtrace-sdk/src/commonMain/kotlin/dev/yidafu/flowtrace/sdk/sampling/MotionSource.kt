package dev.yidafu.flowtrace.sdk.sampling

import kotlinx.coroutines.flow.Flow

/** 运动模式（确认后的档位；§3.2 状态机与 §10.3 平台映射共用）。 */
enum class MotionMode {
    STILL,
    WALK,
    RUN,
    BICYCLE,
    VEHICLE,
}

/** 原生运动信号观测（未确认；§3.2 迟滞确认 + motionConfirmCount 防抖）。 */
data class MotionObservation(
    val mode: MotionMode,
    val tsMs: Long,
)

/**
 * 运动识别抽象（§8.5 解析链）：vendor capability（gms ActivityRecognition）>
 * 平台 actual（iOS CoreMotion）> SpeedInferenceMotionSource（commonMain 速度分档兜底）。
 */
interface MotionSource {
    /** 原生过渡事件流（confidence 达标才发；§10.3 confidence < medium 不计数）。 */
    val transitions: Flow<MotionObservation>
}

/**
 * 速度分档推断（无 GMS/运动权限被拒时的兜底，§8.5/§10.3）。
 * 阈值与 Android ActivityRecognition 过渡语义对齐，【待评审】具体分档值：
 * <0.5 静止 / <2.5 步行 / <4.5 跑步 / <9.0 骑行 / ≥9.0 驾车。
 */
class SpeedInferenceMotionSource : MotionSource {
    private val _transitions =
        kotlinx.coroutines.flow.MutableSharedFlow<MotionObservation>(extraBufferCapacity = 64)

    override val transitions: Flow<MotionObservation> = _transitions

    /** 由 FlowtraceClient 把定位修复的速度喂进来；档位变化时发观测。 */
    suspend fun onSpeed(
        speedMps: Float?,
        tsMs: Long,
    ) {
        val mode = infer(speedMps)
        if (mode != lastMode) {
            lastMode = mode
            _transitions.emit(MotionObservation(mode, tsMs))
        }
    }

    private var lastMode: MotionMode? = null

    companion object {
        fun infer(speedMps: Float?): MotionMode =
            when {
                speedMps == null -> MotionMode.STILL
                speedMps < 0.5f -> MotionMode.STILL
                speedMps < 2.5f -> MotionMode.WALK
                speedMps < 4.5f -> MotionMode.RUN
                speedMps < 9.0f -> MotionMode.BICYCLE
                else -> MotionMode.VEHICLE
            }
    }
}
