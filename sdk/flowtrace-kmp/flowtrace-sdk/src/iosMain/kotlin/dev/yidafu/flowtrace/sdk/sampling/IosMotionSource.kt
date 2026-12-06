package dev.yidafu.flowtrace.sdk.sampling

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import platform.CoreMotion.CMMotionActivity
import platform.CoreMotion.CMMotionActivityConfidenceHigh
import platform.CoreMotion.CMMotionActivityConfidenceMedium
import platform.CoreMotion.CMMotionActivityManager
import platform.Foundation.NSOperationQueue

/**
 * iOS 运动识别（05 §10.3）：CMMotionActivityManager 过渡事件作为 motionConfirmCount 确认源。
 * confidence < medium 的过渡不计数（防误抖）；权限被拒时由 SpeedInferenceMotionSource 兜底
 * （FlowtraceClient 按需切换）。模拟器无运动数据（真机回归，§10.8）。
 */
class IosMotionSource : MotionSource {
    private val _transitions = MutableSharedFlow<MotionObservation>(extraBufferCapacity = 64)
    override val transitions: Flow<MotionObservation> = _transitions

    private val manager = CMMotionActivityManager()

    /** 宿主/client start() 时调用（startActivityUpdates 需要活跃 NSOperationQueue）。 */
    fun start() {
        manager.startActivityUpdatesToQueue(NSOperationQueue.mainQueue()) { activity: CMMotionActivity? ->
            activity?.let { a ->
                // confidence < medium 不计数（§10.3）
                val ok = a.confidence == CMMotionActivityConfidenceMedium || a.confidence == CMMotionActivityConfidenceHigh
                if (ok) {
                    val mode =
                        when {
                            a.stationary -> MotionMode.STILL
                            a.walking -> MotionMode.WALK
                            a.running -> MotionMode.RUN
                            a.cycling -> MotionMode.BICYCLE
                            a.automotive -> MotionMode.VEHICLE
                            else -> null
                        }
                    mode?.let {
                        _transitions.tryEmit(
                            MotionObservation(
                                it,
                                kotlin.time.Clock.System
                                    .now()
                                    .toEpochMilliseconds(),
                            ),
                        )
                    }
                }
            }
        }
    }

    fun stop() {
        manager.stopActivityUpdates()
    }
}
