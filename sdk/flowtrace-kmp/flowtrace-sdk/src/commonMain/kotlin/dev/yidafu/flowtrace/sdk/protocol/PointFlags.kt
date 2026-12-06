package dev.yidafu.flowtrace.sdk.protocol

/**
 * 点级标志位（proto/trace.proto 文件头注释，位掩码可组合）。
 * 与服务端 `PointFlags` 语义一致：SDK 只置位，服务端消费。
 */
object PointFlags {
    /** 进入巡检点/围栏半径（关键点，触发实时上报 T4）。 */
    const val ENTER_RADIUS = 0x01

    /** 离开半径。 */
    const val EXIT_RADIUS = 0x02

    /** 运动状态切换（确认后首个保留点）。 */
    const val MOTION_CHANGE = 0x04

    /** 强制保留点（关键点优先策略）。 */
    const val FORCED = 0x08

    /** 低电量模式下采集。 */
    const val LOW_BATTERY = 0x10
}

/** 定位来源常量（proto LocationSource 枚举值）。 */
object LocationSources {
    const val GPS = 1
    const val NETWORK = 2
    const val FUSED = 3
    const val MANUAL = 4
}
