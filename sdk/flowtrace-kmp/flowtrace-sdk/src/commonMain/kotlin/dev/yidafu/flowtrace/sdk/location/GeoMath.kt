package dev.yidafu.flowtrace.sdk.location

import kotlin.math.PI
import kotlin.math.asin
import kotlin.math.cos
import kotlin.math.roundToLong
import kotlin.math.sin
import kotlin.math.sqrt

/**
 * 本地几何工具（haversine，与后端 GeoMath 同公式；R=6,371,008.8m，见 01 D7）。
 * 采样最小距离、软件围栏判距、降级链活性判定共用。
 */
object GeoMath {
    const val EARTH_RADIUS_M = 6_371_008.8

    /** 量化：度 ×1e7，半数舍入到偶数（kotlin roundToLong 与 python round 语义一致，02 §2）。 */
    fun quantize(deg: Double): Long = (deg * 1e7).roundToLong()

    fun dequantize(q: Long): Double = q / 1e7

    fun distMeters(
        lat1Deg: Double,
        lng1Deg: Double,
        lat2Deg: Double,
        lng2Deg: Double,
    ): Double {
        val radLat1 = lat1Deg * PI / 180.0
        val radLat2 = lat2Deg * PI / 180.0
        val dLat = (lat2Deg - lat1Deg) * PI / 180.0
        val dLng = (lng2Deg - lng1Deg) * PI / 180.0
        val a = sin(dLat / 2) * sin(dLat / 2) + cos(radLat1) * cos(radLat2) * sin(dLng / 2) * sin(dLng / 2)
        return 2 * EARTH_RADIUS_M * asin(sqrt(a))
    }

    /** 量化坐标直接算距（避免反复 dequantize）。 */
    fun distMetersQ(
        lat1Q: Long,
        lng1Q: Long,
        lat2Q: Long,
        lng2Q: Long,
    ): Double = distMeters(dequantize(lat1Q), dequantize(lng1Q), dequantize(lat2Q), dequantize(lng2Q))
}
