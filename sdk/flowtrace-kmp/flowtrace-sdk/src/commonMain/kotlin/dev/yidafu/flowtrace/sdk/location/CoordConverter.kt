package dev.yidafu.flowtrace.sdk.location

import kotlin.math.PI
import kotlin.math.atan2
import kotlin.math.cos
import kotlin.math.sin
import kotlin.math.sqrt

/**
 * 坐标系归一化（05 §8.2，决策 D24）：在写 INBOX 队列之前统一为 WGS-84，
 * 队列 schema、proto、golden vectors、服务端全部零改动。
 *
 * 公开算法：GCJ-02↔WGS-84 迭代反算（误差 1~2m）；BD-09 经 GCJ-02 两跳；
 * 内置中国大陆范围判定，界外坐标直通（界外引擎输出本就是 WGS-84）。
 */
object CoordConverter {
    private const val A = 6378245.0 // 克拉索夫斯基椭球长半轴
    private const val EE = 0.00669342162296594323 // 第一偏心率平方
    private const val X_PI = PI * 3000.0 / 180.0

    /** 中国大陆范围矩形判定（界外直通）。 */
    fun isOutOfChinaMainland(
        latDeg: Double,
        lngDeg: Double,
    ): Boolean = lngDeg < 72.004 || lngDeg > 137.8347 || latDeg < 0.8293 || latDeg > 55.8271

    /**
     * 按 fix 的原生坐标系归一化为 WGS-84；WGS-84 或界外直通（量化值原样返回）。
     */
    fun toWgs84(fix: LocationFix): LocationFix {
        if (fix.sourceCoordSystem == CoordSystem.WGS84) return fix
        val lat = GeoMath.dequantize(fix.latQ)
        val lng = GeoMath.dequantize(fix.lngQ)
        if (isOutOfChinaMainland(lat, lng)) return fix.copy(sourceCoordSystem = CoordSystem.WGS84)
        val (wLat, wLng) =
            when (fix.sourceCoordSystem) {
                CoordSystem.GCJ02 -> gcj02ToWgs84(lat, lng)
                CoordSystem.BD09LL -> {
                    val (gLat, gLng) = bd09ToGcj02(lat, lng)
                    gcj02ToWgs84(gLat, gLng)
                }
                CoordSystem.WGS84 -> lat to lng
            }
        return fix.copy(
            latQ = GeoMath.quantize(wLat),
            lngQ = GeoMath.quantize(wLng),
            sourceCoordSystem = CoordSystem.WGS84,
        )
    }

    /** WGS-84 → GCJ-02（正向，测试往返用）。 */
    fun wgs84ToGcj02(
        latDeg: Double,
        lngDeg: Double,
    ): Pair<Double, Double> {
        if (isOutOfChinaMainland(latDeg, lngDeg)) return latDeg to lngDeg
        val (dLat, dLng) = delta(latDeg, lngDeg)
        return (latDeg + dLat) to (lngDeg + dLng)
    }

    /** GCJ-02 → WGS-84：迭代反算 w_{n+1} = gcj − delta(w_n)，3 轮收敛到 <1e-6 度。 */
    fun gcj02ToWgs84(
        latDeg: Double,
        lngDeg: Double,
    ): Pair<Double, Double> {
        if (isOutOfChinaMainland(latDeg, lngDeg)) return latDeg to lngDeg
        var wLat = latDeg
        var wLng = lngDeg
        repeat(3) {
            val (dLat, dLng) = delta(wLat, wLng)
            wLat = latDeg - dLat
            wLng = lngDeg - dLng
        }
        return wLat to wLng
    }

    /** BD-09 → GCJ-02（一跳）。 */
    fun bd09ToGcj02(
        latDeg: Double,
        lngDeg: Double,
    ): Pair<Double, Double> {
        val x = lngDeg - 0.0065
        val y = latDeg - 0.006
        val z = sqrt(x * x + y * y) - 0.00002 * sin(y * X_PI)
        val theta = atan2(y, x) - 0.000003 * cos(x * X_PI)
        return (z * sin(theta)) to (z * cos(theta))
    }

    /** GCJ-02 → BD-09（测试往返用）。 */
    fun gcj02ToBd09(
        latDeg: Double,
        lngDeg: Double,
    ): Pair<Double, Double> {
        val z = sqrt(lngDeg * lngDeg + latDeg * latDeg) + 0.00002 * sin(latDeg * X_PI)
        val theta = atan2(latDeg, lngDeg) + 0.000003 * cos(lngDeg * X_PI)
        return (z * sin(theta) + 0.006) to (z * cos(theta) + 0.0065)
    }

    /** GCJ-02 偏移量（标准椭圆投影公式）。 */
    private fun delta(
        latDeg: Double,
        lngDeg: Double,
    ): Pair<Double, Double> {
        var dLat = transformLat(lngDeg - 105.0, latDeg - 35.0)
        var dLng = transformLng(lngDeg - 105.0, latDeg - 35.0)
        val radLat = latDeg / 180.0 * PI
        var magic = sin(radLat)
        magic = 1 - EE * magic * magic
        val sqrtMagic = sqrt(magic)
        dLat = (dLat * 180.0) / ((A * (1 - EE)) / (magic * sqrtMagic) * PI)
        dLng = (dLng * 180.0) / (A / sqrtMagic * cos(radLat) * PI)
        return dLat to dLng
    }

    private fun transformLat(
        x: Double,
        y: Double,
    ): Double {
        var ret =
            -100.0 + 2.0 * x + 3.0 * y + 0.2 * y * y + 0.1 * x * y + 0.2 * sqrt(kotlin.math.abs(x))
        ret += (20.0 * sin(6.0 * x * PI) + 20.0 * sin(2.0 * x * PI)) * 2.0 / 3.0
        ret += (20.0 * sin(y * PI) + 40.0 * sin(y / 3.0 * PI)) * 2.0 / 3.0
        ret += (160.0 * sin(y / 12.0 * PI) + 320 * sin(y * PI / 30.0)) * 2.0 / 3.0
        return ret
    }

    private fun transformLng(
        x: Double,
        y: Double,
    ): Double {
        var ret = 300.0 + x + 2.0 * y + 0.1 * x * x + 0.1 * x * y + 0.1 * sqrt(kotlin.math.abs(x))
        ret += (20.0 * sin(6.0 * x * PI) + 20.0 * sin(2.0 * x * PI)) * 2.0 / 3.0
        ret += (20.0 * sin(x * PI) + 40.0 * sin(x / 3.0 * PI)) * 2.0 / 3.0
        ret += (150.0 * sin(x / 12.0 * PI) + 300.0 * sin(x / 30.0 * PI)) * 2.0 / 3.0
        return ret
    }
}
