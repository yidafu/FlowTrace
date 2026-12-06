package dev.yidafu.flowtrace.sdk.location

import kotlin.math.abs
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * 坐标归一化测试（05 §11/§8.2，D24）：天安门公开对照点 + 随机往返误差断言 + 界外直通。
 */
class CoordConverterTest {
    @Test
    fun `天安门GCJ02到WGS84对照点`() {
        // 公开对照点（GCJ-02 ↔ WGS-84 中心偏差约 300~600m；宽松断言 50m 防对照点版本抖动）
        val gcjLat = 39.90866
        val gcjLng = 116.39747
        val (wgsLat, wgsLng) = CoordConverter.gcj02ToWgs84(gcjLat, gcjLng)
        // WGS-84 参考值 ≈ (39.90732, 116.39122)；按米断言偏差 < 50m
        val dist = GeoMath.distMeters(wgsLat, wgsLng, 39.90732, 116.39122)
        assertTrue(dist < 50.0, "天安门偏差 ${dist}m 超限")
    }

    @Test
    fun `往返转换误差亚米级`() {
        // wgs → gcj → wgs 迭代反算，误差 < 1e-6 度（≈0.1m，§8.2 公开算法口径 1~2m 上限）
        var seed = 42L
        repeat(50) {
            seed = seed * 6364136223846793005L + 1442695040888963407L
            val lat = 20.0 + (seed shr 33) % 1_500_000 / 1_000_000.0 // 20~35°
            val lng = 100.0 + (seed shr 20) % 3_000_000 / 1_000_000.0 // 100~103°
            val gcj = CoordConverter.wgs84ToGcj02(lat, lng)
            val back = CoordConverter.gcj02ToWgs84(gcj.first, gcj.second)
            assertTrue(abs(back.first - lat) < 1e-6, "lat 往返误差 ${abs(back.first - lat)}")
            assertTrue(abs(back.second - lng) < 1e-6, "lng 往返误差 ${abs(back.second - lng)}")
        }
    }

    @Test
    fun `BD09经GCJ02两跳到WGS84`() {
        // 天安门 BD-09 大约 (39.91489, 116.40385)；两跳后应落在 WGS-84 参考值附近（宽松 100m）
        val (gLat, gLng) = CoordConverter.bd09ToGcj02(39.91489, 116.40385)
        val (wLat, wLng) = CoordConverter.gcj02ToWgs84(gLat, gLng)
        assertTrue(GeoMath.distMeters(wLat, wLng, 39.90732, 116.39122) < 100.0)
        // BD 往返自洽
        val back = CoordConverter.gcj02ToBd09(gLat, gLng)
        assertTrue(GeoMath.distMeters(back.first, back.second, 39.91489, 116.40385) < 1.0)
    }

    @Test
    fun `界外坐标直通`() {
        // 西经/南半球（中国范围外）→ 原样直通
        assertTrue(CoordConverter.isOutOfChinaMainland(-34.6, -58.4))
        assertTrue(CoordConverter.isOutOfChinaMainland(65.0, -179.99))
        assertFalseOut(39.9, 116.4)
    }

    private fun assertFalseOut(
        lat: Double,
        lng: Double,
    ) {
        kotlin.test.assertFalse(CoordConverter.isOutOfChinaMainland(lat, lng))
    }

    @Test
    fun `toWgs84按fix坐标系归一化`() {
        // GCJ-02 fix → 归一化后坐标变化且标记 WGS84
        val gcjFix =
            LocationFix(
                tsMs = 0,
                latQ = GeoMath.quantize(39.90866),
                lngQ = GeoMath.quantize(116.39747),
                sourceCoordSystem = CoordSystem.GCJ02,
            )
        val normalized = CoordConverter.toWgs84(gcjFix)
        assertEquals(CoordSystem.WGS84, normalized.sourceCoordSystem)
        assertTrue(normalized.latQ != gcjFix.latQ)

        // WGS-84 fix → 原样（量化值不变）
        val wgsFix =
            LocationFix(
                tsMs = 0,
                latQ = GeoMath.quantize(39.90732),
                lngQ = GeoMath.quantize(116.39122),
                sourceCoordSystem = CoordSystem.WGS84,
            )
        assertEquals(wgsFix, CoordConverter.toWgs84(wgsFix))

        // 界外 GCJ fix → 直通（仅标记变化）
        val oversea =
            LocationFix(
                tsMs = 0,
                latQ = GeoMath.quantize(-34.6),
                lngQ = GeoMath.quantize(-58.4),
                sourceCoordSystem = CoordSystem.GCJ02,
            )
        assertEquals(oversea.latQ, CoordConverter.toWgs84(oversea).latQ)
    }
}
