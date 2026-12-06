package dev.yidafu.flowtrace.sdk.protocol

import java.io.File

/** androidTest（JVM 单测，工作目录 = 模块目录）：仓库根 = ../../。 */
actual fun readGoldenVector(relativePath: String): ByteArray? {
    var dir = File(".").absoluteFile
    repeat(4) {
        val candidate = File(dir, "proto/testdata/v1/$relativePath")
        if (candidate.exists()) return candidate.readBytes()
        dir = dir.parentFile ?: return@repeat
    }
    return null
}
