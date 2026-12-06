package dev.yidafu.flowtrace.sdk.protocol

import java.io.File

/**
 * androidUnitTest（JVM 单测）：优先取 Gradle 注入的仓库根（systemProperty flowtrace.repo.root，
 * build.gradle.kts 对所有 Test 任务注入），否则从工作目录向上爬 6 层找 proto/testdata。
 */
actual fun readGoldenVector(relativePath: String): ByteArray? {
    System.getProperty("flowtrace.repo.root")?.let { root ->
        val f = File(root, "proto/testdata/v1/$relativePath")
        if (f.exists()) return f.readBytes()
    }
    var dir: File? = File(".").absoluteFile
    repeat(6) {
        val d = dir ?: return null
        val candidate = File(d, "proto/testdata/v1/$relativePath")
        if (candidate.exists()) return candidate.readBytes()
        dir = d.parentFile
    }
    return null
}
