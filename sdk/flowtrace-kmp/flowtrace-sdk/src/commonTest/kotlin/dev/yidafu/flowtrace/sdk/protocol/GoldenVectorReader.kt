package dev.yidafu.flowtrace.sdk.protocol

/**
 * golden vectors 文件读取（commonTest expect/actual）。
 *
 * androidTest（JVM 单测）从仓库路径读取，必能命中；iosTest 在模拟器进程里通常拿不到仓库路径，
 * 返回 null → 向量测试跳过（三端对拍由 android 单测 + 后端 + python 覆盖）。
 */
expect fun readGoldenVector(relativePath: String): ByteArray?
