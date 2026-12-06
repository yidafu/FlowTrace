package dev.yidafu.flowtrace.sdk.protocol

/** iosTest（模拟器进程拿不到仓库路径）：返回 null → golden vectors 断言跳过，对拍由 android 单测覆盖。 */
actual fun readGoldenVector(relativePath: String): ByteArray? = null
