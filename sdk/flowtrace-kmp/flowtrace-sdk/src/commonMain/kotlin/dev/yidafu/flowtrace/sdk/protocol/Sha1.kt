package dev.yidafu.flowtrace.sdk.protocol

import okio.Buffer

/**
 * SHA-1 摘要（UUIDv5 用）。okio 多平台实现——Wire runtime 传递依赖，commonMain 零新增。
 * 注：kotlinx 本体无摘要 API，java.security.MessageDigest 在 K/N 不可用。
 */
internal fun sha1(data: ByteArray): ByteArray =
    Buffer()
        .apply { write(data) }
        .sha1()
        .toByteArray()
