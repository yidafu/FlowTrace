package dev.yidafu.flowtrace.sdk.protocol

/**
 * GZIP 编解码（02 §4.2：固定 level 6；05 §6.3 expect/actual）。
 *
 * 一致性口径：golden vectors 只锚定 **pre-gzip protobuf 字节**（sha256ProtobufRaw），
 * 各端 GZIP 的 OS 字节/压缩级别差异属传输层兼容（RFC 1952），不参与断言。
 */
expect object GzipCodec {
    /** 压缩（gzip 容器，level 6）。 */
    fun compress(
        data: ByteArray,
        level: Int = 6,
    ): ByteArray

    /** 解压；超过 [maxBytes] 抛异常（服务端解压上限 2MB 的端侧镜像，防炸弹）。 */
    fun decompress(
        data: ByteArray,
        maxBytes: Int = 2 * 1024 * 1024,
    ): ByteArray
}
