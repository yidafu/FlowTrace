package dev.yidafu.flowtrace.sdk.protocol

import kotlinx.cinterop.ExperimentalForeignApi
import kotlinx.cinterop.UByteVar
import kotlinx.cinterop.addressOf
import kotlinx.cinterop.alloc
import kotlinx.cinterop.allocArray
import kotlinx.cinterop.get
import kotlinx.cinterop.memScoped
import kotlinx.cinterop.ptr
import kotlinx.cinterop.reinterpret
import kotlinx.cinterop.sizeOf
import kotlinx.cinterop.usePinned
import platform.zlib.Z_DEFAULT_STRATEGY
import platform.zlib.Z_DEFLATED
import platform.zlib.Z_FINISH
import platform.zlib.Z_NO_FLUSH
import platform.zlib.Z_OK
import platform.zlib.Z_STREAM_END
import platform.zlib.deflate
import platform.zlib.deflateEnd
import platform.zlib.deflateInit2_
import platform.zlib.inflate
import platform.zlib.inflateEnd
import platform.zlib.inflateInit2_
import platform.zlib.z_stream

/**
 * GZIP actual：K/N platform.zlib（deflateInit2 windowBits 15+16 包 gzip 容器，level 6；
 * 05 §6.3 备选 korlibs 未启用——platform.zlib 在 Apple 目标开箱即用）。
 * 一致性只锚 pre-gzip 字节，gzip OS 字节差异属传输层兼容（RFC 1952）。
 */
@OptIn(ExperimentalForeignApi::class)
actual object GzipCodec {
    actual fun compress(
        data: ByteArray,
        level: Int,
    ): ByteArray =
        memScoped {
            val z = alloc<z_stream>()
            check(
                deflateInit2_(
                    z.ptr,
                    level,
                    Z_DEFLATED,
                    15 + 16,
                    9,
                    Z_DEFAULT_STRATEGY,
                    "1",
                    sizeOf<z_stream>().toInt(),
                ) == Z_OK,
            ) { "deflateInit2 失败" }
            try {
                // 输出上限：gzip 容器 + 不压缩数据的最坏情况（input + 5*(n/16383) + 头尾）
                val maxOut = data.size + (data.size / 16383) * 5 + 256
                val outArr = allocArray<UByteVar>(maxOut)
                data.usePinned { pin ->
                    z.next_in = pin.addressOf(0).reinterpret<UByteVar>()
                    z.avail_in = data.size.toUInt()
                    z.next_out = outArr
                    z.avail_out = maxOut.toUInt()
                    val rc = deflate(z.ptr, Z_FINISH)
                    check(rc == Z_STREAM_END) { "deflate 输出超估：rc=$rc" }
                    val produced = maxOut - z.avail_out.toInt()
                    deflateEnd(z.ptr)
                    return ByteArray(produced) { i -> outArr[i].toByte() }
                }
            } finally {
                // deflateEnd 在成功路径已调用；失败路径兜底释放
                runCatching { deflateEnd(z.ptr) }
            }
        }

    actual fun decompress(
        data: ByteArray,
        maxBytes: Int,
    ): ByteArray =
        memScoped {
            val z = alloc<z_stream>()
            // 15+32：自动识别 gzip/zlib 容器
            check(
                inflateInit2_(z.ptr, 15 + 32, "1", sizeOf<z_stream>().toInt()) == Z_OK,
            ) { "inflateInit2 失败" }
            try {
                val chunk = 65_536
                val outArr = allocArray<UByteVar>(chunk)
                val chunks = ArrayList<ByteArray>()
                var total = 0
                data.usePinned { pin: PinnedByteArray ->
                    z.next_in = pin.addressOf(0).reinterpret<UByteVar>()
                    z.avail_in = data.size.toUInt()
                    while (true) {
                        z.next_out = outArr
                        z.avail_out = chunk.toUInt()
                        val rc = inflate(z.ptr, Z_NO_FLUSH)
                        val produced = chunk - z.avail_out.toInt()
                        if (produced > 0) {
                            total += produced
                            if (total > maxBytes) throw IllegalStateException("解压后超限：$total > $maxBytes")
                            chunks.add(ByteArray(produced) { i -> outArr[i].toByte() })
                        }
                        if (rc == Z_STREAM_END) break
                        check(rc == Z_OK) { "inflate 失败：rc=$rc" }
                    }
                }
                inflateEnd(z.ptr)
                val out = ByteArray(total)
                var off = 0
                for (c in chunks) {
                    c.copyInto(out, off)
                    off += c.size
                }
                return out
            } finally {
                runCatching { inflateEnd(z.ptr) }
            }
        }
}

/** usePinned 回调参数类型别名（ByteArray.usePinned 的接收类型，避免裸 Pinned 泛型噪声）。 */
private typealias PinnedByteArray = kotlinx.cinterop.Pinned<ByteArray>
