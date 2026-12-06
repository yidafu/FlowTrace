package dev.yidafu.flowtrace.sdk.protocol

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream

/** GZIP actual：java.util.zip（02 §4.2 level 6）。 */
actual object GzipCodec {
    actual fun compress(
        data: ByteArray,
        level: Int,
    ): ByteArray {
        val out = ByteArrayOutputStream(data.size / 4 + 64)
        // GZIPOutputStream 未暴露 setLevel：子类 init 里直接设 Deflater 级别（02 §4.2 level 6）
        val gzip =
            object : GZIPOutputStream(out, data.size / 4 + 64) {
                init {
                    def.setLevel(level)
                }
            }
        gzip.use { it.write(data) }
        return out.toByteArray()
    }

    actual fun decompress(
        data: ByteArray,
        maxBytes: Int,
    ): ByteArray {
        GZIPInputStream(ByteArrayInputStream(data), 8192).use { input ->
            val out = ByteArrayOutputStream(8192)
            val buf = ByteArray(8192)
            var total = 0
            while (true) {
                val n = input.read(buf)
                if (n < 0) break
                total += n
                if (total > maxBytes) throw IllegalStateException("解压后超限：$total > $maxBytes")
                out.write(buf, 0, n)
            }
            return out.toByteArray()
        }
    }
}
