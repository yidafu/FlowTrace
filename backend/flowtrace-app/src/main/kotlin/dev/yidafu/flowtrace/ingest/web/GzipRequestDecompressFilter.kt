package dev.yidafu.flowtrace.ingest.web

import dev.yidafu.flowtrace.ingest.config.UploadProperties
import dev.yidafu.flowtrace.shared.web.ApiErrorCode
import dev.yidafu.flowtrace.shared.web.ApiResponse
import dev.yidafu.flowtrace.shared.web.BodySizeLimitException
import jakarta.servlet.FilterChain
import jakarta.servlet.ReadListener
import jakarta.servlet.ServletInputStream
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletRequestWrapper
import jakarta.servlet.http.HttpServletResponse
import org.springframework.core.Ordered
import org.springframework.core.annotation.Order
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.filter.OncePerRequestFilter
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.io.InputStream
import java.util.zip.GZIPInputStream

/**
 * 请求体 gzip 透明解压过滤器（Content-Encoding: gzip）。
 *
 * 上报主格式为 Protobuf + GZIP（04 §2）：解压发生在过滤器层，消息转换器按
 * Content-Type 绑定消息对象时拿到的已是解压后的字节流。
 *
 * 大小上限（02 §5「读取 body ≤256KB → gunzip ≤2MB，超限 413」，配置 `flowtrace.upload.*`）：
 * - **Content-Length 已知**：过滤器内直接拒（写统一信封 413）——过滤器在 DispatcherServlet
 *   之外，`@RestControllerAdvice` 兜不住这里的异常，必须自己写响应；
 * - **分块请求无长度头**：流式计数兜底，原始字节与解压字节分别按 [UploadProperties.payloadMaxBytes]
 *   / [UploadProperties.gunzipMaxBytes] 截断，抛 [BodySizeLimitException] 由
 *   [GlobalExceptionHandler] 映射 413。解压率可达 ~1000x，没有解压上限时一个几 KB 的
 *   压缩炸弹就能把堆吃满。
 *
 * TODO: 按 04 §2 强制校验——POST /v1/traces/batch 缺失 Content-Encoding: gzip
 * 时按 INVALID_GZIP 拒绝（当前放行明文请求）。
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
class GzipRequestDecompressFilter(
    private val props: UploadProperties,
) : OncePerRequestFilter() {
    private val mapper = jacksonObjectMapper()

    override fun doFilterInternal(
        request: HttpServletRequest,
        response: HttpServletResponse,
        filterChain: FilterChain,
    ) {
        if ("gzip".equals(request.getHeader(CONTENT_ENCODING), ignoreCase = true)) {
            // Content-Length = 压缩后字节数：超限直接在过滤器层拒（advice 兜不住过滤器层）；
            // 用 contentLengthLong 而不是读头——分块请求它为 -1（未知），交给流式计数兜底
            val declaredLength = request.contentLengthLong
            if (declaredLength >= 0 && declaredLength > props.payloadMaxBytes) {
                rejectTooLarge(response, declaredLength, props.payloadMaxBytes)
                return
            }
            // 包装器在构造时就会读 gzip 头（急切建 GZIPInputStream）：这一步撞到原始字节上限时
            // 异常同样要就地转成 413 信封，不能逃逸过滤器（容器会把它当 500）
            val wrapper =
                try {
                    GzipHttpServletRequestWrapper(request, props)
                } catch (ex: BodySizeLimitException) {
                    rejectTooLarge(response, -1, props.payloadMaxBytes)
                    return
                }
            filterChain.doFilter(wrapper, response)
        } else {
            filterChain.doFilter(request, response)
        }
    }

    /** 过滤器层的统一信封 413：traceId 尚未进 MDC（本过滤器先于 TraceIdFilter），信封里为 null。 */
    private fun rejectTooLarge(
        response: HttpServletResponse,
        declaredBytes: Long,
        maxBytes: Long,
    ) {
        response.status = HttpStatus.CONTENT_TOO_LARGE.value()
        response.contentType = MediaType.APPLICATION_JSON_VALUE
        response.writer.write(
            mapper.writeValueAsString(
                ApiResponse<Any>(
                    code = ApiErrorCode.PAYLOAD_TOO_LARGE.name,
                    message = "请求体超过上限：$declaredBytes bytes > $maxBytes bytes",
                ),
            ),
        )
    }

    /** 解压包装：流读取经 GZIPInputStream；解压后长度未知，Content-Length 置 -1（分块读取）。 */
    private class GzipHttpServletRequestWrapper(
        request: HttpServletRequest,
        props: UploadProperties,
    ) : HttpServletRequestWrapper(request) {
        private val delegate = GzipServletInputStream(super.getInputStream(), props)

        // 只在这里包一层：GzipServletInputStream 内部已经套了 GZIPInputStream，
        // 再包一层会对「已解压的明文」做第二次解压，直接抛 ZipException（Not in GZIP format）
        override fun getInputStream(): ServletInputStream = delegate

        override fun getContentLengthLong(): Long = -1L

        @Deprecated("Deprecated in Java")
        override fun getContentLength(): Int = -1
    }

    /**
     * 包在 GZIPInputStream 上的 Servlet 输入流。
     *
     * 只实现同步读取所需的最小面：`isFinished` 在读到 EOF 时置位（容器判断请求体读尽），
     * `setReadListener` 直接抛——本链路是同步 MVC，没有异步 body 读写路径。
     *
     * 两道流式上限：**原始字节**（压缩体 ≤ payload-max-bytes，覆盖无 Content-Length 的分块请求）
     * 与**解压字节**（≤ gunzip-max-bytes，压缩炸弹防线）；超限抛 [BodySizeLimitException]，
     * 消息转换器把它包成读取失败上溯，由 advice 统一回 413。
     */
    private class GzipServletInputStream(
        rawInput: InputStream,
        private val props: UploadProperties,
    ) : ServletInputStream() {
        private val raw = LimitedInputStream(rawInput, props.payloadMaxBytes, "压缩请求体")
        private val gzip = GZIPInputStream(raw)
        private var decompressedBytes = 0L
        private var finished = false

        override fun read(): Int {
            val b = gzip.read()
            if (b == -1) {
                finished = true
            } else {
                decompressedBytes++
                if (decompressedBytes > props.gunzipMaxBytes) {
                    throw BodySizeLimitException("gzip 解压后超过上限：> ${props.gunzipMaxBytes} bytes")
                }
            }
            return b
        }

        override fun available(): Int = gzip.available()

        override fun isFinished(): Boolean = finished

        override fun isReady(): Boolean = true

        override fun setReadListener(readListener: ReadListener?) = throw UnsupportedOperationException("非异步请求不支持 ReadListener")
    }

    /** 原始字节流式计数：超限即抛（消息转换器逐字节读，不会漏过）。 */
    private class LimitedInputStream(
        private val input: InputStream,
        private val maxBytes: Long,
        private val subject: String,
    ) : InputStream() {
        private var count = 0L

        private fun account(n: Int): Int {
            count += n
            if (count > maxBytes) throw BodySizeLimitException("$subject 超过上限：> $maxBytes bytes")
            return n
        }

        override fun read(): Int {
            val b = input.read()
            if (b == -1) return -1
            account(1)
            return b
        }

        override fun read(
            b: ByteArray,
            off: Int,
            len: Int,
        ): Int = account(input.read(b, off, len))

        override fun skip(n: Long): Long = account(input.skip(n).toInt()).toLong()

        override fun available(): Int = input.available()

        override fun close() = input.close()
    }

    private companion object {
        const val CONTENT_ENCODING = "Content-Encoding"
    }
}
