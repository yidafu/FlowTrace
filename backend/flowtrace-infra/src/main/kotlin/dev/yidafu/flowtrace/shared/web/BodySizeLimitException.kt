package dev.yidafu.flowtrace.shared.web

/**
 * 请求体超出大小上限（02 §5：body ≤256KB / gzip 解压 ≤2MB）。
 *
 * 由流式计数在读取中途抛出：消息转换器包装后仍能沿异常链上溯，
 * [GlobalExceptionHandler] 据此回 413 `PAYLOAD_TOO_LARGE`（过滤器在 DispatcherServlet
 * 之外拿不到 advice 的分支，用「Content-Length 已知」的快速拒绝直写信封，见
 * `GzipRequestDecompressFilter`）。
 */
class BodySizeLimitException(
    message: String,
) : RuntimeException(message)
