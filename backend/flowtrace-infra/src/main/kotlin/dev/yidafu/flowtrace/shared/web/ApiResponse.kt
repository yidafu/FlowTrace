package dev.yidafu.flowtrace.shared.web

import com.fasterxml.jackson.annotation.JsonInclude
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity

/**
 * 全站统一响应信封（docs/design/04-api.md §1.4）：
 *
 * ```json
 * { "code": "OK", "message": "ok", "data": { ... }, "traceId": "00-4bf9...-01" }
 * ```
 *
 * 成功 `code=OK`、`data` 为业务 DTO；失败 `code` 为 [ApiErrorCode] 名、`data=null`，
 * 可带 `retryAfterSec` / `details`。HTTP 状态码与响应头（如 `Retry-After`）照常保留。
 *
 * 序列化策略显式钉死为 ALWAYS：不适用字段以 `null` 值出现而非缺省（04 §1.4「字段始终出现，
 * null 表示不适用」）。不开 non_null——失败示例的 `data:null` 依赖它。
 *
 * 所有服务共用：控制器显式返回走 [apiOk] / [apiError]，未捕获异常由 [GlobalExceptionHandler] 兜底。
 */
@JsonInclude(JsonInclude.Include.ALWAYS)
data class ApiResponse<T>(
    val code: String,
    val message: String,
    val data: T? = null,
    val traceId: String? = TraceContext.currentTraceId(),
    val retryAfterSec: Long? = null,
    val details: Map<String, Any>? = null,
) {
    companion object {
        const val OK = "OK"
        const val OK_MESSAGE = "ok"
    }
}

/** 控制器统一返回类型；`T` 是 `data` 里的业务 DTO 类型，不再出现 `Any` 裸响应。 */
typealias ApiResult<T> = ResponseEntity<ApiResponse<T>>

/** 错误码全集（04 §1.4）。新增码必须先改文档。 */
enum class ApiErrorCode {
    UNAUTHORIZED,
    FORBIDDEN,
    DEVICE_DISABLED,
    INVALID_GZIP,
    INVALID_PROTOBUF,
    INVALID_SCHEMA_VERSION,
    TS_OUT_OF_WINDOW,
    INVALID_COORD,
    TS_NOT_SORTED,
    PROTOCOL_ERROR,
    PAYLOAD_TOO_LARGE,
    RATE_LIMITED,
    NOT_FOUND,
    VALIDATION_ERROR,
    CONFLICT,
    INTERNAL,
}

/** 200 成功响应。 */
fun <T> apiOk(data: T): ApiResult<T> =
    ResponseEntity.ok(
        ApiResponse(code = ApiResponse.OK, message = ApiResponse.OK_MESSAGE, data = data),
    )

/** 非 200 成功响应（如 202 作业受理、带降级头的结果）。 */
fun <T> apiOk(
    status: HttpStatus,
    data: T,
    headers: HttpHeaders? = null,
): ApiResult<T> {
    var builder = ResponseEntity.status(status)
    if (headers != null) builder = builder.headers(headers)
    return builder.body(ApiResponse(code = ApiResponse.OK, message = ApiResponse.OK_MESSAGE, data = data))
}

/**
 * 错误响应；traceId 取当前请求的 MDC 值。
 * 泛型由调用方指定（失败路径无 `data`），使控制器返回类型仍是强类型。
 */
fun <T> apiError(
    status: HttpStatus,
    code: ApiErrorCode,
    message: String,
    retryAfterSec: Long? = null,
    details: Map<String, Any>? = null,
    headers: HttpHeaders? = null,
): ApiResult<T> {
    var builder = ResponseEntity.status(status)
    if (headers != null) builder = builder.headers(headers)
    return builder.body(
        ApiResponse<T>(
            code = code.name,
            message = message,
            retryAfterSec = retryAfterSec,
            details = details,
        ),
    )
}

/** 供日志使用的单行渲染（避免为打日志再引入序列化器）。 */
fun ApiResponse<*>.describe(): String =
    buildString {
        append("response{code=").append(code)
        append(", message=").append(message)
        retryAfterSec?.let { append(", retryAfterSec=").append(it) }
        append(", traceId=").append(traceId ?: "-")
        details?.let { append(", details=").append(it) }
        append('}')
    }
