package dev.yidafu.flowtrace.sdk.transport

import io.ktor.client.HttpClient
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsBytes
import io.ktor.http.HttpHeaders
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.withTimeout

/**
 * 上报器（05 §6.1）：POST {endpoint}/traces/batch（endpoint 已含 /v1）。
 *
 * 请求体 = GZIP 编码后的批字节，**手动**设置 Content-Encoding: gzip（不经 Ktor ContentEncoding
 * 插件，字节可控、三端可测）；Content-Type: application/x-protobuf；Authorization: Bearer。
 * 401 → 调用方重新取 token 重试一次；429 → 读 Retry-After；响应统一信封解析 nextUploadIntervalSec。
 * 错误语义 → SDK 动作映射（02 §9）由调用方（DualChannelScheduler）执行，本类只做 HTTP 事实封装。
 */
class Uploader(
    private val endpoint: String,
    private val tokenGateway: AuthTokenGateway,
    private val client: HttpClient,
    private val requestTimeoutMs: Long = 10_000,
) {
    sealed interface UploadResult {
        /** 200：含 deduplicated（batchId 重复视为成功）。 */
        data class Success(
            val accepted: Int,
            val deduplicated: Boolean,
            val nextIntervalSec: Int?,
            val serverTsMs: Long?,
        ) : UploadResult

        /** 4xx 确定性/限流：400(INVALID_GZIP/INVALID_PROTOBUF)、401、403、413、422、429。 */
        data class Rejected(
            val httpCode: Int,
            val code: String?,
            val retryAfterSec: Long?,
            val message: String?,
        ) : UploadResult

        /** 5xx / 404 / 405 / 网络异常：环境错误，走退避。 */
        data class Transient(
            val httpCode: Int?,
            val message: String?,
        ) : UploadResult
    }

    /**
     * 上传一批。[forceRefreshToken] 用于 401 重试（重新取 token 只重试一次，§6.1）。
     */
    suspend fun upload(
        body: ByteArray,
        forceRefreshToken: Boolean = false,
    ): UploadResult {
        val token =
            try {
                tokenGateway.token(forceRefreshToken)
            } catch (e: Exception) {
                return UploadResult.Transient(null, "token 获取失败：${e.message}")
            }
        return try {
            withTimeout(requestTimeoutMs) {
                val response: HttpResponse =
                    client.post("$endpoint/traces/batch") {
                        header(HttpHeaders.ContentType, "application/x-protobuf")
                        header(HttpHeaders.ContentEncoding, "gzip")
                        header(HttpHeaders.Authorization, "Bearer $token")
                        setBody(body)
                    }
                parse(response)
            }
        } catch (e: CancellationException) {
            // 结构化并发：超时/取消不得吞掉（AGENTS 并发约定）
            throw e
        } catch (e: Exception) {
            UploadResult.Transient(null, e.message ?: "网络异常")
        }
    }

    private suspend fun parse(response: HttpResponse): UploadResult {
        val http = response.status.value
        val envelope =
            try {
                UploadEnvelopeParser.parse(response.bodyAsBytes())
            } catch (_: Exception) {
                null
            }
        return when {
            http == 200 ->
                UploadResult.Success(
                    accepted = envelope?.data?.accepted ?: 0,
                    deduplicated = envelope?.data?.deduplicated ?: false,
                    nextIntervalSec = UploadEnvelopeParser.clampIntervalSec(envelope?.data?.nextUploadIntervalSec),
                    serverTsMs = envelope?.data?.serverTsMs,
                )

            http == 401 || http == 403 || http == 400 || http == 413 || http == 422 || http == 429 ->
                UploadResult.Rejected(
                    httpCode = http,
                    code = envelope?.code,
                    retryAfterSec = envelope?.retryAfterSec,
                    message = envelope?.message,
                )

            else -> UploadResult.Transient(httpCode = http, message = envelope?.message)
        }
    }
}
