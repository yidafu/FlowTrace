package dev.yidafu.flowtrace.sdk.transport

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Uploader 测试（05 §6.1）：信封解析、动态调速 clamp、请求头（Bearer/手动 gzip）、路径拼接。 */
class UploaderTest {
    private val responses = ArrayDeque<Pair<Int, ByteArray>>()

    /** 上传动作逃逸出 runTest 虚拟时钟：Uploader 的 withTimeout 需真实时间。 */
    private suspend fun <T> real(block: suspend () -> T): T = withContext(Dispatchers.Default) { block() }

    private var lastHeaders: Map<String, String> = emptyMap()
    private var lastPath: String = ""
    private var lastBodyContentType: String = ""

    private fun makeUploader(): Uploader {
        val http =
            HttpClient(
                MockEngine { request ->
                    lastHeaders = request.headers.entries().associate { (k, v) -> k to (v.firstOrNull() ?: "") }
                    lastPath = request.url.encodedPath
                    lastBodyContentType = request.body.contentType?.let { "$it" } ?: ""
                    val (status, body) =
                        responses.removeFirstOrNull()
                            ?: (500 to """{"code":"INTERNAL"}""".encodeToByteArray())
                    respond(body, HttpStatusCode.fromValue(status), headersOf())
                },
            )
        return Uploader(
            endpoint = "http://t/v1",
            tokenGateway = FixedTokenGateway("tok-1"),
            client = http,
            requestTimeoutMs = 5_000,
        )
    }

    @Test
    fun `成功_解析信封与动态调速clamp`() =
        runTest {
            val uploader = makeUploader()
            responses.addLast(
                200 to
                    """{"code":"OK","message":"ok","data":{"batchId":"b","accepted":7,"deduplicated":false,"nextUploadIntervalSec":5,"serverTsMs":123}}"""
                        .encodeToByteArray(),
            )
            val result = real { uploader.upload(ByteArray(8)) }
            val success = result as Uploader.UploadResult.Success
            assertEquals(7, success.accepted)
            assertEquals(10, success.nextIntervalSec) // clamp [10,300]
            assertEquals(123L, success.serverTsMs)
            assertEquals("Bearer tok-1", lastHeaders["Authorization"])
            assertEquals("gzip", lastHeaders["Content-Encoding"])
            // Ktor 3：Content-Type 归并进 OutgoingContent.contentType，不在 request.headers
            assertEquals("application/x-protobuf", lastBodyContentType)
            assertEquals("/v1/traces/batch", lastPath) // endpoint 已含 /v1（04 §2）
        }

    @Test
    fun `_429解析RetryAfterSec`() =
        runTest {
            val uploader = makeUploader()
            responses.addLast(
                429 to
                    """{"code":"RATE_LIMITED","message":"限流","data":null,"traceId":"t","retryAfterSec":90}"""
                        .encodeToByteArray(),
            )
            val result = real { uploader.upload(ByteArray(8)) }
            val rejected = result as Uploader.UploadResult.Rejected
            assertEquals(429, rejected.httpCode)
            assertEquals(90L, rejected.retryAfterSec)
            assertEquals("RATE_LIMITED", rejected.code)
        }

    @Test
    fun `非法响应归Transient`() =
        runTest {
            val uploader = makeUploader()
            responses.addLast(503 to "not-json".encodeToByteArray())
            val result = real { uploader.upload(ByteArray(8)) }
            assertTrue(result is Uploader.UploadResult.Transient)
            assertEquals(503, (result as Uploader.UploadResult.Transient).httpCode)
        }

    @Test
    fun `网络异常归Transient`() =
        runTest {
            val uploader =
                Uploader(
                    endpoint = "http://t/v1",
                    tokenGateway = FixedTokenGateway("t"),
                    client =
                        HttpClient(
                            MockEngine { _ -> throw IllegalStateException("断网") },
                        ),
                )
            val result = real { uploader.upload(ByteArray(8)) }
            assertTrue(result is Uploader.UploadResult.Transient)
            assertNull((result as Uploader.UploadResult.Transient).httpCode)
        }
}
