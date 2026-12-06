package dev.yidafu.flowtrace

import com.facebook.react.bridge.Promise
import com.facebook.react.bridge.ReactApplicationContext
import dev.yidafu.flowtrace.sdk.FlowtraceClient
import dev.yidafu.flowtrace.sdk.FlowtraceEvent
import dev.yidafu.flowtrace.sdk.config.FlowtraceConfig
import dev.yidafu.flowtrace.sdk.inspect.PointQueryFilter
import dev.yidafu.flowtrace.sdk.inspect.fromJson
import dev.yidafu.flowtrace.sdk.inspect.toJson
import dev.yidafu.flowtrace.sdk.platform.FlowtraceClientFactory
import dev.yidafu.flowtrace.sdk.transport.AuthTokenGateway
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * RN turbo-module 转发薄壳（05 §2.4，决策 D21 桥最小面）：控制面/事件/只读查询转发到 KMP core，
 * 轨迹点流与批字节全程原生不过桥。复杂类型一律 JSON 字符串过界。
 */
class FlowtraceModule(
  reactContext: ReactApplicationContext,
) : NativeFlowtraceSpec(reactContext) {

  /** 模块级 scope：Promise 异步与事件转发（invalidate 时随模块取消）。 */
  private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

  @Volatile private var client: FlowtraceClient? = null

  @Volatile private var eventClosable: AutoCloseable? = null

  // ===== token 桥（§2.5）：requestId → 挂起续体；resolveToken 从 JS 侧唤醒 =====
  private val pendingTokens = ConcurrentHashMap<String, kotlinx.coroutines.CancellableContinuation<String>>()
  private val tokenReqSeq = AtomicLong(0)

  private val json = Json { encodeDefaults = false }

  /** 桥接 token 网关（§2.5）：发 token-request 事件 → JS tokenProvider → resolveToken 回应。 */
  private inner class BridgeTokenGateway : AuthTokenGateway {
    override suspend fun token(forceRefresh: Boolean): String {
      val requestId = tokenReqSeq.incrementAndGet().toString()
      return withTimeout(TOKEN_TIMEOUT_MS) {
        suspendCancellableCoroutine { cont ->
          pendingTokens[requestId] = cont
          emitEvent("token-request", buildJsonObject { put("requestId", requestId) }.toString())
          cont.invokeOnCancellation { pendingTokens.remove(requestId) }
        }
      }
    }
  }

  /** 重建 client（重复 createFlowTrace）：先停旧实例与事件订阅，再按新配置装配。 */
  private suspend fun rebuildClient(configJson: String): FlowtraceClient {
    eventClosable?.close()
    eventClosable = null
    client?.stop()
    val config = FlowtraceConfig.fromJson(configJson)
    val created = FlowtraceClientFactory.create(reactApplicationContext, config, BridgeTokenGateway())
    client = created
    eventClosable = created.on { event -> forwardEvent(event) }
    return created
  }

  /** sealed FlowtraceEvent → {type, json}（7 变体手写映射；可空可选键 null 时省略）。 */
  private fun forwardEvent(event: FlowtraceEvent) {
    val (type, payload) =
      when (event) {
        is FlowtraceEvent.Status ->
          "status" to
            buildJsonObject {
              put("started", event.started)
              put("authorization", event.authorization)
            }
        is FlowtraceEvent.QueueDepth ->
          "queue-depth" to
            buildJsonObject {
              put("depth", event.depth)
              val oldest = event.oldestPendingMs
              put("oldestPendingMs", if (oldest != null) JsonPrimitive(oldest) else JsonNull)
            }
        is FlowtraceEvent.Upload -> {
          val obj =
            buildJsonObject {
              put("channel", event.channel)
              put("ok", event.ok)
              put("points", event.points)
              put("attempts", event.attempts)
              if (event.nextIntervalSec != null) put("nextIntervalSec", event.nextIntervalSec)
            }
          "upload" to obj
        }
        is FlowtraceEvent.Mode ->
          "mode" to
            buildJsonObject {
              put("mode", event.mode)
              put("reason", event.reason)
            }
        is FlowtraceEvent.Geofence ->
          "geofence" to
            buildJsonObject {
              put("id", event.id)
              put("event", event.event)
              put("tsMs", event.tsMs)
            }
        is FlowtraceEvent.Error ->
          "error" to
            buildJsonObject {
              put("code", event.code)
              put("message", event.message)
              put("fatal", event.fatal)
            }
        is FlowtraceEvent.TokenRequest ->
          // 桥内部事件由 JS 门面消费，但仍需过桥送达门面
          "token-request" to
            buildJsonObject {
              put("requestId", event.requestId)
            }
      }
    emitEvent(type, payload.toString()) // JsonObject → JSON 字符串过桥
  }

  private fun emitEvent(type: String, payloadJson: String) {
    // codegen EventEmitter 载荷为 ReadableMap（JS 收到 {type, payload} 对象）
    val map = com.facebook.react.bridge.Arguments.createMap()
    map.putString("type", type)
    map.putString("payload", payloadJson)
    emitOnEvent(map)
  }

  private inline fun <T> bridged(promise: Promise, crossinline body: suspend () -> T) {
    scope.launch {
      try {
        promise.resolve(body())
      } catch (e: CancellationException) {
        throw e
      } catch (e: Exception) {
        promise.reject(ERR_FLOWTRACE, e.message, e)
      }
    }
  }

  // ===== 控制面（05 §2.4 桥面方法表）=====

  override fun initialize(configJson: String, promise: Promise) {
    bridged(promise) {
      rebuildClient(configJson)
      null
    }
  }

  override fun start(sessionId: String?, taskId: String?, promise: Promise) {
    bridged(promise) {
      val c = requireClient()
      // FGS 失败不阻塞采集（未授权前台定位等场景），只发 error 事件
      runCatching { FlowtraceClientFactory.startForeground(reactApplicationContext) }
        .onFailure { emitError("FGS_START", it.message ?: "前台服务启动失败") }
      c.start(FlowtraceClient.StartOpts(sessionId, taskId))
      FlowtraceClientFactory.scheduleBackfill(reactApplicationContext)
      null
    }
  }

  override fun stop(promise: Promise) {
    bridged(promise) {
      requireClient().stop()
      FlowtraceClientFactory.stopForeground(reactApplicationContext)
      null
    }
  }

  override fun addGeofence(jsonStr: String, promise: Promise) {
    bridged(promise) {
      val obj = json.parseToJsonElement(jsonStr).jsonObjectSafe()
      requireClient().addGeofence(
        id = obj.stringOrNull("id") ?: throw IllegalArgumentException("id 必填"),
        latQ = obj.longOrNull("latQ") ?: throw IllegalArgumentException("latQ 必填"),
        lngQ = obj.longOrNull("lngQ") ?: throw IllegalArgumentException("lngQ 必填"),
        radiusM = obj.intOrNull("radiusM") ?: throw IllegalArgumentException("radiusM 必填"),
      )
      null
    }
  }

  override fun removeGeofence(fenceId: String, promise: Promise) {
    bridged(promise) {
      requireClient().removeGeofence(fenceId)
      null
    }
  }

  override fun flush(channel: String?, force: Boolean?, promise: Promise) {
    bridged(promise) {
      requireClient().flush(channel ?: "realtime", force ?: false)
      null
    }
  }

  override fun purgePending(promise: Promise) {
    bridged(promise) { requireClient().purgePending() }
  }

  override fun purgeAll(promise: Promise) {
    bridged(promise) { requireClient().purgeAll() }
  }

  // ===== 只读诊断查询（管理面例外，§2.3；JSON 助手见 KMP InspectJson.kt）=====

  override fun getDiagnostics(promise: Promise) {
    bridged(promise) { requireClient().getDiagnostics().toJson() }
  }

  override fun inspectQueryPoints(filterJson: String, promise: Promise) {
    bridged(promise) {
      val filter = PointQueryFilter.fromJson(filterJson)
      requireClient().inspect.queryPoints(filter).toJson()
    }
  }

  override fun getPoint(pointId: String, promise: Promise) {
    bridged(promise) {
      requireClient().inspect.getPoint(pointId)?.toJson() ?: NULL_SENTINEL
    }
  }

  override fun getBatch(batchId: String, promise: Promise) {
    bridged(promise) {
      requireClient().inspect.getBatch(batchId)?.toJson() ?: NULL_SENTINEL
    }
  }

  override fun getQueueStats(promise: Promise) {
    bridged(promise) { requireClient().inspect.getQueueStats().toJson() }
  }

  // ===== token 桥回应（§2.5）=====

  override fun resolveToken(requestId: String, token: String?) {
    val cont = pendingTokens.remove(requestId) ?: return
    if (token != null) {
      cont.resume(token)
    } else {
      // provider 失败：按网关异常处理 → Uploader 记失败进退避
      cont.resumeWithException(IllegalStateException("token provider 失败"))
    }
  }

  // ===== 仅 iOS 的宿主桥（Android no-op）=====

  override fun iosRegisterBackgroundTasks(promise: Promise) {
    promise.resolve(false)
  }

  override fun iosHandleLaunchOptions(jsonStr: String, promise: Promise) {
    promise.resolve(false)
  }

  // ===== 生命周期 =====

  override fun invalidate() {
    scope.cancel()
    eventClosable?.close()
    eventClosable = null
    client = null
    pendingTokens.clear()
    super.invalidate()
  }

  private fun requireClient(): FlowtraceClient = client ?: throw IllegalStateException("Flowtrace 尚未 initialize")

  private fun emitError(code: String, message: String) {
    emitEvent("error", buildJsonObject { put("code", code); put("message", message); put("fatal", false) }.toString())
  }

  private fun JsonElement.jsonObjectSafe(): JsonObject =
    this as? JsonObject ?: throw IllegalArgumentException("入参须为 JSON 对象")

  private fun JsonObject.stringOrNull(key: String): String? {
    val e = this[key] as? JsonPrimitive ?: return null
    return if (e is JsonNull) null else e.content
  }

  private fun JsonObject.longOrNull(key: String): Long? {
    val e = this[key] as? JsonPrimitive ?: return null
    return e.content.toLongOrNull()
  }

  private fun JsonObject.intOrNull(key: String): Int? {
    val e = this[key] as? JsonPrimitive ?: return null
    return e.content.toIntOrNull()
  }

  companion object {
    const val NAME = NativeFlowtraceSpec.NAME
    private const val ERR_FLOWTRACE = "FLOWTRACE_ERROR"
    private const val NULL_SENTINEL = "null"
    private const val TOKEN_TIMEOUT_MS = 15_000L // §2.5：超时按上报失败进退避
  }
}
