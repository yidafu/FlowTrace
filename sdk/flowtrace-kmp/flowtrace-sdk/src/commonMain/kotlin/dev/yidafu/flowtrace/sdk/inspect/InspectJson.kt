package dev.yidafu.flowtrace.sdk.inspect

import dev.yidafu.flowtrace.sdk.Diagnostics
import kotlinx.serialization.json.Json

/**
 * 桥面 JSON 助手（05 §2.3/§2.4）：RN iOS 壳（ObjC）序列化 K/N 集合类型繁琐，
 * 统一在 KMP 侧出 JSON 字符串（成员扩展经 K/N 导出为 ObjC 实例方法）；Android 壳与原生宿主同样复用。
 * 编码口径：encodeDefaults=false（缺省字段省略）、枚举按名称（LocalPointStatus）。
 */
private val bridgeJson = Json { encodeDefaults = false }

/** 从 JSON 字符串解析查询过滤器（RN 壳 inspectQueryPoints 入参透传）。 */
fun PointQueryFilter.Companion.fromJson(raw: String): PointQueryFilter = bridgeJson.decodeFromString(PointQueryFilter.serializer(), raw)

/** 点分页结果 → JSON 字符串。 */
fun PointPageResult.toJson(): String = bridgeJson.encodeToString(PointPageResult.serializer(), this)

/** 本地点行 → JSON 字符串。 */
fun LocalPointRow.toJson(): String = bridgeJson.encodeToString(LocalPointRow.serializer(), this)

/** 本地批行 → JSON 字符串。 */
fun LocalBatchRow.toJson(): String = bridgeJson.encodeToString(LocalBatchRow.serializer(), this)

/** 队列统计 → JSON 字符串。 */
fun QueueStats.toJson(): String = bridgeJson.encodeToString(QueueStats.serializer(), this)

/** 诊断 → JSON 字符串（attemptsHistogram 等 K/N 集合不在壳层展开）。 */
fun Diagnostics.toJson(): String = bridgeJson.encodeToString(Diagnostics.serializer(), this)
