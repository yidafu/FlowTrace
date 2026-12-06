package dev.yidafu.flowtrace.sdk.system

import io.ktor.client.HttpClient
import io.ktor.client.engine.okhttp.OkHttp

/** Android 默认引擎：okhttp（05 §6.1）。不装 ContentEncoding 插件——gzip 由 Uploader 手动控制。 */
actual fun defaultHttpClient(): HttpClient = HttpClient(OkHttp)
