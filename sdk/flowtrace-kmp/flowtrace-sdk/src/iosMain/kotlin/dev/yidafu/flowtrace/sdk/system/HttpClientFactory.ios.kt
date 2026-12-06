package dev.yidafu.flowtrace.sdk.system

import io.ktor.client.HttpClient
import io.ktor.client.engine.darwin.Darwin

/** iOS 默认引擎：darwin（NSURLSession 封装；后台 URLSession 补传由 iosMain 专项类承载，§10.6）。 */
actual fun defaultHttpClient(): HttpClient = HttpClient(Darwin)
