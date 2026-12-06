package dev.yidafu.flowtrace.sdk.system

import io.ktor.client.HttpClient

/**
 * 平台默认 HTTP 客户端工厂（05 §6.1：Android okhttp / iOS darwin 引擎）。
 * expect/actual；测试注入 MockEngine，不经此处。
 */
expect fun defaultHttpClient(): HttpClient
