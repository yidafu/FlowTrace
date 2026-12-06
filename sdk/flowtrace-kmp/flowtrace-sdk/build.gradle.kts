import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.jetbrains.kotlin.gradle.plugin.mpp.apple.XCFramework

// KMP 核心 SDK 单模块（05 §1.2）：commonMain 单实现双端 + androidMain/iosMain 平台 actual
plugins {
    alias(libs.plugins.kotlinMultiplatform)
    alias(libs.plugins.androidLibrary)
    alias(libs.plugins.kotlinSerialization)
    alias(libs.plugins.wire)
    alias(libs.plugins.sqldelight)
    alias(libs.plugins.ktlint)
    `maven-publish` // publishLibraryVariants 发布 AAR（05 §12）
}

group = "dev.yidafu.flowtrace"
version = "0.1.0"

kotlin {
    // 全目标统一 opt-in：kotlin.time.Clock/Instant（2.2 experimental）等
    compilerOptions {
        freeCompilerArgs.add("-opt-in=kotlin.time.ExperimentalTime")
        freeCompilerArgs.add("-opt-in=kotlinx.coroutines.ExperimentalCoroutinesApi")
        freeCompilerArgs.add("-opt-in=kotlinx.cinterop.ExperimentalForeignApi")
    }

    androidTarget {
        publishLibraryVariants("release")
        compilerOptions {
            jvmTarget.set(JvmTarget.JVM_17)
        }
    }
    iosArm64()
    iosSimulatorArm64()
    iosX64()

    // FlowtraceKit：static framework（05 §10.8）。
    // 注：KGP export() 只接受依赖模块标记；单模块工程的 own public API 本就全部进 ObjC 头文件，
    // 「仅导出门面包」的效果由公共 API 集中在 dev.yidafu.flowtrace.sdk 门面 + 平台实现收窄到 internal 实现
    val flowtraceKit = XCFramework("FlowtraceKit")
    listOf(iosArm64(), iosSimulatorArm64(), iosX64()).forEach { target ->
        target.binaries.framework {
            baseName = "FlowtraceKit"
            isStatic = true
            flowtraceKit.add(this)
        }
    }

    sourceSets {
        commonMain.dependencies {
            implementation(libs.kotlinx.coroutines.core)
            implementation(libs.kotlinx.serialization.json)
            implementation(libs.wire.runtime)
            implementation(libs.sqldelight.coroutines)
            implementation(libs.ktor.client.core)
        }
        androidMain.dependencies {
            implementation(libs.ktor.client.okhttp)
            implementation(libs.sqldelight.android.driver)
            implementation(libs.androidx.work)
            implementation(libs.androidx.lifecycle.process)
        }
        iosMain.dependencies {
            implementation(libs.ktor.client.darwin)
            implementation(libs.sqldelight.native.driver)
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation(libs.kotlinx.coroutines.test)
            implementation(libs.ktor.client.mock)
        }
    }
}

android {
    namespace = "dev.yidafu.flowtrace.sdk"
    compileSdk = 36
    defaultConfig {
        minSdk = 24
    }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    testOptions {
        unitTests.all { test ->
            // golden vectors 仓库根注入（androidUnitTest 读 proto/testdata 对拍，02 §8）
            test.systemProperty("flowtrace.repo.root", rootProject.file("../..").absolutePath)
        }
    }
}

// Wire 直接消费仓库根目录 proto/（05 §6.3；从工程根 sdk/flowtrace-kmp 出发 ../../ 即仓库根）
wire {
    sourcePath {
        srcDir(rootProject.file("../../proto"))
        include("trace.proto") // trace_message.proto（internal v1，Kafka 内部消息）不进 SDK
    }
    // KMP 工程：生成 Kotlin 进 commonMain（sint64 zigzag / uint32 均支持，JVM option 被忽略）
    kotlin {}
}

// Wire/SQLDelight 插件自动把生成源注册进 commonMain（生成物在 build/，不入库、不参与 ktlint）
sqldelight {
    databases {
        create("FlowtraceQueue") {
            packageName.set("dev.yidafu.flowtrace.sdk.queue.db")
            // 同步生成 + 仓储层 withContext(ioDispatcher) 包裹：事务块内无挂起点，
            // sqlite 线程本地事务在单线程块内安全（async 生成 + 调度器跳线程有跨线程事务风险）
        }
    }
}

// 生成代码兜底排除（防个别任务直接扫 build/）
ktlint {
    filter {
        exclude("**/generated/**")
    }
}
