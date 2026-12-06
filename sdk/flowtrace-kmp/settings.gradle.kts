// FlowTrace KMP 核心 SDK：独立 Gradle 工程（05 §1.2），协议事实源在仓库根目录 proto/
rootProject.name = "flowtrace-kmp"

pluginManagement {
    repositories {
        // 国内加速：腾讯云 Maven 镜像优先（与 backend 约定一致，换官方源需同步改三处）
        maven("https://mirrors.cloud.tencent.com/nexus/repository/maven-public/")
        gradlePluginPortal()
        mavenCentral()
        google()
    }
}

dependencyResolutionManagement {
    repositories {
        maven("https://mirrors.cloud.tencent.com/nexus/repository/maven-public/")
        mavenCentral()
        google()
    }
}

include(":flowtrace-sdk")
