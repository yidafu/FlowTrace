package dev.yidafu.flowtrace.sdk.location

/**
 * 定位引擎注册表（05 §8.3，D23）。
 *
 * 自注册：vendor 模块经 Jetpack App Startup `Initializer` 启动时调用 [register]；
 * 解析顺序：`config.locationProvider` 显式指定 > Registry 首个自注册引擎 > 平台缺省引擎。
 * 显式指定指向未选装引擎 → 返回的 Resolution.error 非空（宿主发 error(fatal=false) 并走降级链）。
 */
object LocationEngineRegistry {
    private val factories = mutableListOf<Pair<String, () -> LocationEngine>>()

    /** vendor 模块/App Startup 注册引擎工厂（同 id 重复注册以后者为准）。 */
    fun register(
        engineId: String,
        factory: () -> LocationEngine,
    ) {
        factories.removeAll { it.first == engineId }
        factories.add(engineId to factory)
    }

    fun registeredIds(): List<String> = factories.map { it.first }

    fun reset() = factories.clear()

    /**
     * 解析最终引擎。[explicit] 为配置 locationProvider（"auto" 表示不显式指定）；
     * [platformDefault] 为平台缺省引擎工厂（LocationManager / CoreLocation）。
     */
    fun resolve(
        explicit: String,
        platformDefault: () -> LocationEngine,
    ): Resolution =
        when {
            explicit != "auto" && factories.any { it.first == explicit } ->
                Resolution(factories.first { it.first == explicit }.second(), error = null)

            explicit != "auto" ->
                // 显式指定未选装：可诊断错误 + 平台缺省兜底（§8.3 配置错误可诊断）
                Resolution(platformDefault(), error = "locationProvider '$explicit' 未选装，回退平台缺省引擎")

            factories.isNotEmpty() ->
                Resolution(factories.first().second(), error = null)

            else -> Resolution(platformDefault(), error = null)
        }

    data class Resolution(
        val engine: LocationEngine,
        val error: String?,
    )
}
