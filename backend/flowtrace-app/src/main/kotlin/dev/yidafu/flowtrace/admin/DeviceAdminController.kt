package dev.yidafu.flowtrace.admin

import dev.yidafu.flowtrace.admin.dto.DeviceListResponse
import dev.yidafu.flowtrace.admin.dto.DeviceResponse
import dev.yidafu.flowtrace.admin.dto.RegisterDeviceRequest
import dev.yidafu.flowtrace.admin.dto.UpdateDeviceStatusRequest
import dev.yidafu.flowtrace.admin.service.DeviceAdminService
import dev.yidafu.flowtrace.shared.model.DeviceStatus
import dev.yidafu.flowtrace.shared.web.ApiErrorCode
import dev.yidafu.flowtrace.shared.web.ApiResult
import dev.yidafu.flowtrace.shared.web.InvalidCursorException
import dev.yidafu.flowtrace.shared.web.apiError
import dev.yidafu.flowtrace.shared.web.apiOk
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController

/**
 * 设备管理控制器（docs/design/04-api.md §5，scope=trace:admin）。
 *
 * 权限由前置网关保证；[actor] 取网关注入的 X-User-Id，仅用于审计，
 * 不作为设备归属来源（预注册的 userId 必须来自请求体，防串号）。
 */
@RestController
@RequestMapping("/v1/admin/devices")
class DeviceAdminController(
    private val service: DeviceAdminService,
) {
    /** 设备列表：GET /v1/admin/devices?userId=&status=&cursor= */
    @GetMapping
    fun listDevices(
        @RequestParam("userId", required = false) userId: String?,
        @RequestParam("status", required = false) status: String?,
        @RequestParam("limit", defaultValue = "100") limit: Int,
        @RequestParam("cursor", required = false) cursor: String?,
    ): ApiResult<DeviceListResponse> {
        if (limit !in 1..MAX_LIMIT) return badRequest("limit 必须在 1..$MAX_LIMIT 之间")
        val parsedStatus =
            if (status == null) {
                null
            } else {
                DeviceStatus.entries.firstOrNull { it.name.equals(status, ignoreCase = true) }
                    ?: return badRequest("status 必须是 ACTIVE/DEGRADED/SUSPENDED/DISABLED")
            }
        val page =
            try {
                service.list(userId, parsedStatus, limit, cursor)
            } catch (ex: InvalidCursorException) {
                return badRequest(ex.message ?: "非法分页游标")
            }
        return apiOk(page)
    }

    /** 预注册设备：POST /v1/admin/devices（未注册设备首次合法上报也会自动注册为 ACTIVE，成功路径写审计）。 */
    @PostMapping
    fun registerDevice(
        @RequestBody request: RegisterDeviceRequest,
        @RequestHeader("X-User-Id", required = false) actor: String?,
    ): ApiResult<DeviceResponse> {
        if (request.deviceId.isBlank() || request.deviceId.length > MAX_ID_LEN) return badRequest("deviceId 非法")
        if (request.userId.isBlank() || request.userId.length > MAX_ID_LEN) return badRequest("userId 非法")
        if (request.platform.lowercase() !in setOf("android", "ios")) return badRequest("platform 必须是 android 或 ios")
        val operator = actor?.takeIf { it.isNotBlank() } ?: "system:admin"
        return when (val result = service.register(request.deviceId, request.userId, request.platform.lowercase(), operator)) {
            is DeviceAdminService.RegisterResult.Conflict ->
                apiError(HttpStatus.CONFLICT, ApiErrorCode.CONFLICT, "设备已绑定其他用户")

            is DeviceAdminService.RegisterResult.Ok -> {
                val status = if (result.created) HttpStatus.CREATED else HttpStatus.OK
                apiOk(status, DeviceResponse.of(result.device))
            }
        }
    }

    /** 状态变更：PATCH /v1/admin/devices/{deviceId}（同时失效 ingest 状态缓存并写审计）。 */
    @PatchMapping("/{deviceId}")
    fun updateDeviceStatus(
        @PathVariable("deviceId") deviceId: String,
        @RequestBody request: UpdateDeviceStatusRequest,
        @RequestHeader("X-User-Id", required = false) actor: String?,
    ): ApiResult<DeviceResponse> {
        val status =
            DeviceStatus.entries.firstOrNull { it.name.equals(request.status, ignoreCase = true) }
                ?: return badRequest("status 必须是 ACTIVE/DEGRADED/SUSPENDED/DISABLED")
        val operator = actor?.takeIf { it.isNotBlank() } ?: "system:admin"
        return when (val result = service.updateStatus(deviceId, status, operator)) {
            DeviceAdminService.UpdateResult.NotFound ->
                apiError(HttpStatus.NOT_FOUND, ApiErrorCode.NOT_FOUND, "设备不存在: $deviceId")

            DeviceAdminService.UpdateResult.Unchanged -> {
                val row =
                    service.findById(deviceId)
                        ?: return apiError(HttpStatus.NOT_FOUND, ApiErrorCode.NOT_FOUND, "设备不存在: $deviceId")
                apiOk(DeviceResponse.of(row))
            }

            is DeviceAdminService.UpdateResult.Updated -> apiOk(DeviceResponse.of(result.device))
        }
    }

    private fun <T> badRequest(message: String): ApiResult<T> = apiError(HttpStatus.BAD_REQUEST, ApiErrorCode.VALIDATION_ERROR, message)

    private companion object {
        const val MAX_LIMIT = 500
        const val MAX_ID_LEN = 64
    }
}
