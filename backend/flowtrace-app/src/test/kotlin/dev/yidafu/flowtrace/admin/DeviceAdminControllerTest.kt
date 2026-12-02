package dev.yidafu.flowtrace.admin

import dev.yidafu.flowtrace.admin.dto.DeviceListResponse
import dev.yidafu.flowtrace.admin.dto.DeviceResponse
import dev.yidafu.flowtrace.admin.service.DeviceAdminService
import dev.yidafu.flowtrace.shared.model.DeviceStatus
import dev.yidafu.flowtrace.shared.persistence.repository.DeviceRow
import org.mockito.Mockito
import org.mockito.Mockito.`when`
import org.springframework.http.MediaType
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import org.springframework.test.web.servlet.patch
import org.springframework.test.web.servlet.post
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import java.time.Instant
import kotlin.test.Test

/** 设备管理控制器契约（04 §5）：参数校验、状态映射、409/404。 */
class DeviceAdminControllerTest {
    private val service: DeviceAdminService = Mockito.mock(DeviceAdminService::class.java)
    private val mockMvc: MockMvc =
        MockMvcBuilders
            .standaloneSetup(DeviceAdminController(service))
            .setControllerAdvice(
                dev.yidafu.flowtrace.shared.web
                    .GlobalExceptionHandler(),
            ).build()

    private val row =
        DeviceRow(
            deviceId = "dev-1",
            userId = "u-1",
            platform = "android",
            appVersion = "1.0",
            sdkVersion = "1.0",
            status = DeviceStatus.ACTIVE,
            lastSeenAt = Instant.parse("2026-11-22T00:00:00Z"),
            createdAt = Instant.parse("2026-11-21T00:00:00Z"),
        )

    @Test
    fun `设备列表成功返回统一信封`() {
        `when`(service.list(null, null, 10, null)).thenReturn(DeviceListResponse(listOf(DeviceResponse.of(row)), null, false))
        mockMvc
            .get("/v1/admin/devices") {
                param("limit", "10")
            }.andExpect {
                status { isOk() }
                jsonPath("$.code") { value("OK") }
                jsonPath("$.data.devices[0].deviceId") { value("dev-1") }
                jsonPath("$.data.devices[0].status") { value("ACTIVE") }
            }
    }

    @Test
    fun `非法状态与超限 limit 返回 400`() {
        mockMvc
            .get("/v1/admin/devices") {
                param("status", "BANANA")
            }.andExpect {
                status { isBadRequest() }
                jsonPath("$.code") { value("VALIDATION_ERROR") }
            }
        mockMvc
            .get("/v1/admin/devices") {
                param("limit", "501")
            }.andExpect { status { isBadRequest() } }
    }

    @Test
    fun `预注册成功返回 201 且冲突返回 409`() {
        `when`(service.register("dev-1", "u-1", "android", "system:admin")).thenReturn(DeviceAdminService.RegisterResult.Ok(row, true))
        val body = """{"deviceId":"dev-1","userId":"u-1","platform":"android"}"""
        mockMvc
            .post("/v1/admin/devices") {
                contentType = MediaType.APPLICATION_JSON
                content = body
            }.andExpect {
                status { isCreated() }
                jsonPath("$.data.userId") { value("u-1") }
            }

        `when`(service.register("dev-1", "u-1", "android", "system:admin")).thenReturn(DeviceAdminService.RegisterResult.Conflict)
        mockMvc
            .post("/v1/admin/devices") {
                contentType = MediaType.APPLICATION_JSON
                content = body
            }.andExpect {
                status { isConflict() }
                jsonPath("$.code") { value("CONFLICT") }
            }
    }

    @Test
    fun `非法 platform 返回 400`() {
        mockMvc
            .post("/v1/admin/devices") {
                contentType = MediaType.APPLICATION_JSON
                content = """{"deviceId":"dev-1","userId":"u-1","platform":"web"}"""
            }.andExpect { status { isBadRequest() } }
    }

    @Test
    fun `状态变更 200 与设备不存在 404`() {
        val disabled = row.copy(status = DeviceStatus.DISABLED)
        `when`(service.updateStatus("dev-1", DeviceStatus.DISABLED, "system:admin"))
            .thenReturn(DeviceAdminService.UpdateResult.Updated(disabled))
        mockMvc
            .patch("/v1/admin/devices/dev-1") {
                contentType = MediaType.APPLICATION_JSON
                content = """{"status":"DISABLED"}"""
            }.andExpect {
                status { isOk() }
                jsonPath("$.data.status") { value("DISABLED") }
            }

        `when`(service.updateStatus("dev-x", DeviceStatus.DISABLED, "system:admin"))
            .thenReturn(DeviceAdminService.UpdateResult.NotFound)
        mockMvc
            .patch("/v1/admin/devices/dev-x") {
                contentType = MediaType.APPLICATION_JSON
                content = """{"status":"DISABLED"}"""
            }.andExpect {
                status { isNotFound() }
                jsonPath("$.code") { value("NOT_FOUND") }
            }
    }

    @Test
    fun `同状态幂等分支回读真实行`() {
        `when`(service.updateStatus("dev-1", DeviceStatus.ACTIVE, "system:admin"))
            .thenReturn(DeviceAdminService.UpdateResult.Unchanged)
        `when`(service.findById("dev-1")).thenReturn(row)
        mockMvc
            .patch("/v1/admin/devices/dev-1") {
                contentType = MediaType.APPLICATION_JSON
                content = """{"status":"ACTIVE"}"""
            }.andExpect {
                status { isOk() }
                jsonPath("$.data.platform") { value("android") }
            }
    }
}
