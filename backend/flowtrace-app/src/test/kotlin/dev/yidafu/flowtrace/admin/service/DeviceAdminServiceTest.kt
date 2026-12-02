package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.shared.cache.DeviceStatusCache
import dev.yidafu.flowtrace.shared.model.DeviceStatus
import dev.yidafu.flowtrace.shared.persistence.repository.AuditActions
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import dev.yidafu.flowtrace.shared.persistence.repository.DeviceRepository
import dev.yidafu.flowtrace.shared.persistence.repository.DeviceRow
import dev.yidafu.flowtrace.shared.web.CursorCodec
import org.mockito.Mockito
import org.mockito.Mockito.`when`
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** 设备管理业务：幂等注册、归属冲突、缓存失效与审计分支。 */
class DeviceAdminServiceTest {
    private val devices: DeviceRepository = Mockito.mock(DeviceRepository::class.java)
    private val cache: DeviceStatusCache = Mockito.mock(DeviceStatusCache::class.java)
    private val audit: AuditLogRepository = Mockito.mock(AuditLogRepository::class.java)
    private val codec = CursorCodec()
    private val service = DeviceAdminService(devices, cache, audit, codec)

    private val row =
        DeviceRow(
            deviceId = "dev-1",
            userId = "u-1",
            platform = "android",
            appVersion = null,
            sdkVersion = null,
            status = DeviceStatus.ACTIVE,
            lastSeenAt = null,
            createdAt = Instant.parse("2026-11-21T00:00:00Z"),
        )

    /** Mockito 的 matcher 经 Kotlin 非空参数会触发 Intrinsics 空检查，这里直接看调用记录。 */
    private fun appendCalls(): List<org.mockito.invocation.Invocation> =
        Mockito.mockingDetails(audit).invocations.filter { it.method.name == "append" }

    @Test
    fun `状态变更失效缓存并写禁用审计`() {
        `when`(devices.findById("dev-1")).thenReturn(row)
        `when`(devices.updateStatus("dev-1", DeviceStatus.DISABLED)).thenReturn(1)

        val result = service.updateStatus("dev-1", DeviceStatus.DISABLED, "u-admin")

        assertTrue(result is DeviceAdminService.UpdateResult.Updated)
        Mockito.verify(cache).invalidate("dev-1")
        val call = appendCalls().single()
        assertEquals("u-admin", call.arguments[0])
        assertEquals(AuditActions.DEVICE_DISABLE, call.arguments[1])
        assertEquals("dev-1", call.arguments[2])
    }

    @Test
    fun `同状态不写库不写审计`() {
        `when`(devices.findById("dev-1")).thenReturn(row)
        assertEquals(DeviceAdminService.UpdateResult.Unchanged, service.updateStatus("dev-1", DeviceStatus.ACTIVE, "u-admin"))
        Mockito.verifyNoInteractions(cache, audit)
        Mockito.verify(devices, Mockito.never()).updateStatus("dev-1", DeviceStatus.ACTIVE)
    }

    @Test
    fun `设备归属其他用户时预注册冲突`() {
        `when`(devices.findById("dev-1")).thenReturn(row.copy(userId = "u-2"))
        assertEquals(
            DeviceAdminService.RegisterResult.Conflict,
            service.register("dev-1", "u-1", "android", actor = "tester"),
        )
        assertTrue(Mockito.mockingDetails(devices).invocations.none { it.method.name == "registerIfAbsent" })
    }

    @Test
    fun `列表多取一条时给出 nextCursor`() {
        val second = row.copy(deviceId = "dev-2")
        `when`(devices.list(null, null, 2, null)).thenReturn(listOf(row, second))
        val page = service.list(null, null, 1, null)
        assertEquals(1, page.devices.size)
        assertTrue(page.hasMore)
        assertEquals("dev-1", codec.decode(page.nextCursor!!, dev.yidafu.flowtrace.admin.dto.DeviceCursor::class.java).deviceId)
    }
}
