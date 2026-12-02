package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.admin.dto.DeviceCursor
import dev.yidafu.flowtrace.admin.dto.DeviceListResponse
import dev.yidafu.flowtrace.admin.dto.DeviceResponse
import dev.yidafu.flowtrace.shared.cache.DeviceStatusCache
import dev.yidafu.flowtrace.shared.model.DeviceStatus
import dev.yidafu.flowtrace.shared.persistence.repository.AuditActions
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import dev.yidafu.flowtrace.shared.persistence.repository.DeviceRepository
import dev.yidafu.flowtrace.shared.persistence.repository.DeviceRow
import dev.yidafu.flowtrace.shared.web.CursorCodec
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import tools.jackson.module.kotlin.jacksonObjectMapper

/** 设备管理业务（04 §5）：列表、预注册、状态变更。 */
@Component
class DeviceAdminService(
    private val devices: DeviceRepository,
    private val statusCache: DeviceStatusCache,
    private val audit: AuditLogRepository,
    private val codec: CursorCodec,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    /** 设备列表：keyset 游标按 device_id 升序，取 limit+1 条判断 hasMore。 */
    fun list(
        userId: String?,
        status: DeviceStatus?,
        limit: Int,
        after: String?,
    ): DeviceListResponse {
        val cursor = after?.let { codec.decode(it, DeviceCursor::class.java) }
        val rows = devices.list(userId = userId, status = status, limit = limit + 1, afterDeviceId = cursor?.deviceId)
        val page = rows.take(limit)
        val nextCursor =
            if (rows.size > limit) codec.encode(DeviceCursor(page.last().deviceId)) else null
        return DeviceListResponse(page.map(DeviceResponse::of), nextCursor, rows.size > limit)
    }

    /** 同状态幂等分支回读真实行（不复用请求状态猜其它列）。 */
    fun findById(deviceId: String): DeviceRow? = devices.findById(deviceId)

    /** 注册结果：同设备同用户幂等；同设备不同用户是串号，必须拒绝。 */
    sealed interface RegisterResult {
        data class Ok(
            val device: DeviceRow,
            val created: Boolean,
        ) : RegisterResult

        data object Conflict : RegisterResult
    }

    /**
     * 预注册：先查归属再 insertIgnore，避免把已绑定其他用户的设备改绑。
     * 并发首次注册由 device 主键兜底（insertIgnore），返回真实状态而非假定 ACTIVE；
     * 插入后**回读比对归属**——「双方都不存在」的并发窗口里对手方可能先插入并赢得主键，
     * 此时回读行不属于请求的 userId，必须拒绝而不是把他人绑定当成注册成功返回。
     */
    fun register(
        deviceId: String,
        userId: String,
        platform: String,
        actor: String,
    ): RegisterResult {
        val existing = devices.findById(deviceId)
        if (existing != null && existing.userId != userId) return RegisterResult.Conflict
        val status = devices.registerIfAbsent(deviceId, userId, platform = platform)
        val row = devices.findById(deviceId) ?: return RegisterResult.Conflict
        if (row.userId != userId) return RegisterResult.Conflict
        if (existing == null) auditRegister(actor, deviceId, userId)
        return RegisterResult.Ok(row.copy(status = status), created = existing == null)
    }

    sealed interface UpdateResult {
        data object NotFound : UpdateResult

        data object Unchanged : UpdateResult

        data class Updated(
            val device: DeviceRow,
        ) : UpdateResult
    }

    /**
     * 状态变更顺序：落库 → 失效本进程缓存（ingest 立即生效）→ 审计。
     * 审计失败不能回滚已生效的状态变更，只记日志。
     */
    fun updateStatus(
        deviceId: String,
        status: DeviceStatus,
        actor: String,
    ): UpdateResult {
        val before = devices.findById(deviceId) ?: return UpdateResult.NotFound
        if (before.status == status) return UpdateResult.Unchanged
        val affected = devices.updateStatus(deviceId, status)
        if (affected == 0) return UpdateResult.NotFound
        statusCache.invalidate(deviceId)
        auditChange(actor, before.status, status, deviceId)
        return UpdateResult.Updated(before.copy(status = status))
    }

    /** 预注册审计（06 §6「所有管理动作写 audit_log」）；失败不能影响注册结果，只记日志。 */
    private fun auditRegister(
        actor: String,
        deviceId: String,
        userId: String,
    ) {
        try {
            audit.append(
                actor = actor,
                action = AuditActions.DEVICE_REGISTER,
                target = deviceId,
                detailJson = mapper.writeValueAsString(mapOf("userId" to userId)),
            )
        } catch (ex: Exception) {
            log.error("设备预注册审计写入失败 deviceId={} cause={}", deviceId, ex.message, ex)
        }
    }

    private fun auditChange(
        actor: String,
        before: DeviceStatus,
        after: DeviceStatus,
        deviceId: String,
    ) {
        val action =
            when (after) {
                DeviceStatus.SUSPENDED, DeviceStatus.DISABLED -> AuditActions.DEVICE_DISABLE
                DeviceStatus.ACTIVE -> AuditActions.DEVICE_ENABLE
                DeviceStatus.DEGRADED -> AuditActions.DEVICE_STATUS_CHANGE
            }
        val detail = mapper.writeValueAsString(mapOf("from" to before.name, "to" to after.name))
        try {
            audit.append(actor = actor, action = action, target = deviceId, detailJson = detail)
        } catch (ex: Exception) {
            log.error("设备状态审计写入失败 deviceId={} action={} cause={}", deviceId, action, ex.message, ex)
        }
    }

    private companion object {
        val mapper = jacksonObjectMapper()
    }
}
