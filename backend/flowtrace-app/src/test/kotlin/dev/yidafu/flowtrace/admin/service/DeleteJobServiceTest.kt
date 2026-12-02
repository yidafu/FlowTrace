package dev.yidafu.flowtrace.admin.service

import dev.yidafu.flowtrace.admin.config.AdminProperties
import dev.yidafu.flowtrace.shared.cache.LatestPositionStore
import dev.yidafu.flowtrace.shared.cache.OnlineUserIndex
import dev.yidafu.flowtrace.shared.cache.TombstoneStore
import dev.yidafu.flowtrace.shared.model.JobStatus
import dev.yidafu.flowtrace.shared.model.JobType
import dev.yidafu.flowtrace.shared.persistence.repository.AuditActions
import dev.yidafu.flowtrace.shared.persistence.repository.AuditLogRepository
import dev.yidafu.flowtrace.shared.persistence.repository.DirtyDayRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRepository
import dev.yidafu.flowtrace.shared.persistence.repository.JobRow
import dev.yidafu.flowtrace.shared.persistence.repository.TraceBatchRepository
import dev.yidafu.flowtrace.shared.persistence.repository.TracePointRepository
import dev.yidafu.flowtrace.shared.persistence.repository.TraceSegmentRepository
import kotlinx.coroutines.runBlocking
import org.mockito.Mockito
import org.mockito.Mockito.`when`
import org.mockito.invocation.Invocation
import java.time.Duration
import java.time.Instant
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** 删除作业：墓碑 → 逐天删点段（每天独立进度）→ Redis 清理 → 审计 → DONE。 */
class DeleteJobServiceTest {
    /** Kotlin 非空参数不接受 Mockito matcher 返回的 null，用默认应答按方法名回传入参。 */
    private val jobs: JobRepository =
        Mockito.mock(JobRepository::class.java) { invocation ->
            if (invocation.method.name == "insert") invocation.arguments[0] else Mockito.RETURNS_DEFAULTS.answer(invocation)
        }
    private val points: TracePointRepository = Mockito.mock(TracePointRepository::class.java)
    private val segments: TraceSegmentRepository = Mockito.mock(TraceSegmentRepository::class.java)
    private val batches: TraceBatchRepository = Mockito.mock(TraceBatchRepository::class.java)
    private val dirtyDays: DirtyDayRepository = Mockito.mock(DirtyDayRepository::class.java)
    private val positions: LatestPositionStore = Mockito.mock(LatestPositionStore::class.java)
    private val userIndex: OnlineUserIndex = Mockito.mock(OnlineUserIndex::class.java)
    private val tombstone: TombstoneStore = Mockito.mock(TombstoneStore::class.java)
    private val audit: AuditLogRepository = Mockito.mock(AuditLogRepository::class.java)
    private val properties = AdminProperties()

    private val service =
        DeleteJobService(jobs, points, segments, batches, dirtyDays, positions, userIndex, tombstone, audit, properties)

    @AfterTest
    fun tearDown() = service.close()

    private fun calls(
        mock: Any,
        name: String,
    ): List<Invocation> = Mockito.mockingDetails(mock).invocations.filter { it.method.name == name }

    @Test
    fun `运行中作业幂等复用不重复建单`() {
        val existing =
            JobRow(
                jobId = "j-old",
                type = JobType.USER_TRACES_DELETE,
                status = JobStatus.RUNNING,
                target = "user:u-1",
                actor = "u-admin",
                progressJson = "{}",
                error = null,
                createdAt = Instant.now(),
                updatedAt = Instant.now(),
            )
        `when`(jobs.findActive(JobType.USER_TRACES_DELETE, "user:u-1")).thenReturn(existing)
        assertEquals(existing, service.start("u-1", null, null, "u-admin"))
        assertTrue(calls(jobs, "insert").isEmpty())
    }

    @Test
    fun `执行两天窗口时删除、进度、审计齐全`() =
        runBlocking {
            val from = Instant.parse("2026-11-20T00:00:00Z")
            val to = Instant.parse("2026-11-22T00:00:00Z")
            val day1To = from.toEpochMilli() + 86_400_000L
            `when`(points.deleteByUser("u-1", from.toEpochMilli(), day1To)).thenReturn(3)
            `when`(points.deleteByUser("u-1", day1To, to.toEpochMilli())).thenReturn(2)

            service.execute("j-1", "u-1", from, to, 2, "u-admin")

            Mockito.verify(tombstone, Mockito.times(3)).mark("u-1", "j-1", Duration.ofMillis(properties.tombstoneTtlMs))
            Mockito.verify(batches).deleteByUser("u-1")
            Mockito.verify(dirtyDays).deleteByUser("u-1")
            assertEquals(2, calls(points, "deleteByUser").size)
            assertEquals(2, calls(segments, "deleteByUser").size)
            assertEquals(2, calls(jobs, "updateProgress").size)
            Mockito.verify(jobs).updateStatus("j-1", JobStatus.RUNNING)
            Mockito.verify(jobs).updateStatus("j-1", JobStatus.DONE)
            Mockito.verify(positions).deleteUser("u-1")
            Mockito.verify(userIndex).remove("u-1")
            val auditCall = calls(audit, "append").single()
            assertEquals(AuditActions.USER_TRACES_DELETE, auditCall.arguments[1])
            assertEquals("u-1", auditCall.arguments[2])
            assertTrue((auditCall.arguments[3] as String).contains("deletedPoints"))
        }
}
