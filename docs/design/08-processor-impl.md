# 08 flowtrace-processor 实现方案（可直接对照编码）

> 上游：[06 §3](06-backend-services.md)（管道/算法规格）、[03](03-storage.md)（表与 Redis key）、[02](02-protocol.md)（内部消息/ID 派生）
> 本文只做**实现级拆解**：文件清单、类签名、SQL 形态、事务边界、异常分类、内存边界与踩坑点。
> 与 06 冲突时以 06 为准；本文标注「实现建议」的条目是 06 未覆盖、需要你确认后回写 06 的补充。

## 0. 现状与前置缺口（先补，否则 processor 无法编译/运行）

processor 模块目前只有 `build.gradle.kts`（仅依赖 `platform:common`），一行 Kotlin 也没有。开始写 processor 之前，`libs/*` 还缺这些东西：

| 位置 | 缺口 | processor 用途 | 状态 |
|---|---|---|---|
| `shared/model` | 点位/段模型与几何工具 | 全管道 | 已完成（2026-11-19，见 §1） |
| `shared/model` | JTS 依赖 | 抽稀 DP | 已完成（`api(libs.jts.core)`，1.20.0） |
| `shared/persistence` | 无 `PointsWriter` / `SegmentWriter` / 批次状态更新 / `dirty_day` 读写 | 步骤 5/7/8、迟到重算 | 待补，见 §6 |
| `shared/cache/impl` | `FlowtraceCache` 只有 get/put/evict/increment，**没有 SETNX、没有 EXISTS、没有 GET-比较-SET** | 水位、墓碑、重算锁 | 见 §7（必须新增专用 Store，不要硬塞进 `FlowtraceCache`） |
| `shared/messaging` | 只有生产者；`Topics` 里只有 DLQ；无 consumer 工厂 | 消费与 DLQ | 见 §3 |
| `shared/web` | ~~无 `FLOWTRACE_POINT_NS` / `FLOWTRACE_SEGMENT_NS`~~ | pointId / segmentId | 两个命名空间最终落在 `shared/model` 的 `Ids`（模型层不依赖 Spring/存储，方向是 `flowtrace-app → flowtrace-infra → flowtrace-domain`） |
| `process` | ~~`build.gradle.kts` 只有 `infra:common`~~ | — | 已解决（2026-11-20 模块合并）：processor 为 `backend/flowtrace-app` 内的包，`flowtrace-domain` / `flowtrace-infra` 由 `flowtrace-app` 构建脚本统一引入 |

另外三个**非代码**前置项，容易卡住联调：

1. **分区表不存在**：`trace_point` / `trace_segment` / `trace_batch` 是分区表，主表 + 子表由 admin 的 `PartitionManager`（03 §7）创建，而 PartitionManager 还没实现。跑 processor 前要么先落 PartitionManager，要么在 dev 脚本里手建 `trace_point_pYYYYMMDD` / `trace_segment_pYYYYMM` 分区，否则插入直接报 `no partition of relation ... found for row`。
2. **`trace_batch` 行没人写**：06 §2.2 第 9 步让 upload 异步 `INSERT trace_batch status=ACCEPTED`，但当前 `TraceUploadController` 没写（代码注释也承认「幂等尚未接入写路径」）。processor 第 8 步的 `UPDATE trace_batch SET status=PROCESSED` 会更新 0 行。处理方式二选一：upload 补插入（推荐，符合 06），或 processor 用 `upsert` 兜底写入。选前者则 processor 只做 `UPDATE`，更新 0 行不报错、记指标。
3. **时间列类型**：表对象用的是 `timestamp()`，在 PG 上生成 `TIMESTAMP WITHOUT TIME ZONE`；而 03 §1 要求 `timestamptz`。Exposed 1.0.0-beta-4 提供 `timestampWithTimeZone(): Column<OffsetDateTime>`。这是既有 schema 口径问题（会影响跨时区/夏令时读写一致性），**建议在写 processor 之前先定下来**，否则 processor 一手 `Instant.now()`、一手 `OffsetDateTime`，越写越乱。

## 1. `shared/model`：模型与几何工具（已落地 2026-11-19）

```
dev/yidafu/flowtrace/model/
├── TracePoint.kt        轨迹点（hasFlag / hasMotionChange / utcDay）
├── TraceSegmentDraft.kt 段草稿（纯计算结果，不含 status/updatedAt）
├── Bbox.kt              量化坐标包围盒（of / contains）
├── Ids.kt               UUIDv5 + pointId / segmentId 派生
├── GeoMath.kt           唯一几何工具（量化/距离/方位/投影/抽稀/质心/WKT）
├── PointFlags.kt        点级位掩码常量
├── LocationSource.kt    定位来源（fromProto 未知值归 UNSPECIFIED / fromStored 返回 null）
├── MoveMode.kt          move_mode（只承载数值，不含阈值判定）
├── SegmentKind.kt       MOVE / STAY
└── SegmentStatus.kt     OPEN / FINALIZED
```

签名要点（与代码一致）：

```kotlin
data class TracePoint(
    val tsMs: Long, val pointId: UUID, val userId: String, val deviceId: String, val batchId: UUID,
    val latQ: Int, val lngQ: Int,
    val sessionId: String? = null, val taskId: String? = null, val accuracyCm: Int? = null,
    val speedMps: Float? = null, val bearingDeg: Short? = null, val altitudeCm: Int? = null,
    val source: LocationSource? = null, val flags: Int = 0,
) {
    fun hasFlag(mask: Int): Boolean
    fun utcDay(): LocalDate
}

object Ids {
    val POINT_NS: UUID   // 7d1a6b34-8f2c-4e5a-9b0d-1c2e3f4a5b6c
    val SEGMENT_NS: UUID // 3e9f2a7c-6d4b-4c8e-8a1f-2b3c4d5e6f7a
    /** SHA-1(namespace || name)，再置 version=5 / variant=10x。 */
    fun v5(namespace: UUID, name: String): UUID
    fun pointId(batchId: String, idx: Int): UUID                    // v5(POINT_NS, "{batchId}:{idx}")
    fun segmentId(userId: String, sessionId: String?, startTsMs: Long): UUID // 严格保持 02 §7 原式
}
```

三个实现决定，后面不要「顺手改回去」：

1. **`Ids.segmentId` 严格按 02 §7 原式**，**没有**把 deviceId 纳入派生输入。§6.2 要求写入侧删除范围带 deviceId 是另一回事；改公式 = 与既有 golden vector 和已落库段 id 全部不兼容，必须协议侧确认。
2. **`MoveMode` 故意不提供 `fromSpeed`**：速度阈值可配，把默认阈值写进枚举会形成第二份事实源；推断与多数投票属 processor 的 `MoveModeClassifier`。
3. **`TraceSegmentDraft.init` 断言三条不变量**（STAY 必带质心、`endTs >= startTs`、`pointCount > 0`）：非法草稿在构造时炸掉，比落库后才发现几何/统计错误便宜得多。

**坑**：`UUID.nameUUIDFromBytes` 是 **v3（MD5）**，不是 v5，且端侧生态（protobuf-es / TS）默认 v5，用它会让 pointId 两端对不上。实现照下面置位，并用 Python `uuid.uuid5` 交叉验证过：

```kotlin
val hash = sha1(ns16 + name.toByteArray(UTF_8))       // 取前 16 字节
hash[6] = ((hash[6].toInt() and 0x0F) or 0x50).toByte()
hash[8] = ((hash[8].toInt() and 0x3F) or 0x80).toByte()
```

**性能**：点级派生是每点一次（10 亿点/天 ≈ 1.2 万次/秒），所以 `MessageDigest` 实例按线程复用（ThreadLocal，`MessageDigest` 非线程安全）并用一次 `reset()` 复用上下文，命名空间 16 字节前缀按 UUID 缓存——`getInstance` 的服务提供者查找比摘要本身还贵，别写成每点新建。值必须与 RFC/Python 参考实现逐字节一致（golden vector 在 `IdsTest`）。

`GeoMath`（纯函数、无状态；测试覆盖见下）：

| 函数 | 实现要点 |
|---|---|
| `quantize(deg)` / `dequantize(q)` | `Math.round(deg * 1e7)`（.5 向上）；±90°→±9e8、±180°→±1.8e9，int32 不溢出 |
| `haversineM(aLatQ, aLngQ, bLatQ, bLngQ)` | R = 6_371_008.8；用 `asin(min(1, sqrt(h)))` 而非 `atan2`，对跖点更稳 |
| `distanceM(a, b)` / `pathLengthM(points)` | `TracePoint` 便捷重载；里程按相邻点累加，0/1 点返回 0 |
| `initialBearingDeg` | 仅诊断/展示，**不参与分段**（段边界只认距离与时间） |
| `toLocalMeters(origin, points)` | 等距圆柱 `x = dLng·cos(originLat)·R`、`y = dLat·R`；返回交错 `DoubleArray`（`[x0,y0,x1,y1,…]`），不为每个点分配对象 |
| `localToQuantized(origin, local)` | 反投影回 q（交错 `[latQ,lngQ,…]`）；`cos(lat)` 钳到 1e-9 防高纬除零 |
| `dpSimplifyMeters(points, epsM)` | JTS `DouglasPeuckerSimplifier` 于投影坐标，**返回原始点对象子序列**：JTS 内部是 `new Coordinate(pts[i])` 值拷贝，故用**单调双指针**按精确 double 值把简化结果映射回原索引（首尾必留）。ε 是「点到线段」距离 |
| `centroidQ(points)` | q 上算术平均后 round；不用 JTS 加权质心（语义不一致） |
| `lineStringWkt(points)` / `pointWkt(latQ, lngQ)` | WKT **经度在前**；数值用 `BigDecimal.valueOf(deg).toPlainString()` 压尾零（定长 7 位小数会让 WKT 体积翻倍）；单点退化为 `POINT`，绝不产出非法 `LINESTRING` |

测试（`shared/model/src/test/kotlin/.../model/`，27 个用例，`:flowtrace-domain:test` 全绿）：

- `Ids`：RFC 标准向量（DNS / `www.example.com`）、version=5 / variant=2、**与 Python `uuid.uuid5` 逐值对齐**（既证明跨语言同值，也钉死「不能用 `nameUUIDFromBytes`」）；
- `GeoMath`：北京-上海 1067km、投影与球面距离相对误差 <0.1%、反投影往返 ±1q、DP 共线收敛到 2 点、ε 上界、幂等、保留点是**原对象**、WKT 可被 JTS `WKTReader` 解析；
- `TracePoint` / `Bbox` / `TraceSegmentDraft`：UTC 切日（北京 00:30 归前一日）、位掩码判定、bbox 边界、草稿三条不变量。

## 2. processor 文件清单

包名 `dev.yidafu.flowtrace.process`（禁止跨包 import 其他 service 的实现类，AGENTS.md）。

```
flowtrace-app/src/main/kotlin/dev/yidafu/flowtrace/process/
├── config/
│   ├── ProcessorProperties.kt        @ConfigurationProperties("flowtrace.processor")，字段对齐 application.yaml
│   ├── ProcessorKafkaConfig.kt       consumer factory + listener container factory（AckMode.MANUAL）
│   └── ProcessAsyncConfig.kt         批状态更新的专用单线程协程调度器
├── listener/
│   └── TraceBatchListener.kt         唯一 Kafka 入口：解析 → 调 pipeline → ack / DLQ
├── pipeline/
│   ├── BatchPipeline.kt              06 §3.2 的 1..8 步编排（唯一有副作用的地方）
│   └── BatchMeta.kt                  从 TraceBatchMessage 抽出的批级元信息（userId/deviceId/sessionId/taskId/min&maxTs）
├── clean/
│   ├── PointCleaner.kt               清洗规则表（纯函数 + 计数）
│   └── DropReason.kt                 ZERO / ACCURACY / SPEED / DUPLICATE / FUTURE（指标 tag）
├── segment/
│   ├── DeviceStateStore.kt           每设备状态 LRU（lastKept / open / tailFinalized）
│   ├── DeviceState.kt                状态数据类
│   ├── OpenWindow.kt                 未闭合窗口（点列 + 上一轮草稿，供增量复用）
│   ├── SegmentBuilder.kt             纯函数：points → List<TraceSegmentDraft>（StayDetector + DP，支持同区间复用）
│   ├── StayDetector.kt               双指针停留点检测 + 相邻合并
│   ├── MoveModeClassifier.kt         单点速度推断 + 区间多数投票
│   └── OnlineSegmenter.kt            有状态：拆段判定 + flush（几何复用 + 只写变化的尾巴段）
├── store/
│   ├── RecalcGuard.kt                recalc:u:{userId} 锁检查 + dirty_day 回填
│   └── BatchStatusUpdater.kt         trace_batch 状态更新（有界 Channel + 单消费者协程）
├── recalc/
│   └── DirtyDayRecalculator.kt       @Scheduled 消费 dirty_day，离线重算
└── dlq/
    └── DlqPublisher.kt               投 trace.batch.dlq.v1 + error.code 头
```

关于 proto：`dev.yidafu.flowtrace.internal.v1.TraceMessage` 由 `backend/flowtrace-domain` 的 protobuf 插件生成（`proto/trace_message.proto`，`sourceSets.main.proto.srcDir("../../proto")`）。processor 作为 `flowtrace-app` 模块内的包，直接用 `implementation(project(":flowtrace-domain"))` 引入即可，**不要**在别处再跑一遍 protoc。

## 3. 消费配置（06 §3.1）

```kotlin
@Configuration(proxyBeanMethods = false)
class ProcessorKafkaConfig(private val props: ProcessorProperties) {
    @Bean fun traceProcessorConsumerFactory(): ConsumerFactory<String, ByteArray> =
        DefaultKafkaConsumerFactory(mapOf(
            BOOTSTRAP_SERVERS_CONFIG to props.bootstrapServers,          // 复用 spring.kafka.bootstrap-servers
            GROUP_ID_CONFIG to props.consumerGroup,                      // processor-group
            KEY_DESERIALIZER_CLASS_CONFIG to StringDeserializer::class.java,
            VALUE_DESERIALIZER_CLASS_CONFIG to ByteArrayDeserializer::class.java,
            ENABLE_AUTO_COMMIT_CONFIG to false,
            AUTO_OFFSET_RESET_CONFIG to "earliest",
            MAX_POLL_RECORDS_CONFIG to props.pollRecords,                 // 100
            MAX_POLL_INTERVAL_MS_CONFIG to 300_000,                       // DB 故障长退避时不被踢出组
            FETCH_MAX_BYTES_CONFIG to (1 shl 20),                         // 消息 ≤1MB（06 §7）
        ))

    @Bean fun traceProcessorContainerFactory(cf: ConsumerFactory<String, ByteArray>) =
        ConcurrentKafkaListenerContainerFactory<String, ByteArray>().apply {
            consumerFactory = cf
            setConcurrency(props.concurrency)                             // 32 = 分区数
            containerProperties.ackMode = ContainerProperties.AckMode.MANUAL   // 处理成功后 ack
            // 不要把可重试异常交给默认 recoverer：DB 故障必须阻塞重试、绝不进 DLQ
            commonErrorHandler = ProcessorErrorHandler(
                retryableBackOff = FixedBackOff(2_000, FixedBackOff.UNLIMITED_ATTEMPTS),
            )
        }
}
```

`@KafkaListener` 用 `containerFactory = "traceProcessorContainerFactory"`，topic 取 `${flowtrace.upload.topic:trace.batch.v1}`（与 upload 生产者同源，避免写死两处不一致；顺手把 `Topics.TRACE_BATCH` 常量补进 `shared/messaging` 供 processor 默认值引用）。

**为什么最终改成 batch 级监听（2026-11-21）**：本节最初选 record 级（失败影响面小、天然保序），并把「事务开销高」定为切换条件。演进分两步，均有实测依据：
1. **2026-11-20**：先把单条消息内的多次写库收敛进**一个事务**（594 批/s ≈ 3.5k commit/s、PG `LWLock: WALWrite` 占 13.5% → 延迟 23ms → 8–10ms、吞吐 ×2.3–2.9），见 `docs/reports/2026-11-20-upload-capacity.md` §6/§9——暂不换 `BatchListener`。
2. **2026-11-21**：分段增量化后单批固定段（解码 / 墓碑 / 水位 / 重算 / 提交 fsync）成为剩余大头，09 §7 第 3 项「poll 攒 N 批合并写」落地：改 batch listener + `processAll`，一个 cycle（上限 `poll-records`）共用一次 Redis 往返与一个事务。代价（重放放大到整个 cycle）由幂等吸收，`poll-records` 是摊薄与放大的平衡点。

## 4. 主管道（`BatchPipeline.processAll`）

**合批口径（2026-11-21，08 §4「poll 攒 N 批合并写」）**：监听器一次 poll（上限 `poll-records`）的记录整批交给
`processAll`——同一 cycle 内全部批共用一次墓碑 MGET、一次水位 MGET、一次多键 EVAL 推水位、一次重算锁 MGET，
以及**一个 DB 事务**（全部批的点位 INSERT + 逐批分段 flush）。清洗 / 分段仍逐批执行，
同设备顺序 = poll 的 offset 顺序（分区有序），语义不变。严格按 06 §3.2 的顺序，每步都可重入
（at-least-once 下整个 cycle 重放必须结果一致）：

```kotlin
fun processAll(messages: List<TraceBatchMessage>): List<BatchResult> {
    // 1 墓碑：一次 MGET 覆盖全部 userId；Redis 不可用时抛出（隐私优先，整 cycle 重试）
    val tombstonedUsers = tombstones.filterTombstoned(messages.map { BatchMeta.of(it).userId })
    // 命中的批：立即 markFailed(TOMBSTONE)，不进水位/清洗/事务

    // 2 水位（先读旧 wm 再写新 wm，顺序不可交换）：一次 MGET 读全部设备；
    //   同设备多批取最大批尾 ts 一次多键 EVAL 推进（writeIfGreater 单调，与逐批写终态一致）
    val wmByDevice = watermark.maxSeenTsBatch(aliveDevices)   // 降级：读不到 → 全 cycle 非迟到且不推进
    watermark.writeIfGreaterBatch(device → maxBatchTailTs)

    // 3 清洗（逐批、每批 getOrLoad 一次设备状态，见 §5）
    val cleaned = alive.map { cleaner.clean(msg.pointsList, meta, state, nowMs) }

    // 4 重算锁：一次 MGET；失败按「全部已加锁」处理（宁少分段，不与重算互删）

    // 5-7 单事务装下整个 cycle：
    transaction {
        pointsWriter.batchInsertIgnore(aliveBatches.flatMap { it.cleaned.points })  // 冲突忽略
        迟到/锁让路的批 → dirtyDay.enqueueLate(...)                                  // 补偿登记先落库
        其余批按 poll 顺序 → segmenter.onBatch(meta, points, wm, state)              // 逐批 flush
    }

    // 8 批状态（异步缓冲，逐批 markProcessed）
}
```

要点与坑：

- **第 2 步读旧写新不可交换**：先 `maxSeenTsBatch`（旧水位，用于判迟到）再 `writeIfGreaterBatch`（推进水位）。反了就每批都判自己迟到。
- **`writeIfGreater` 必须原子**：Redis `GET` + 条件 `SET` 两步之间有并发窗口（同 device 虽同分区单线程，但重平衡瞬间可能两个 consumer 短暂同时持有），用 Lua 实现（见 §7）；批量版是多键一次 EVAL。
- **清洗在写库前**（06 §3.3 脚注）：被清洗掉的点**不入库**，所以 `trace_point` 里没有「坏点」，`dirty_day` 重算的口径也一致（重算读的是已清洗数据）。这也意味着清洗规则一旦变更，历史数据不会自动修正——规则阈值只允许「放宽」，收紧需要全量重算，属于运维动作。
- **`coveredUtcDays`**：迟到批影响的日期 = `[minTs, maxTs]` 覆盖的每个 **UTC** 日（分区与 `day` 列均按 UTC 切，别用本地时区）。
- **点 ts 单调性**：upload 已保证批内 `d_ts >= 0`，processor 不再排序；但**批与批之间**可能逆序（乱序窗口内），在线分段必须能处理「本批首点 ts ≤ 上一批末点 ts」的情况（§8 有专门分支）。
- **合批的重试放大**：任一批抛可重试异常，容器把**整个 cycle** seek 回来重放（放大上限 = `poll-records`）；幂等由 pointId / segmentId 确定性派生 + `ON CONFLICT DO NOTHING` 吸收。攒得越大摊得越薄，重放代价也越大——两头的平衡点就是 `poll-records`。

## 5. 清洗（`PointCleaner`）

规则表按 06 §3.3，逐点、按 ts 升序、带「上一保留点」状态的流式过滤：

```kotlin
fun clean(input: List<AbsolutePoint>, meta: BatchMeta, state: DeviceState, nowMs: Long): Result {
    val out = ArrayList<TracePoint>(input.size)
    var prev: TracePoint? = state.lastKept          // 跨批状态：缓存 miss 时由 DB 回填
    for (p in input) {
        val pt = p.toTracePoint(meta)
        when {
            pt.latQ == 0 && pt.lngQ == 0                      -> drop(ZERO, pt)
            pt.tsMs > nowMs + FUTURE_MS                       -> drop(FUTURE, pt)      // now+10min
            prev != null && sameTriple(prev, pt)              -> drop(DUPLICATE, pt)   // (ts,lat,lng) 相同
            prev != null && pt.accuracyCm > accLimitCm &&
                pt.tsMs - prev.tsMs < accLoneMs               -> drop(ACCURACY, pt)    // >100m 且 <10min
            prev != null && impliedSpeed(prev, pt) > speedMax -> drop(SPEED, pt)      // >85 m/s
            else -> { out += pt; prev = pt }
        }
    }
    state.lastKept = prev
    return out
}
```

- `impliedSpeed`：`dt <= 0` 时**不套用速度规则**（同一毫秒多点、或批间逆序），否则会误杀正常点；`dt == 0 && 坐标不同` 直接按 `SPEED` 丢（瞬时位移 >0 且 dt=0 无法解释）。
- 「丢点」只影响入库，`pointCount`（段内点数）也用清洗后的点，保证 `trace_segment.point_count` 与 `trace_point` 行数口径一致。
- 每条规则的丢弃计数都要打指标（`flowtrace.processor.points.dropped{reason}`），联调期靠它判断端侧是否在灌脏数据。
- 清洗阈值来自 `flowtrace.processor.clean-*`（application.yaml 已就绪），**不要**在代码里写默认常量再让配置覆盖——`ProcessorProperties` 直接给默认值即可（单一来源）。

## 6. 存储写入（`storage-postgres` 新增仓储）

### 6.1 `PointsWriter`

```kotlin
fun batchInsertIgnore(rows: List<TracePoint>): Int   // 返回尝试行数（见下）
```

```kotlin
rows.chunked(1000).sumOf { chunk ->
    TracePointTable.batchInsert(chunk, ignore = true, shouldReturnGeneratedValues = false) { p ->
        this[TracePointTable.ts] = Instant.ofEpochMilli(p.tsMs)
        this[TracePointTable.pointId] = p.pointId
        /* … 其余列 */
    }.size
}
```

- Exposed 1.0.0-beta-4 **没有** `batchInsertIgnore`，用 `batchInsert(..., ignore = true)`（生成 `ON CONFLICT DO NOTHING`）。
- **无法精确拿到实际插入行数**：PG 的 JDBC batch 对 `ON CONFLICT DO NOTHING` 返回 `SUCCESS_NO_INFO`，Exposed 也拿不到逐行计数。指标记「尝试数」，真实重复率用离线对账（`count(*)` vs 批申报数）核。不要为了这个精确值在热路径加一次 `SELECT ... WHERE point_id = ANY(?)`。
- 分区裁剪：`ts` 落在分区的 `INSERT` 由 PG 自动路由；**跨日批**会拆到两个子分区，无需应用层处理，但要求两个子分区都已预建。
- `reWriteBatchedInserts=true` 已在 `application.yaml` 的 JDBC URL 里（`06 §39` 所指），不要漏。

### 6.2 `SegmentWriter.replaceTail`

```kotlin
fun replaceTail(
    scope: SegmentScope,      // userId + deviceId + sessionId
    fromTsMs: Long,           // open 窗口首点 ts
    drafts: List<TraceSegmentDraft>,
)
```

单个事务内两步（**必须同事务**，否则查询方会看到 0.1s 的「段缺失」空洞）：

```kotlin
transaction {
    TraceSegmentTable.deleteWhere {
        (TraceSegmentTable.userId eq scope.userId) and
        (TraceSegmentTable.deviceId eq scope.deviceId) and
        (TraceSegmentTable.startTs greaterEq Instant.ofEpochMilli(fromTsMs)) and
        scope.sessionId.let { TraceSegmentTable.sessionId eq it } ?: TraceSegmentTable.sessionId.isNull()
    }
    if (drafts.isNotEmpty()) TraceSegmentTable.batchUpsert(drafts, TraceSegmentTable.startTs, TraceSegmentTable.segmentId) { d ->
        this[TraceSegmentTable.startTs] = Instant.ofEpochMilli(d.startTsMs)
        this[TraceSegmentTable.segmentId] = d.segmentId
        /* … */
        this[TraceSegmentTable.status] = SEGMENT_OPEN
        this[TraceSegmentTable.updatedAt] = Instant.now()
    }
}
```

- **为什么是 delete + 写入而不是纯 upsert**：STAY 段的 `start_ts` 由停留簇首点决定，晚到的点可能把「前一条 MOVE 段的前半截」重新判定成 STAY，`segment_id`（派生自 start_ts）随之变化——只 upsert 会留下一条过期的 MOVE 段。「从 `fromTsMs` 起删空再写」天然支持「批重放幂等」。
- **状态翻转不强制整窗重写（2026-11-21 分段增量化）**：闭合 / 水位封口把窗口翻成 `FINALIZED` 时，前缀段（第一个重算过的段之前）内容不变，用 `finalizeOpenRange(scope, from, to)` 只翻 `status`（**不改 `end_ts`**；带 `status = OPEN` 条件，幂等、与迟到重算竞态时 UPDATE 落空即无害），尾部照旧「删 + 写」；内容全复用时只翻状态、不删不写。整窗 DELETE+INSERT 只剩「首个 flush（无复用基线）」这一种情形。
- 删除范围**必须带 deviceId**：`segment_id = UUIDv5(userId, sessionId, startTs)` 在 `sessionId` 为空时跨设备会撞，且同用户多设备并发写段（不同分区）时不能互相删。这是 06 未写死的地方，**属于实现建议**（要不要把 `deviceId` 也纳入 `segmentId` 派生输入，需你确认后回写 02 §7）。
- `batchUpsert` 的第一个 `Column` 变参是冲突键，分区表上是 `(start_ts, segment_id)`；`onUpdate` 需显式列出所有可变列（Exposed 的 `batchUpsert` 默认更新全部插入列，含 `start_ts`——**别让它更新分区键列**，否则 PG 报错）。
- 段 `status`：`endTs < wm - drift` → `FINALIZED(2)`，否则 `OPEN(1)`。

### 6.3 `BatchStatusRepository`

```kotlin
fun markProcessed(batchId: UUID)          // UPDATE trace_batch SET status=2, processed_at=now() WHERE batch_id=?
fun markFailed(batchId: UUID, code: String) // status=3 + error_code
fun markDlq(batchId: UUID, code: String)    // status=4 + error_code
```

按 `batch_id` 更新会扫全部分区（唯一索引在各子表上），这是**兜底路径不是热路径**，所以走 `BatchStatusUpdater` 的「有界 `Channel` + 单消费者协程」（队列满丢弃 + 指标告警，06 §2.2 第 9 步同一策略）。`UPDATE ... WHERE batch_id = ?` 更新 0 行不算错误（upload 没写批记录时会这样）。

实现要点与 upload 的 `TraceBatchWriter` 同构，不再手写 worker 线程：

- 单消费者 = 并发度钉死 1，把「按 batchId 扫分区」的并发压住；阻塞的 JDBC 只落在专用单线程调度器（`ProcessAsyncConfig.STATUS_DISPATCHER`）上，不占 `Dispatchers.IO`；
- 入队只做 `trySend`，失败即打 ERROR 丢弃——绝不反压消费线程、更不能因此不 ack；
- 停机 `@PreDestroy`：`close()` → 等最多 5s 排空 → `cancel()`。线程在 bean 初始化时才启动，不在构造函数里 `start()`（避免 `this` 在构造期逸出）。

### 6.4 `DirtyDayRepository`

```kotlin
fun enqueueLate(userId: String, days: List<LocalDate>)   // INSERT ... ON CONFLICT (user_id, day) DO NOTHING
fun claimBatch(limit: Int = 10): List<DirtyDay>          // SELECT ... FOR UPDATE SKIP LOCKED
fun markDone(userId: String, day: LocalDate)
fun markFailed(userId: String, day: LocalDate)           // attempts+1，>=3 → status=FAILED
```

`claimBatch` 必须在事务里 `FOR UPDATE SKIP LOCKED`，否则多实例/多线程会重复重算同一 `(user, day)`（重算是幂等的，但白烧 CPU）。

## 7. Redis 侧（`storage-redis` 新增）

`FlowtraceCache` 的 get/put/evict 语义不够用，新增三个专用组件（都用 `StringRedisTemplate` + Lua，不经过 `FlowtraceCache` 的 JSON 序列化）：

| 组件 | key | 语义 | Lua 要点 |
|---|---|---|---|
| `WatermarkStore` | `wm:dev:{deviceId}` | 秒/毫秒级最大已见 ts | `local v = GET; if not v or tonumber(ARGV[1]) > tonumber(v) then SET end`（**key 未在 03 §8 列出，需补进文档**；TZ 用 ms 整数，避免字符串比较） |
| `TombstoneStore.has` | `tomb:u:{userId}` | 删除墓碑 | `EXISTS`（03 §8 已定义，TTL 24h） |
| `RecalcGuard` | `recalc:u:{userId}` | 重算互斥锁 | `SET NX PX 300000`（06 §3.6） |

三者的降级语义必须明确写进代码注释并测试：

- 水位不可用 → 记 `watermark_degraded`，本批按「非迟到 + 不推进水位」处理（宁可不重算，也不能把正常批误判为迟到而跳过分段，那会导致段永久缺失直到人工重算）。
- 墓碑不可用 → **宁严不宽**：抛可重试异常让本批重投（隐私优先，不能因为 Redis 抖动把已删用户数据写回去）。
- 重算锁不可用 → 视为「已加锁」（跳过在线分段 + 入 dirty_day）。

## 8. 在线分段（`OnlineSegmenter`）——本模块最需要小心的部分

### 8.1 设备级状态

```kotlin
class DeviceState(
    var lastKept: TracePoint? = null,          // 清洗用
    var open: OpenWindow? = null,              // 未闭合段
)
class OpenWindow(
    val firstTsMs: Long,
    val points: MutableList<TracePoint>,       // 窗口内全部点（有上限，见 8.5）
    var moveMode: MoveMode,                    // 当前段模式（多数投票的滚动结果）
)
```

`DeviceStateStore`：Caffeine `maximumSize` + `evictionListener`（SIZE 淘汰**在淘汰线程上同步** flush OPEN 窗口；executor 用直连，保证 `getOrLoad` 返回前落库完成），**按 deviceId 键**。容量按「单 consumer 活跃设备数」估：32 并发 × 2000 设备 ≈ 6.4 万条状态，每条只持有未闭合段点（见 8.5 上限），可控。

缓存 miss 恢复（重平衡、LRU 淘汰、进程重启）：

1. `SELECT * FROM trace_point WHERE device_id=? ORDER BY ts DESC LIMIT 1` → `lastKept`。
2. `SELECT * FROM trace_segment WHERE user_id=? AND status=1 LIMIT 1`（走 `trace_segment_user_status_idx`）→ 拿到 OPEN 段的 `start_ts`。
3. 按 `(user_id, ts >= open.start_ts)` 从 `trace_point` 重读窗口点重建 `OpenWindow`；读不到（段已被 FINALIZE）则从空窗口开始。

**恢复出来的窗口点上限要 clamp**（8.5），否则一次冷启动可能拉回几万个点。

### 8.2 拆段判定

```kotlin
fun onBatch(meta: BatchMeta, cleaned: List<TracePoint>, wm: Long?, state: DeviceState) {
    for (p in cleaned) {
        val open = state.open
        if (open != null) {
            val last = open.points.last()
            // ① 批间逆序：落在窗口内部/之前的点不参与段扩展，交给 dirty_day 重算
            if (p.tsMs <= last.tsMs) { dirtyDay.enqueueLate(meta.userId, listOf(p.utcDay())); continue }
            val gapMs  = p.tsMs - last.tsMs
            val jumpM  = GeoMath.haversineM(last, p)
            val newMode = classifier.confirmedMode(p)
            if (gapMs > props.splitGapMs || jumpM > props.splitJumpM || newMode != open.moveMode) {
                flush(meta, wm, close = true)      // 闭合当前窗口
                state.open = null
            }
        }
        if (state.open == null) state.open = OpenWindow(p.tsMs, mutableListOf(), classifier.confirmedMode(p))
        state.open!!.points += p
    }
    // 批末写一次，保证崩溃可恢复；但内容没变且尾段已封口时跳过（整窗重算 + replaceTail 都省了）
    if (appended || state.openTruncated || tailNeedsSeal(state, wm)) flush(meta, wm, close = false)
}
```

- **闭合时先 flush 再新建窗口**：`flush(close = true)` 会把窗口内所有段（含末段）标成 `FINALIZED`。
- **不闭合的 flush** 只把末段标 `OPEN`（`replaceTail` 语义），这样 STAY 的追溯重分类、末段延长都能自洽；写库范围见下方「写库收敛」——只写重算过的尾巴，不整窗。
- `state.open == null` 但本批点为空时不要 flush（避免空窗口产生空段）。
- 批末 flush 要**门控**：本批一个点都没进窗口（重放批全被判重复/零岛、整批乱序）时窗口内容与库里一致，重写纯属白付 O(窗口点数) 的 STAY+DP 重算；尾段已按 `FINALIZED` 写过且水位没再前进时同理（`DeviceState.tailFinalized`）。
- **落库 ≠ 整窗重算**（窗口点上限 5000，长驻设备的每批 O(n) 是真实的 CPU 与写库负担，于是拆成两处增量）：
  1. **几何复用**：`OpenWindow.drafts` 记住上一轮按 `startTs` 索引的草稿，`SegmentBuilder.build(..., reusable)` 只在「区间首末点 ts + 点数 + 段类型」完全相同时原样返回旧对象，跨过新点的尾部区间才重算 DP/里程/WKT 与质心。复用是无损的：草稿只由区间内的点决定。
  2. **写库收敛**：`replaceTail(fromTsMs)` 是「删 `start_ts >= fromTs` 再写」，任何 flush 都从**第一个重算过的段**开始写，前缀行原样留在库里；状态要翻（`close = true` 或水位已落后 → `FINALIZED`）时，前缀用 `finalizeOpenRange`（只翻 `status`、不改 `end_ts`、带 `status = OPEN` 条件）单独收敛，不再为翻状态付整窗 DELETE+INSERT（2026-11-21 实测整窗重写占单批 40%，且其中多数行与库中逐字节相同）。

### 8.3 `SegmentBuilder.build`（纯函数，先写它、先测它）

```text
build(points, reusable):              # ts 升序，已清洗；reusable = 上一轮草稿（按 startTs 索引）
  stays  = StayDetector.detect(points)          # List<Stay(startIdx, endIdx)>
  ranges = 把 [0, n) 按 stays 切成 MOVE/STAY 交替区间（含首尾 MOVE 残段）
  for each range:
    kind    = STAY | MOVE
    startTs = points[range.first].ts
    endTs   = points[range.last].ts
    mode    = 区间内 confirmMode 的多数投票（STAY 段强制 STILL(1)）
    dist    = MOVE: Σ haversine(相邻点)，STAY: 0
    geom    = STAY: "POINT(lng lat)" 质心
              MOVE: "LINESTRING(...)" = dpSimplifyMeters(range.points, 5m)
    bbox    = 区间点的 q 值极值（不要解析 WKT 反算）
    id      = Ids.segmentId(userId, sessionId, startTs)
    # 命中 reusable[startTs] 且 kind/endTs/pointCount 全同 → 直接返回旧对象，跳过上面所有几何计算
```

- MOVE 段若 DP 后只剩 1 个顶点（点位过密），`LINESTRING` 非法 → 退化成 `POINT` 或补首尾点，**别让 WKT 非法**（`query` 侧解析会炸）。
- 单点 MOVE 区间（相邻 STAY 之间只有 1 个点）：`dist = 0`，geometry 用 `POINT`，`kind` 仍记 MOVE 会污染里程统计吗？不会（`distance=0`），但会产生大量 1 点段 → 建议合并策略：**前后都是 STAY 且只有 ≤2 个点的 MOVE 区间，直接并入相邻 STAY**（06 未定义，属实现建议，能显著减少段数量）。

### 8.4 停留点（`StayDetector`）

严格按 06 §3.5 的双指针，两处必须照抄的细节：

1. 半径比较基准是 **`points[i]`（锚点）**，不是 `points[j-1]`，也不是质心——否则长漂移会滚成一条线而不是团。
2. 合并条件 `stayMergeGapMs`：上一个 STAY 的 `end` 与本 STAY 的 `start` 间隔 ≤ 2min → 合并，**重算质心与时长**（不是取首尾）。合并后要重新检查半径（合并后的簇可能超 50m）——06 没写，实现上建议超限就不合并，避免把「两次短停」粘成「一次长停」而吃掉中间的真实移动。

用例表（06 §9 要求）：进入-停留-离开 / 漂移边缘（刚好 50m/51m）/ 相邻合并 / 全程静止（整段变 1 个 STAY，`pointCount = n`）/ 只有 4min59s（不产出 STAY）。

### 8.5 内存边界（06 未定义，必须自己定）

长时间驾驶（3h，20s 一点 = 540 点）会让 `open.points` 持续增长；低电量降频也有 5000+ 点。两道闸：

| 参数（需新增到 `application.yaml`） | 建议值 | 行为 |
|---|---|---|
| `processor.open-seg-max-points` | 5000 | 达到即强制 `flush(close = true)`，新开窗口（段被切成两段，`segmentId` 不同，语义上是一次「人为分段」） |
| `processor.device-state-cache-size` | 2000 | LRU 淘汰时**先 flush 落库**再丢状态（淘汰丢失 = 段丢失，不可接受） |

强制分段会在轨迹中途产生一个段边界，`distance` 与 `query` 的分段里程聚合仍正确（段是累加的）；唯一影响是段数量变多、相邻段之间可能有 ≤1 点重叠（分段点两点共享）——如果需要严格不重叠，让后段从前段末点开始，前段 `endTs = 末点 ts`，`pointCount` 不重复计数。

## 9. 迟到重算（`DirtyDayRecalculator`）

`@Scheduled(fixedDelayString = "\${flowtrace.processor.dirty-scan-interval-sec:60}s")`，单实例多线程安全靠 `FOR UPDATE SKIP LOCKED`：

```text
while (true) {
  batch = dirtyDay.claimBatch(10)            // 事务内 SELECT ... FOR UPDATE SKIP LOCKED
  if (batch.isEmpty()) break
  for (d in batch) {
    if (!recalcGuard.tryLock(d.userId)) continue        // 在线管道正在写，下轮再试
    try {
      tx { 读 [day-1h, day+1d+1h) 内该用户全部 trace_point（按 ts 升序）
           删除该日范围 [day, day+1d) 的 trace_segment（带 user_id + device_id 维度）
           纯函数重建：SegmentBuilder.build 全量 → 全部 FINALIZED → batchUpsert }
      dirtyDay.markDone()
    } catch (e: Exception) {
      dirtyDay.markFailed()                             // attempts+1，>=3 → FAILED + 告警
    } finally { recalcGuard.unlock(d.userId) }
  }
}
```

要点：

- **读窗口故意外扩 ±1h**：保证日界处的段能衔接（06 §3.6 明确接受「边界误差 ≤1 段」）。
- **删除范围与重建范围一致**：`segmentId` 派生自 `start_ts`，重建必然生成同 id 的新行；但「重算后本日段数变少」时旧行不会被覆盖 → 所以删除必须在 upsert 之前，且范围准确。
- **离线重建不分窗口**：一天的点一次性 build，不做 5000 点强制分段（否则与在线结果不一致）。内存上一天 8.6 万点（1s 采样）也能扛；若担心，按 `maxPoints` 分块但**保留块间衔接点**。
- **锁与在线管道的竞态**：在线管道检查 `RecalcGuard` 与重算任务 `tryLock` 之间存在窗口（检查通过后重算开始）。缓解：在线管道**每批都检查**（batch 内一条 SQL/Redis 调用，成本可忽略），并把「检查通过 → 分段写库」压缩在同一个很短的时间片内；残余窗口内的重复写入是幂等的（`replaceTail` 重写同一批点），最坏结果是某段被覆盖两次，结果相同。
- 重算期间该用户的实时位置（`flowtrace-realtime`）不受影响，因为它只读 Kafka。

## 10. 幂等矩阵（每行都要有对应单测）

| 重放场景 | 步骤 5 写点 | 步骤 6 dirty_day | 步骤 7 段 | 步骤 8 批状态 |
|---|---|---|---|---|
| 同批 Kafka 重投 | `ON CONFLICT DO NOTHING` → 0 行 | `ON CONFLICT DO NOTHING` | `replaceTail` 重写同一批 → 结果一致 | 幂等 UPDATE |
| 跨批重复点（SDK 重组批） | 清洗规则 `DUPLICATE` 拦不住（pointId 不同）→ 入库为重复点 | — | 段内出现重复点，DP 后视觉无差 | — |
| 迟到批已入库后重放 | 0 行 | 幂等 | 跳过分段 | 幂等 |
| 重算与在线并发 | 幂等 | 幂等 | 只允许一方持有锁 | — |

第 2 行是设计上接受的残余风险（02 §7 不变式 4），不要试图用 `(user_id, ts, lat_q, lng_q)` 唯一索引去重——分区表唯一索引必须含分区键 `ts`，无法跨批约束；而 `point_id` 天然不同。

## 11. 异常分类与 DLQ

| 异常 | 分类 | 处理 |
|---|---|---|
| `InvalidProtocolBufferException` | 不可重试 | 直接 DLQ + `markDlq(batchId=null 则跳过)` |
| 消息体超过 1MB / 点数为 0 / `batchId` 不可解析为 UUID | 不可重试 | DLQ（`PROTOCOL_ERROR`；`batchId` 解析不出则跳过 `markDlq`） |
| `SQLException`（连接/超时/死锁） | **可重试** | 不 ack、`FixedBackOff(2s, UNLIMITED)`，阻塞该分区，**整个 cycle 原地重放**（幂等吸收，放大上限 = `poll-records`）；**绝不进 DLQ**（06 §3.7） |
| `OptimisticLockException`/死锁 | 可重试 | 同上（重试通常第二次就过） |
| Redis 抖动 | 可重试（墓碑） / 降级（水位、锁） | 见 §7 |
| 单 cycle 墙钟 > 60s | 不可重试 | 整 cycle DLQ + `markDlq`，指标 `batch_timeout`（合批后无法归因单批；数据已落库，幂等兜住重放） |

`batchId` 必须在**监听器里**就验成可解析的 UUID：管道要按它写 `trace_point.batch_id` 与台账，放过去会抛 `IllegalArgumentException`，被当成可重试异常无限退避——一条坏消息就足以永久按住一个分区。

实现方式：用一个 `ProcessorErrorHandler`（实现 `CommonErrorHandler`，或 `DefaultErrorHandler` + 自定义 `ConsumerRecordRecoverer`）把「不可重试」的转为 DLQ 发布 + `ack`，把其他异常交给无限退避重试。**不要**用 `DefaultErrorHandler` 的默认 `FixedBackOff(0L, 9)`——10 次后自动进 DLQ 会把一次 PG 重启变成 1000 条误判入 DLQ。

DLQ 消息体：原 value 字节 + 头 `error.code` / `error.msg` / `bId` / `ch`，key 仍为 deviceId（保持可回溯分区）。

## 12. 指标与日志

| 指标 | 类型 | tag |
|---|---|---|
| `processor.batch.processed` | Counter | `channel` |
| `processor.batch.late` | Counter | — |
| `processor.batch.dlq` / `.timeout` | Counter | `error.code` |
| `processor.points.inserted` | Counter | — |
| `processor.points.dropped` | Counter | `reason`（zero/accuracy/speed/duplicate/future） |
| `processor.segment.written` | Counter | `kind` |
| `processor.segment.rewrite.latency` | Timer | — |
| `processor.recalc.duration` / `.failed` | Timer / Counter | — |
| `processor.state.cache.miss` | Counter | — |

日志：**每 cycle 一行 info**（合批后，08 §4：`batches`/points/kept/dropped/late/tombstoned/recalcSkipped/segments/costMs/uploadLagMs；逐批明细在 debug——墓碑命中、迟到跳分段、重算让路这三种「有意丢弃」仍逐批 info），4xx 无关（processor 无 HTTP）。**坐标不上日志**（`PayloadMasking` 约束的同一原则），排查轨迹问题走库。

## 13. 配置项（`ProcessorProperties`，与 application.yaml 现有键对齐）

已存在、直接绑定的：`consumer-group`、`concurrency`、`poll-records`、`watermark-drift-ms`、`clean-accuracy-cm`、`clean-accuracy-lone-ms`、`clean-speed-max-mps`、`split-gap-ms`、`split-jump-m`、`stay-radius-m`、`stay-min-ms`、`stay-merge-gap-ms`、`dp-storage-epsilon-m`、`points-write-batch`、`dlq-max-retries`、`recalc-lock-ttl-sec`、`dirty-scan-interval-sec`。

需新增（建议同时补进 07 §3 配置总表）：`open-seg-max-points: 5000`、`device-state-cache-size: 25000`（容量法则：≥ 并发上报设备数，见 application.yaml 注释）、`future-ms: 600000`、`batch-timeout-ms: 60000`、`retry-backoff-ms: 2000`。

`@ConfigurationProperties("flowtrace.processor")` + `@EnableConfigurationProperties`，用 `data class` + 默认值；`application.yaml` 用的是 kebab-case，Kotlin 侧 camelCase 自动绑定（Spring Boot 4 relaxed binding）。

## 14. 测试清单（对着 06 §9）

| 层 | 用例 |
|---|---|
| `Ids` | 与 02 §8 golden vector 同值；换 namespace 结果变；`v5 != nameUUIDFromBytes`（防 v3 误用） |
| `GeoMath` | haversine 与已知距离（北京-上海 ≈1067km ±0.5%）；DP 偏距上界；单点/两点边界 |
| `StayDetector` | §8.4 用例表 5 条 |
| `SegmentBuilder` | 纯函数属性测试：随机点 → 段无缝覆盖 `[0,n)`、段按 startTs 有序、`Σ pointCount = n`（强制分段重叠除外）、`segmentId` 与输入无关的确定性 |
| `PointCleaner` | 规则逐条参数化 + 跨批 `lastKept` 延续 + `dt=0` 不误杀 |
| `OnlineSegmenter` | 批重放幂等（同一批处理两次，段表内容一致）；重平衡后从 DB 恢复；边界：gap 恰好 10min、jump 恰好 5000m |
| `DirtyDayRecalculator` | 迟到→重算→段与「全量离线重建」一致；锁冲突时在线管道只写点 |
| 集成 | podman compose（Kafka/Redis）+ 本地 PG：乱序/重复/迟到混合轨迹灌入 → 断言「点零重复、段可重算一致、重放结果不变」 |

`processor` 的单元测试**不需要** Spring 上下文（`SegmentBuilder`/`StayDetector`/`Cleaner` 全是纯函数），这也决定了这些类**不能**注入仓储——数据访问只能在 `OnlineSegmenter` / `Pipeline` 里做，`SegmentBuilder` 只吃 `List<TracePoint>` 吐 `List<Draft>`。这条分层是整套测试策略的前提。

## 15. 实现顺序（每步可独立验证）

1. `shared/model`：`Ids`（含 golden vector）+ `GeoMath` + 模型 → 单测全绿。
2. `StayDetector` + `MoveModeClassifier` + `SegmentBuilder`（纯函数，无 IO）→ 用例表 + 属性测试。
3. `storage-postgres` 三个仓储 + `storage-redis` 三个 Store → 用 Testcontainers 或本地 PG/Redis 跑通 CRUD。
4. `PointCleaner` + `DeviceState(Store)` → 单测。
5. `OnlineSegmenter`（接仓储，含恢复路径）→ 重放幂等测试。
6. `BatchPipeline` + `TraceBatchListener` + 错误处理器 + DLQ → 本地 Kafka 端到端灌 1000 条，看指标。
7. `DirtyDayRecalculator` → 与第 2 步的离线重建比对。
8. 压测与调参（`concurrency`、`open-seg-max-points`、缓存容量）。

第 2 步做完就能回答「段算法对不对」，第 5 步做完就能回答「重投会不会重复写」，这两件事是本模块 80% 的复杂度所在——不要反过来从 listener 开始写。
