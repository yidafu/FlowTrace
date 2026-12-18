# poll 攒批合并写（G 系列）——实现与压测报告

日期：2026-11-21　前置：[分段增量化](2026-11-21-segment-incremental.md)（F 系列）之后，落地 docs/design/09-performance.md §7 第 3 项「一次 poll 攒 N 批合并写」。

## 0. 一句话结论

**合批（poll-records=100 整 poll 一事务）在 c=4 把排空吞吐从 628 提到 692 批/s（19.4k → 21.1k 点/s，+10.2%）**，Hikari 等待从 16/16 打满降到 0，Redis 固定段 1.84 → 0.19ms/批；但大事务在并发下放大 PG 侧争用，**c=8 反而退化（578 批/s）——合批后 c=4 是新最优**。实测收益（+10%）低于模型预估（+20~28%）：db_points / db_segment 在大语句大事务下每批成本不降反升（+1.4ms），抵消了近一半固定段收益。

## 1. 改动清单

| 文件 | 改动 |
|---|---|
| `TraceBatchListener.kt` | 单记录监听 → **batch 监听**（`List<ConsumerRecord>` + 末尾一次 ack）；坏消息逐条 DLQ 后继续处理同 cycle 好消息；毒丸判定放宽为 cycle 墙钟；摘要日志改 cycle 级 |
| `BatchPipeline.kt` | 新增 `processAll(messages)`：一次 MGET 墓碑、一次 MGET 读水位、一次多键 EVAL 推水位、一次 MGET 重算锁；**单事务跨全部批**（点合并一次 INSERT + 逐批分段 flush / 迟到补偿登记）；`process()` 保留为 N=1 退化路径 |
| `TombstoneStore` / `WatermarkStore` / `RecalcLockStore`（infra 接口） | 各加批量方法 `filterTombstoned` / `maxSeenTsBatch` + `writeIfGreaterBatch` / `filterLocked`（空入参不打 Redis） |
| `RedisTombstoneStore` / `RedisWatermarkStore` / `RedisRecalcLockStore` | MGET 实现；水位批量推进用**多键一次 EVAL** Lua（多键脚本要求同 slot，当前单体 Redis 满足） |
| `RecalcGuard` | 批量查询，失败按「全部已加锁」（宁少分段） |
| `ProcessorKafkaConfig` | **`setBatchListener(true)` 显式声明**（见 §4 踩坑） |
| `ProcessorProperties.pollRecords` / application.yaml | 注释改口径：合批 cycle 批数上限，重放放大 = 该值 |
| `ProcessorMetrics` | stage 计数口径 = cycle 数的说明 |
| 测试 | PipelineFixture 批量替身 + `pointsWriteCalls` 计数；BatchPipelineTest +4 合批用例、ListenerTest 改批式 +2 用例（好坏混投 / 全坏 ack）；**137 全绿** |

语义保持：点/段单事务原子性、幂等派生、降级方向（墓碑抛出、水位不判迟到、锁宁严不宽）都不变。

## 2. 实验口径

与 F 系列完全一致：4C8G（JVM `-Xms2g -Xmx4g -XX:ActiveProcessorCount=4`、`FLOWTRACE_PROCESSOR_CONCURRENCY=4/8`、Hikari 16），PG `effective_cache_size=3GB / work_mem=8MB / max_wal_size=4GB / max_parallel_workers_per_gather=0`，20k 设备 / 10% 补传 / 补传间隔 60s / 90s 稳态 / `--processes 2`，每轮前 truncate。差异：runId 前缀不同（客户端闭环相位略有随机性）。

## 3. 结果

### 3.1 排空与稳态（对账自应用日志 `processor 批处理完成`）

| 指标 | F1（增量化，逐批事务） | **G1（合批，c=4）** | F2（增量化，c=8） | **G2（合批，c=8）** |
|---|---|---|---|---|
| 排空吞吐 | 628 批/s = 19,444 点/s | **692 批/s = 21,132 点/s（+10.2%）** | 未测到（稳态跟住） | 578 批/s = 20,997 点/s |
| 单批墙钟（run 均值） | 8.95ms | **8.27ms（−7.6%）** | 12.93ms | 16.07ms |
| 峰值秒 | — | 1,100 批/s = 34.8k 点/s | — | 1,085 批/s = 41.3k 点/s |
| Hikari 等待峰值 | 16/16 打满 | **0** | 16/16 打满 | 5/16 |
| cycle 均值 | —（每批一事务） | 85.2 批/cycle（≤100） | — | 61.6 批/cycle |
| 接入成功率 / 429 / DLQ | 100% / 0 / 0 | 100% / 0 / 0 | 100% / 0 / 0 | 100% / 0 / 0 |

### 3.2 G1 单批摊薄分解（c=4，vs F1 逐批事务）

| stage | F1 ms/批 | G1 ms/批（摊薄） | 变化 |
|---|---|---|---|
| db_txn 残差（BEGIN/COMMIT/fsync） | 0.47 | **0.03** | −93%（提交按 cycle 摊薄） |
| Redis（墓碑+水位+重算锁，4 RT） | 1.84 | **0.19** | −90%（MGET/EVAL 各一次） |
| decode | 0.05 | 0.02 | −70% |
| clean（state 回源+逐点） | 0.33 | 0.35 | 持平 |
| db_points（点 INSERT） | 3.21 | **3.58** | +12%（500 行大语句） |
| db_segment（段 flush） | 3.06 | **4.06** | +33%（大事务下 PG 争用） |
| **合计** | **8.95** | **8.27** | **−7.6%** |

**为什么低于模型预估（+20~28%）**：模型假设行写入边际成本不变，实测大语句（500 行 × 19 参数）与 4 并发大事务让 db_points/db_segment 每批 +1.37ms，抵消近一半固定段收益（−2.1ms）。净收益 +0.7ms/批 ≈ +10% 吞吐。

### 3.3 c=8 退化（G2）

单批 8.27 → 16.07ms（+94%），全 stage 等比例膨胀：db_points 3.58 → 5.78、db_segment 4.06 → 7.95、clean_state 0.31 → 1.68。机制：合批后每个事务 ≈ 60 批 × 130+ 条语句、墙钟 ≈ 1s，**8 个并发大事务把 PG 的 WAL/缓冲/CPU 争用放大**——逐批小事务时代并发靠语句间隙交错执行，大事务时代并发只会互相拖慢。**合批把「加并发买吞吐」的结论翻了过来：c=4 优于 c=8。**

### 3.4 事务与连接池收益（c=4）

事务速率 628 tx/s → **8.1 tx/s**（×77 降低）；PG 提交压力、fsync、`LWLock: WALWrite` 随之消失；Hikari 峰值等待 0——**§7 第 3 项的「随后扩池」不再需要**（池从未是处理侧的真瓶颈，合批后更不是）。

## 4. 踩坑：batch 监听必须显式声明

`@KafkaListener` 方法签名带 `List<ConsumerRecord>` **不会**被 spring-kafka 4.1.2 自动识别为 batch 监听：容器走 record 路径把 payload 字节当 `ConsumerRecord` 传入，每条消息 `ClassCastException`；且该失败路径上配置的 `ExponentialBackOff` 未按预期生效（`DefaultErrorHandler` 报 `FixedBackOff[0,0] exhausted`），**5.5 万条消息被逐条 seek 跳过丢掉**（数据为合成压测数据，且客户端全部 2xx——「接入成功 ≠ 已处理」，靠 `ft_processor_points_total{inserted}=0` 才发现）。修复：`traceProcessorContainerFactory` 显式 `setBatchListener(true)`。

两笔学费：① batch 模式要显式开关，别赌签名探测；② **验证处理侧是否真的在处理要看 `ft_processor_points_total{inserted}` 与 DB 行数，不能只看客户端 2xx**。

## 5. 遗留

1. **poll-records 扫描**：大语句膨胀集中在 500 行语句，`poll-records` 降到 32~50 可能以更小的 Redis 摊薄换回 db 段的膨胀，值得扫一轮（纯配置）。
2. **c=8 的 clean_state 1.68ms 归因**未拆（CPU 让渡 ×2 vs Caffeine bin 竞争 vs miss 回源），c=8 已是劣选、优先级低。
3. 端到端延迟：合批给单批加了一个 cycle 的排队（≤100 批 ≈ 1s），对「端到端 <1min」目标无影响，但实时通道的延迟分布要用真实舰队复测。

## 6. 复现命令

```bash
# PG（4C8G 口径，逐条执行；复测后 alter system reset 还原）
PGPASSWORD=admin123 psql -h localhost -U postgres -d flowtrace -c "alter system set effective_cache_size='3GB';"
# … work_mem='8MB'、max_wal_size='4GB'、max_parallel_workers_per_gather=0
PGPASSWORD=admin123 psql -h localhost -U postgres -d flowtrace -c "truncate trace_point, trace_batch, trace_segment, dirty_day;"

# 应用（G1 口径；G2 把 CONCURRENCY 换 8）
FLOWTRACE_PROCESSOR_CONCURRENCY=4 SPRING_DATASOURCE_HIKARI_MAXIMUMPOOLSIZE=16 \
java -Xms2g -Xmx4g -XX:ActiveProcessorCount=4 -jar backend/flowtrace-app/build/libs/flowtrace-app-0.0.1-SNAPSHOT.jar

# 压测（与 F1/F2 同参）
.venv/bin/python scripts/upload-loadtest.py --devices 20000 --duration 90 --ramp-up 10 \
  --backfill-ratio 0.1 --backfill-interval-ms 60000 --processes 2 --with-server-metrics
```

对账：日志 `processor 批处理完成`（cycle 级，`batches=` / `points=` / `costMs=`）聚合逐秒吞吐；`ft_processor_stage_seconds_{count,sum}` 除以总批数得每批摊薄（count 口径 = cycle 数）；平均 cycle 批数 = 总批数 ÷ cycle 行数。
