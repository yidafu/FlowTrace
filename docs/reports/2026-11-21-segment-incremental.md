# 2026-11-21 分段增量化终版验证（F1/F2/F3）

> 目标：落地 09 §7 第 2 项「分段增量化」后，在**清空全部历史数据**的环境（Kafka/Prometheus/Grafana 卷删除重建、PG truncate、PG 参数回到 4C8G 口径）里重跑终版压测，给出 09 的最终结论。
> 关联：[09 性能与容量](../design/09-performance.md)、[2026-11-21 4C8G 复测报告](2026-11-21-4c8g-verification.md)（E1/E2 基线）。
> 原始 JSON：`scripts/.gen/f1-seg-incr-c4.json`、`f2-seg-incr-c8.json`、`f3-seg-incr-150k.json`；服务日志 `backend/scripts/.gen/app-final-f{1,2,3}.log`。

---

## 0. 一句话结论

**单批成本 13.97 → 8.95ms（−36%），排空 356 → 628 批/s（×1.77 ≈ 19.4k 点/s）；c=8 在 2 万台舰队下已实时跟住受理（稳态 647 批/s ≈ 19.5k 点/s，积压 gauge 峰 1,762、5 秒排空）。** 接入侧复验零失败零 429。`db_segment` 从 40% 降到 34%，与 `db_points`（36%）并列第一，但绝对值已进入「再压需要动 SQL 形态」的区间；下一层是 poll 合批（§7 第 3 项）与连接池。

## 1. 本次改动（09 §7 第 2 项落地）

| 改动 | 位置 | 效果 |
|---|---|---|
| **闭合 flush 不再整窗重写**：前缀段（第一个重算段之前）用 `finalizeOpenRange` 只翻 `status`（不改 `end_ts`，带 `status = OPEN` 条件幂等），尾部照旧「删 + 写」；内容全复用时只翻状态、不删不写 | `OnlineSegmenter.flush` + `TraceSegmentRepository.finalizeOpenRange`（新增） | 整窗 DELETE+INSERT 只剩「首个 flush（无复用基线）」；切分闭合 / 点数到顶 / 水位封口全走增量 |
| **段写入改单条多行 INSERT**：`INSERT ... VALUES (...),(...) ON CONFLICT (start_ts, segment_id) DO NOTHING`（19 列，按 columnType 绑定），替换 Exposed `batchInsert(ignore=true)`（JDBC batch，与点写入修复前同款问题） | `TraceSegmentRepository.insertDraftsInTx` | `replaceDayRange`/`insertDrafts`（迟到重算）同享 |
| **clean 拆子阶段计时**：`clean_state`（getOrLoad，含 miss 回源 SQL）/ `clean_points`（逐点清洗） | `BatchPipeline` + `ProcessorMetrics` KDoc | 归因可见：clean 2.04ms 里 **87% 是 clean_state（LRU miss 回源）** |
| **设备状态缓存对齐舰队**：`device-state-cache-size` 2000 → 25000 | `application.yaml` | 2 万设备 vs 2k 缓存时 90% 批走 miss 路径：3 条回源 SQL + 淘汰触发一次 OPEN flush + **重载后 drafts 为空导致首 flush 又是整窗重写**——这是 E1/E2 里 clean 与 db_segment 偏高的隐性放大器 |

测试：`OnlineSegmenterTest` 12 → 15 用例（新增「闭合只重写变化尾巴+前缀翻状态」「闭合且全复用只翻状态」）；`BatchPipelineTest` 9 用例全绿（含此前 fixture 缺事务管理器的 7 红转绿）。

## 2. 实验口径（与 E1/E2 完全同源）

- 应用：`java -Xms2g -Xmx4g -XX:ActiveProcessorCount=4`，`FLOWTRACE_PROCESSOR_CONCURRENCY=4/8`，Hikari 16（环境变量注入）。
- PG：4C8G 参数（`effective_cache_size=3GB`、`work_mem=8MB`、`max_wal_size=4GB`、`max_parallel_workers_per_gather=0`、`checkpoint_completion_target=0.9`，`synchronous_commit=on`）——与 4C8G 复测报告 §7 相同。
- 环境**全部清空重建**：`flowtrace_kafka-data` / `flowtrace_prometheus-data` / `flowtrace_grafana-data` 卷删除后 `podman compose up -d`（redis 卷保留）；每轮前 `TRUNCATE trace_point, trace_batch, trace_segment, dirty_day`。
- 负载：`scripts/upload-loadtest.py --devices 20000 --duration 90 --ramp-up 10 --backfill-ratio 0.1 --backfill-interval-ms 60000 --processes 2 --with-server-metrics`（F3 用 150k 设备 / `--processes 3 --workers 24`，对齐 A4）。
- 对账：稳态/排空窗口按 runId 前 10 位（MMDDHHmmss）切；处理吞吐由应用日志 `processor 批处理完成` 行聚合；stage 均值取 `/actuator/prometheus` 的 `ft_processor_stage_seconds_{count,sum}`（run 全程均值）。

## 3. E（基线）vs F（增量化后）

stage 为 run 全程均值（F1 62,038 批 / F2 61,882 批；E1/E2 同口径）：

| stage / 指标 | E1（c=4） | **F1（c=4）** | Δ | E2（c=8） | **F2（c=8）** | Δ |
|---|---|---|---|---|---|---|
| **单批 total** | 13.97ms | **8.95ms** | **−36%** | 16.10ms | **12.93ms** | −20% |
| db_segment | 5.57ms（40%） | **3.06ms（34%）** | −45% | 5.26ms | 4.62ms | −12% |
| clean | 2.04ms（15%） | **0.33ms（4%）** | **−84%** | 3.39ms | 0.53ms | −84% |
| db_points | 3.48ms（25%） | 3.21ms（36%） | −8% | 4.33ms | 4.52ms | ≈ |
| 固定段（tombstone/水位/重算/decode/status） | ≈2.2ms | 1.89ms | ≈ | ≈3.1ms | 2.66ms | ≈ |
| db_txn 残差（事务管理+fsync） | ≈0.4–0.7ms | 0.47ms | ≈ | ≈0.7ms | 0.49ms | ≈ |
| 稳态入库 | 8,381 点/s | **10,709 点/s** | +28% | 15,081 点/s | **19,539 点/s** | +30% |
| **排空** | 356 批/s ≈ 10.9k 点/s | **628 批/s ≈ 19.4k 点/s** | **×1.77** | 564 批/s ≈ 17.1k 点/s | **跟住受理，无实质积压** | — |
| lag gauge 峰 | 4,829 | 3,711 | −23% | — | **1,762** | — |
| Hikari 排队峰 | 6/16 | 18/16 | — | 16/16 打满 | 16/16 打满 | — |
| costMs（日志墙钟） | p50=5 / p90=16 / p99=131 | 稳态 p50=4 / p99=194；排空 p50=2 / p99=41 | — | — | 稳态 p50=4 / p99=119 | — |

F1/F2 单批分解（和恰为 total）：

- **F1（c=4）8.95ms** = db_points 3.21 + db_segment 3.06 + db_txn 残差 0.47 + 固定段 1.89（tombstone 0.50 + 水位 0.90 + 重算锁 0.44 + decode 0.04 + status 0.01）+ clean 0.33（state 0.27 + points 0.05）。
- **F2（c=8）12.93ms** = db_points 4.52 + db_segment 4.62 + 残差 0.49 + 固定段 2.66 + clean 0.53（state 0.47 + points 0.06）。c=8 比 c=4 每批贵 4ms：8 线程共享 Hikari 16 与 PG 写路径的排队（与 E1→E2 的放大方向一致，绝对值已随增量化下移）。

## 4. F3：接入探针（150k 设备，对齐 A4）

| 项 | A4（上午，增量化前） | **F3（增量化后）** |
|---|---|---|
| 稳态受理 | 2,863 批/s ≈ 108,266 点/s | **1,888 批/s ≈ 58,156 点/s** |
| 成功率 / 429 / Kafka 失败 / DLQ | 100% / 0 / — / — | **100% / 0 / 0 / 0** |
| 客户端时延 p50/p95/p99 | — / 70ms / 150ms | 50ms / 70ms / 200ms |
| 服务端 http mean | 23.3ms | 41.3ms |
| avg_batch_points | 37.8 | 30.8 |

- **接入侧依旧零失败零 429**；两轮都未测到服务端上限，且**两轮都是压测客户端先到顶**：客户端是闭环模型（3 进程 × 24 workers），吞吐上限 ≈ `workers ÷ 服务端单请求延迟`——A4 23.3ms → ~2.9k 批/s（实测 2,863）；F3 41.3ms → ~1.7k 批/s（实测 1,888）。服务端延迟抬高的同时客户端吞吐自动下移，`avg_batch_points` 也随舰队随机相位变化（37.8 vs 30.8）——**两轮口径不完全可比，108k 是接入侧历史最高实测，F3 复验的是「零失败」而非「同吞吐」**。
- 附带观察：F3 的积压（~13 万批 gauge 峰）在大库（数百万行）排空速率 ~325 批/s，约为空库排空（628）的一半——「随库增长略降」的实证；F1/F2 的 headline 数字均取自 truncate 后空库，与 E1/E2 同口径。

## 5. 遗留与下一步

1. **c=8 处理上限未测到**：F2 的稳态 647 批/s 是「跟住 2 万台受理」的值，不是饱和值（排空尾部因 poll 饿星只跑到 ~366 批/s，不具代表性）。测真实 c=8 上限需要更大舰队（如 4 万台）。
2. **Hikari 16 在 c=8 仍打满**（F2 排队峰 16）：§7 第 3 项「poll 攒 N 批合并写」+ 扩池的顺序不变。
3. **db_points（36%）与 db_segment（34%）并列新大头**：两者合计 6.3ms，都在单事务内；下一步合批把 N 批的这笔固定成本摊薄，比继续压单条 SQL 的 ROI 高。
4. F3 的服务端延迟链（41.3ms）未逐段归因（幂等 Redis / Kafka send / 台账 INSERT / Hikari 排队），接入侧要突破客户端闭环上限需要 `--workers`/`--processes` 加压复跑。

## 6. 复现命令

```bash
# 清环境（本轮起点的做法）
cd deploy && podman compose down
podman volume rm flowtrace_kafka-data flowtrace_prometheus-data flowtrace_grafana-data
podman compose up -d   # 等 healthy

# PG 参数（4C8G 口径）+ 清库
psql -d flowtrace -c "alter system set effective_cache_size='3GB'"   # work_mem=8MB / max_wal_size=4GB /
                                                                      # max_parallel_workers_per_gather=0 /
                                                                      # checkpoint_completion_target=0.9
psql -d flowtrace -c "select pg_reload_conf()"
psql -d flowtrace -c "truncate trace_point, trace_batch, trace_segment, dirty_day"

# 应用（F1 口径；F2 把 CONCURRENCY 换 8）
FLOWTRACE_PROCESSOR_CONCURRENCY=4 SPRING_DATASOURCE_HIKARI_MAXIMUMPOOLSIZE=16 \
java -Xms2g -Xmx4g -XX:ActiveProcessorCount=4 -jar backend/flowtrace-app/build/libs/flowtrace-app-0.0.1-SNAPSHOT.jar

# 压测（F1/F2；F3 换 --devices 150000 --duration 60 --processes 3 --workers 24）
.venv/bin/python scripts/upload-loadtest.py --devices 20000 --duration 90 --ramp-up 10 \
  --backfill-ratio 0.1 --backfill-interval-ms 60000 --processes 2 --with-server-metrics
```
