# deploy

本地开发依赖编排（podman compose）。

## 依赖服务

| 服务 | 镜像 | 宿主机地址 | 容器网络地址 | 用途 |
| --- | --- | --- | --- | --- |
| Kafka | apache/kafka:3.9.0（KRaft 单节点） | `localhost:9092` | `kafka:29092` | 轨迹批次消息（topic `trace.batch.v1`，key=deviceId） |
| Redis | redis:7-alpine（AOF 开启） | `localhost:6379` | `redis:6379` | 最新位置 `rt:pos:*`、批幂等 `idem:batch:*`、限流 |
| Prometheus | prom/prometheus:v3.1.0（保留 7d） | `localhost:9090` | `prometheus:9090` | 抓宿主机 backend 的 `/actuator/prometheus` |
| Grafana | grafana/grafana:11.5.0 | `localhost:3000` | `grafana:3000` | 看板（数据源与看板自动装载） |

四个服务**默认全部启用**，`podman compose up -d` 一次拉起，没有 profile 或 `--profile` 开关。

## 启动 / 停止

```bash
# macOS 首次或重启后需保证 podman machine 在运行
podman machine start

cd deploy
podman compose up -d      # 拉起
podman compose ps         # 查看状态（等 healthy）
podman compose down       # 停止，保留数据卷
podman compose down -v    # 停止并清空 Kafka/Redis 数据
```

## 验证

```bash
# Kafka：列出 topic（首次被服务写入时自动创建 trace.batch.v1，默认 8 分区）
podman exec flowtrace-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Redis
podman exec flowtrace-redis redis-cli ping   # PONG

# Prometheus：抓取目标是否 up（backend 没启动时 flowtrace-backend 会是 down，属正常）
curl -s localhost:9090/api/v1/targets | grep -o '"health":"[a-z]*"'

# 后端指标是否真的暴露（先确认 8080 已起）
curl -s localhost:8080/actuator/prometheus | grep -c '^http_server_requests'
```

## 监控（Prometheus + Grafana）

- **Prometheus** <http://localhost:9090>：`Status → Targets` 里应有 `flowtrace-backend`（`host.docker.internal:8080`）。改完 `prometheus/prometheus.yml` 热加载：`curl -X POST localhost:9090/-/reload`。
- **Grafana** <http://localhost:3000>：匿名可看（Viewer），`admin/admin` 可编辑。首页即 `FlowTrace 概览` 看板（数据源与看板均来自 `grafana/provisioning/`，不用手工配）。
- 采集口径：后端 `application.yaml` 的 `management.endpoints.web.exposure.include` 必须含 `prometheus`；分位数面板依赖 `management.metrics.distribution.percentiles-histogram.http.server.requests=true`（已配）。
- 看板 12 个面板：上报 QPS / 5xx 占比 / 耗时 p95-p99、Kafka 积压、限流命中、处理点数、JVM 堆、Hikari，外加 07 §4 的**失败面**（错误码 / 死信 / Kafka 投递失败）、脏日重算积压与**实时位置投影**（failed+dropped 告警口径）。指标名口径见 `docs/design/07-deploy-observability.md §4`。
- 计数器/埋点首次自增前不会出现在 `/actuator/prometheus`，面板用 `or on() vector(0)` 兜 0 基线。**必须是 `or on()`**：直接写 `or vector(0)` 会无条件追加一条空标签 0 序列（`sum by (...)` 的结果与空标签集不匹配），图上会多一条无名线。
- 看板文件是 `grafana/dashboards/flowtrace-overview.json`，UI 改动会在 30s 后被覆盖，长期修改请改文件。

### 容器回连宿主机的地址

Prometheus 抓的是宿主机上的 `./gradlew :flowtrace-app:bootRun`，靠 `extra_hosts: host.docker.internal:host-gateway` 解析。podman 上若报无法解析，把 `prometheus/prometheus.yml` 的 target 换成 podman 内置的 `host.containers.internal:8080`。

## 说明

- Kafka 为 KRaft 单节点（broker+controller 合一），无 ZooKeeper；cluster id 由镜像首次格式化时生成并持久化在 `kafka-data` 卷。
- 开发环境自动建 topic、默认 8 分区；生产 32 分区拓扑见 `docs/design/01-overview.md` §8。
- PostgreSQL 不在本 compose 内（表结构由 Exposed `SchemaUtils` 管理，另行本地安装或后续按需补充）。
- Prometheus 指标保留 7 天（`prometheus-data` 卷）；`down -v` 会一并清空 Kafka/Redis/Prometheus/Grafana 数据。
