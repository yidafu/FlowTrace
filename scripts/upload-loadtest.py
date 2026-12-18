#!/usr/bin/env python3
"""轨迹上报真实场景压测：模拟「设备舰队」按端侧真实节奏上报 POST /v1/traces/batch。

压测模型不是「按目标 QPS 匀速打点」，而是按 AGENTS.md「端侧采样 / 端侧上报」的真实行为：
每台虚拟设备有自己的轨迹、自己的采样节奏、自己的上传定时器，聚合出来的 QPS 只是结果，
不是输入。这样跑出来的曲线才是服务端在真实流量下的曲线（小批多、请求密度随运动状态变化）。

一、每台设备在做什么（= 端侧 SDK 的行为）

    采样        按运动档位取点：静止 300s / 步行 20s / 骑行 10s / 驾车 8s（--motion mix = 车队混合）
    上线        车队在 --ramp-up 内陆续上线，且首次上报相位在 [0,30s) 内随机铺开
                （真实车队任一刻的「距上次上报时长」是均匀分布；不铺相位会锁相成每 30s 一个尖峰）
    实时触发    ① 距上次上报 ≥ nextUploadIntervalSec（缺省 30s，**以服务端下发值为准**，模拟端侧调速）
                ② 单批上限 20 点（采样更密或关键点连发时才提前触发；30s 定时是常态）
                ③ 没有新点就不发（静止设备 300s 一个点，5 分钟才一批——真实占比会拉低整体 QPS）
    补传        补传型设备（--backfill-ratio）每 5min 从「历史积压」里抽 500 点大批上传，
                时间戳整体向更早回溯（真有积压就是这么排水的），与实时通道互不阻塞；
                补传节奏**不受**服务端下发的 30s 间隔影响（那是实时通道的调速参数）
    失败重试    5s/30s/2min/10min/30min 指数退避 + 抖动；不同设备错开，不形成同步重试尖峰
    确定性失败  4xx（422/413）不重试，整批丢弃（真实 SDK 行为），并单独计数——出现即说明压测数据不合规
    连接        HTTP keep-alive 复用（真机不会每批三次握手）；连接被关则重连并用同一 batchId 重发一次
                （服务端幂等保证安全，重发次数单独计数）

    开跑前还有一道自检（self_check）：按服务端校验口径抽查生成的批次——时间戳是否在未来 10min /
    48h(实时)·7d(补传) 窗口内、点数是否超上限、批内 ts 是否升序。数据不合规就直接退出（码 2），
    不拿「成功率不达标」去掩盖「压测数据本身有问题」。**这道检查是有来由的**：静止设备按 20 个点攒批
    会把时间轴推到未来十几分钟，服务端整批 422。

二、能压出来的东西 / 压不出来的东西

    能：接入段（解码/校验/限流/幂等/Kafka）在真实批尺寸与请求密度下的吞吐与延迟；
        大批补传对小批实时的干扰（两者混在同一进程/同一入口）；限流是否会误伤正常设备。
    不能：端侧 SQLite 队列、弱网重传、真实网络 RTT。本脚本走本机 loopback，延迟里没有公网成本；
        要含网关，把 --url 指到网关即可（--token 配 Bearer）。

三、会写脏数据（本地压测必读）

    压测走的是真实链路，OK 的批次会进 Kafka 并由 processor 落库：`device` / `trace_batch` /
    `trace_point` / `trace_segment` 都会留下 `lt-dev-*` 设备的数据（本地 2000 设备跑 1 分钟约
    20 万点）。清理时按前缀删，顺序：点 → 段 → 批 → 设备；Redis 里还有 `idem:batch:*`、`wm:dev:*`，
    需要重灌同一批设备时要一并清掉（见 scripts/replay-track.py 顶部说明）。

        DELETE FROM trace_point   WHERE device_id LIKE 'lt-dev-%';
        DELETE FROM trace_segment WHERE device_id LIKE 'lt-dev-%';
        DELETE FROM trace_batch   WHERE device_id LIKE 'lt-dev-%';
        DELETE FROM device        WHERE device_id LIKE 'lt-dev-%';

四、怎么放大到目标容量

    聚合吞吐 ≈ 设备数 × 单设备点速（1 / 采样间隔），批次数 ≈ 实时设备数 / 30s + 补传设备数 / 300s。
    10 亿点/天 ≈ 11.6k 点/s，「步行 20s」需要 ~23 万设备，单机脚本扛不住；
    压测放大要用「少设备 × 大补传」：`--devices 20000 --backfill-ratio 0.5 --backfill-points 500`
    约 1.7k 点/s，再配合 `--processes 4` 顶到更高。报告里的「等效点/天」可直接对照容量目标。

    本机实测参考（M 系列 Mac，loopback，后端与 PG/Kafka/Redis 同机；3000 设备 = 2700 实时 + 300 补传）：
    - **10 分钟浸泡**（3 进程 × 24 线程）：84.9 批/s、697 点/s（≈60 百万点/天）、p95 20ms、p99 50ms、
      成功率 100%、`ft_processor_lag` 峰值 14 条、压测机 CPU 0.06 核；逐分钟无衰减，无 429/5xx；
      客户端 accepted 与库里 `trace_point` 逐条对上（稳态 418122 点 / 全窗口 451880 点，零丢失）。
    - `--mode encode` 满速上限约 7.9k 批/s：这批参数下瓶颈不在压测机，要加压就加设备数/进程数。
    - 补传占比 10%（500 点/批）时，补传贡献约 72% 的点数（503 / 697 点/s）——「点数」由补传主导，
      「批次数」由实时主导，看报告时别把两者混着理解。

依赖：python3 + protobuf 运行时（`python3 -m pip install protobuf`）+ protoc（`brew install protobuf`）。
点生成与编码**复用** scripts/gen-and-upload.py（TrackSimulator / build_request / encode），
保证压测流量与联调脚本、SDK 走同一套 Protobuf + Delta + GZIP 链路。

示例：
    # 先不连服务端，只压「编码 + 组包」链路，得到压测机自身的天花板（batch/s）
    python3 scripts/upload-loadtest.py --mode encode --devices 2000 --duration 5

    # 默认真实车队：1000 台设备混合运动、10% 补传，压 2 分钟（稳态至少跑 3 个上报周期）
    python3 scripts/upload-loadtest.py --devices 1000 --duration 120

    # 大批补传压力（500 点/批，检查 256KB 载荷上限与解压开销）
    python3 scripts/upload-loadtest.py --devices 20000 --backfill-ratio 0.5 --duration 300

    # 经过网关 + 真实鉴权，并读服务端指标对齐「客户端 2xx」与「服务端 accepted」
    python3 scripts/upload-loadtest.py --url https://gw.example.com/v1/traces/batch \\
        --token "$TOKEN" --with-server-metrics --duration 120

    # 只发几批看清每批状态与耗时（冒烟；窗口太短，判定会提示样本不足）
    python3 scripts/upload-loadtest.py --devices 3 --duration 2 --ramp-up 0 --warmup 0

退出码：0 = 稳态成功率达标且无 5xx/限流；1 = 成功率不达标 / 出现 5xx / 连接失败 / 被限流；
        2 = 自检不通过（生成的批次不合服务端口径）或出现确定性失败（422/413）。
"""

from __future__ import annotations

import argparse
import heapq
import http.client
import importlib.util
import json
import math
import multiprocessing as mp
import random
import sys
import threading
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from unicodedata import east_asian_width
from urllib.parse import urlsplit

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
GEN_DIR = SCRIPT_DIR / ".gen"

# --------------------------------------------------------------------------- 端侧真实节奏（AGENTS.md）

# 动态采样：静止 5min 降频、步行 20s/20m、骑行 10s/10m、驾车 5-10s/30m
SAMPLE_MS = {"static": 300_000, "walking": 20_000, "cycling": 10_000, "driving": 8_000}
# 车队构成（--motion mix 时的抽样权重）：以步行为主，少量驾车与静止
MOTION_WEIGHTS = {"walking": 0.55, "driving": 0.25, "cycling": 0.12, "static": 0.08}

REALTIME_INTERVAL_MS = 30_000   # 实时通道基础节奏（服务端 interval-base-sec = 30）
BACKFILL_INTERVAL_MS = 300_000  # 补传：WiFi + 充电时批量上传，5min 一轮
MAX_POINTS = {"realtime": 20, "backfill": 500}  # 攒够 ~20 点即发；补传上限 500 点

# 端侧指数退避（秒），失败后按序号取，末位长期保持
RETRY_BACKOFF_S = (5, 30, 120, 600, 1800)
# 服务端下发间隔的合理区间（interval-min-sec / interval-max-sec）
INTERVAL_CLAMP_MS = (10_000, 300_000)

# 服务端限流口径（application.yaml flowtrace.upload.limit-*）：超出说明压测参数不合真实场景
LIMIT_BATCH_PER_MIN = {"realtime": 12, "backfill": 6}
LIMIT_POINTS_PER_MIN = 6_000

# 子进程提前量：spawn 启动 + 建连需要时间，父进程给一段统一预热窗再正式开跑
START_LEAD_S = 1.5


# --------------------------------------------------------------------------- 复用联调脚本的点生成与编码


def load_helper():
    """按路径加载 scripts/gen-and-upload.py（文件名带连字符，不能直接 import）。"""
    path = SCRIPT_DIR / "gen-and-upload.py"
    if not path.exists():
        sys.exit(f"找不到 {path}：点生成与编码复用该脚本，请先确认仓库完整")
    spec = importlib.util.spec_from_file_location("flowtrace_gen_and_upload", path)
    module = importlib.util.module_from_spec(spec)
    # 必须先登记到 sys.modules：脚本里有 @dataclass，dataclasses 会按模块名回查 sys.modules
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)  # 只定义函数/常量，主流程有 __main__ 保护
    return module


GU = load_helper()


# --------------------------------------------------------------------------- 统计


# 延迟直方图：桶上界（ms）。低延迟段细、长尾粗，相对误差 < 10%，
# 好处是跨进程合并只需按桶累加（不用传几百万个样本），p95/p99 也不会被单机内存拖死。
LAT_EDGES_MS = (
    0.5, 1, 2, 3, 5, 7, 10, 15, 20, 30, 50, 70, 100, 150, 200,
    300, 500, 700, 1_000, 1_500, 2_000, 3_000, 5_000, 10_000,
)
CHANNELS = ("realtime", "backfill")


def new_hist() -> list[int]:
    return [0] * (len(LAT_EDGES_MS) + 1)


def record_hist(hist: list[int], ms: float) -> None:
    for idx, edge in enumerate(LAT_EDGES_MS):
        if ms <= edge:
            hist[idx] += 1
            return
    hist[-1] += 1


def hist_percentile(hist: list[int], pct: float) -> float | None:
    """返回近似分位（取桶上界，即「≤X ms」的保守值）。"""
    total = sum(hist)
    if total == 0:
        return None
    target = total * pct / 100.0
    acc = 0
    for idx, count in enumerate(hist):
        acc += count
        if acc >= target:
            return LAT_EDGES_MS[idx] if idx < len(LAT_EDGES_MS) else LAT_EDGES_MS[-1] * 1.2
    return LAT_EDGES_MS[-1]


def new_channel_stats() -> dict:
    return {
        "batches": 0, "ok": 0, "fail": 0, "points": 0, "accepted": 0,
        "dup": 0, "limited": 0, "det_fail": 0, "bytes": 0, "encode_ms": 0.0,
    }


def new_stats() -> dict:
    return {
        "devices": {ch: 0 for ch in CHANNELS},
        "total": {ch: new_channel_stats() for ch in CHANNELS},
        # steady = 剔除 ramp-up 与 warm-up 后的稳态窗口，报告主指标只看它
        "steady": {
            ch: {**new_channel_stats(), "lat": new_hist(), "sched": new_hist()}
            for ch in CHANNELS
        },
        "status": {},
        "error_codes": {},
        "idle_skips": 0,
        "retries": 0,
        "conn_retries": 0,
        "fatal_samples": [],
        "notes": [],
        "series": {},
        "cpu_s": 0.0,
        "started_at": 0.0,
        "ended_at": 0.0,
    }


def merge_stats(dst: dict, src: dict) -> dict:
    for ch in CHANNELS:
        for key, value in src["total"][ch].items():
            dst["total"][ch][key] += value
        for key, value in src["steady"][ch].items():
            if key in ("lat", "sched"):
                for i, count in enumerate(value):
                    dst["steady"][ch][key][i] += count
            else:
                dst["steady"][ch][key] += value
        dst["devices"][ch] += src["devices"][ch]
    for key in ("status", "error_codes"):
        for name, value in src[key].items():
            dst[key][name] = dst[key].get(name, 0) + value
    for key in ("idle_skips", "retries", "conn_retries", "cpu_s"):
        dst[key] += src[key]
    for second, row in src["series"].items():
        cur = dst["series"].setdefault(second, [0, 0, 0, 0, 0.0, 0])
        for i, value in enumerate(row):
            cur[i] += value
    for sample in src["fatal_samples"]:
        if len(dst["fatal_samples"]) < 3:
            dst["fatal_samples"].append(sample)
    dst["notes"].extend(src["notes"])
    if src["started_at"]:
        dst["started_at"] = min(dst["started_at"], src["started_at"]) if dst["started_at"] else src["started_at"]
    dst["ended_at"] = max(dst["ended_at"], src["ended_at"])
    return dst


# --------------------------------------------------------------------------- 设备与调度


@dataclass
class Device:
    """一台虚拟设备：自己的轨迹模拟器、采样节奏、上传定时器与退避状态。"""

    idx: int
    device_id: str
    user_id: str
    channel: str
    motion: str
    sample_ms: int
    max_points: int
    interval_ms: int
    sim: object
    ctx: SimpleNamespace
    start_at: float            # 设备上线时刻（ramp-up 内铺开）
    last_at_ms: int = 0        # 上次结算采集的时刻（用于把墙钟时间累加成 pending_ms）
    pending_ms: int = 0        # 已采未发的时间（换成点数向下取整，避免时间轴漂移）
    backlog_cursor_ms: int = 0  # 补传型设备：历史积压的排水游标
    attempt: int = 0           # 连续失败次数（决定退避档位）


def pick_motion(rng: random.Random) -> str:
    roll = rng.random()
    acc = 0.0
    for name, weight in MOTION_WEIGHTS.items():
        acc += weight
        if roll <= acc:
            return name
    return "walking"


def offset_coords(rng: random.Random, lat: float, lng: float, spread_km: float) -> tuple[float, float]:
    """把设备撒在一个城市尺度的圆盘上（车队不会挤在同一点）。"""
    if spread_km <= 0:
        return lat, lng
    radius_km = spread_km * math.sqrt(rng.random())
    angle = rng.uniform(0, 2 * math.pi)
    d_lat = (radius_km * math.cos(angle)) / 111.32
    d_lng = (radius_km * math.sin(angle)) / (111.32 * math.cos(math.radians(lat)))
    return lat + d_lat, lng + d_lng


def build_devices(args: argparse.Namespace, offset: int, count: int, now_ms: int) -> list[Device]:
    """按偏移量构造一个分片里的设备；同 seed 下设备身份与轨迹可复现。"""
    devices: list[Device] = []
    ramp = max(args.ramp_up, 0.0)
    for k in range(count):
        idx = offset + k
        # 每台设备独立种子：分片/进程变化不影响单台设备的轨迹
        rng = random.Random((args.seed << 20) + idx) if args.seed is not None else random.Random()
        motion = args.motion if args.motion != "mix" else pick_motion(rng)
        sample_ms = args.sample_ms or SAMPLE_MS[motion]
        is_backfill = rng.random() < args.backfill_ratio
        channel = "backfill" if is_backfill else "realtime"
        lat, lng = offset_coords(rng, args.start_lat, args.start_lng, args.spread_km)
        interval_ms = args.backfill_interval_ms if is_backfill else args.upload_interval_ms
        # 首次上报相位随机铺开：真实车队在任一刻的「距上次上报时长」是均匀分布的。
        # 不铺相位，全车队会锁相成每 30s 一次的尖峰，压出来的是瞬时并发而不是稳态吞吐。
        # 补传间隔 5min：测量时长能覆盖一个周期时铺满整个周期（真实补传分散在全天，不会集体排水），
        # 短跑才压到 30s，免得整批设备被推出测量窗口。
        phase_cap_ms = interval_ms if interval_ms <= 30_000 or args.duration * 1000 >= interval_ms else 30_000
        phase_s = rng.uniform(0, phase_cap_ms / 1000.0)

        device = Device(
            idx=idx,
            device_id=f"{args.device_prefix}-{args.run_id}-{idx:06d}",
            user_id=f"{args.user_prefix}-{args.run_id}-{idx // args.devices_per_user:05d}",
            channel=channel,
            motion=motion,
            sample_ms=sample_ms,
            max_points=args.backfill_points if is_backfill else min(args.max_points, MAX_POINTS["realtime"]),
            interval_ms=interval_ms,
            sim=GU.TrackSimulator(rng=rng, lat=lat, lng=lng, ts_ms=now_ms, motion=motion),
            ctx=None,  # type: ignore[arg-type]  下面补
            # 全车队在 ramp-up 窗内陆续上线（按全局设备序号，分片/多进程下也连续）+ 随机相位
            start_at=time.time() + START_LEAD_S + (idx / max(args.devices, 1)) * ramp + phase_s,
            last_at_ms=now_ms,
        )
        device.ctx = SimpleNamespace(
            device_id=device.device_id,
            user_id=device.user_id,
            session_id=str(uuid.uuid4()),
            task_id=f"{args.task_prefix}-{args.run_id}",
            channel=channel,
            sdk_version=args.sdk_version,
        )
        if is_backfill:
            # 首批从「刚好能凑满一批」的历史位置开始，之后每轮继续向更早回溯（排水积压）
            device.backlog_cursor_ms = now_ms - device.max_points * sample_ms
        else:
            # 设备上线时手上已经攒了一点没发的数据（App 打开前就在采集），首批不会空。
            # 上限取一个上报间隔：静止设备 300s 采样，若按 20 个点攒就会把时间轴推到未来十几分钟，
            # 服务端按 10min 未来窗口直接 422（真实设备也不可能「攒了 20 个 300s 的点」）。
            device.pending_ms = int(rng.uniform(sample_ms, max(interval_ms, sample_ms)))
            # 已采点的时刻必须在过去：把模拟器时间轴整体回拨 pending（末点落在 now 附近）
            device.sim.ts_ms = now_ms - max(device.pending_ms - sample_ms, 0)
        devices.append(device)
    return devices


# 服务端校验口径（application.yaml flowtrace.upload.*）：开跑前自检要按它对齐，
# 否则跑出来的 4xx 全是压测数据的问题，还容易被误记成服务端故障。
TS_FUTURE_LIMIT_MS = 600_000                                  # ts-window-future-ms
TS_PAST_LIMIT_MS = {"realtime": 172_800_000, "backfill": 604_800_000}  # 48h / 7d
SERVER_MAX_POINTS = {"realtime": 100, "backfill": 500}        # max-points-rt / max-points-bf


def self_check(args: argparse.Namespace) -> list[str]:
    """开跑前按服务端校验口径自查生成的批次：时间戳窗口、批点数上限、批内 ts 升序。

    这段检查是被真实服务端教出来的：静止设备 300s 采样、一次攒 20 个点，会把时间轴推到未来
    十几分钟，服务端按 10min 未来窗口整批 422。这类错误在压测里表现为「成功率不达标」，
    根因却是压测数据不合规——必须先在这里拦住。
    """
    problems: list[str] = []
    now_ms = int(time.time() * 1000)
    for motion in ("static", "walking", "driving"):
        variant = argparse.Namespace(**{**vars(args), "motion": motion, "devices": max(args.devices, 8)})
        for device in build_devices(variant, 0, 8, now_ms):
            for cycle in range(2):
                at = now_ms + cycle * device.interval_ms
                points = next_points_for(device, at)
                if not points:
                    # 实时通道本轮没攒到新点：补上一个间隔再试，模拟下一轮
                    device.pending_ms += device.interval_ms
                    points = next_points_for(device, at)
                if not points:
                    continue
                label = f"{motion}/{device.channel}/第{cycle + 1}轮"
                if len(points) > SERVER_MAX_POINTS[device.channel]:
                    problems.append(f"{label}：{len(points)} 点超过 {device.channel} 上限 {SERVER_MAX_POINTS[device.channel]}")
                if points[-1].ts_ms > now_ms + TS_FUTURE_LIMIT_MS:
                    problems.append(
                        f"{label}：末点 ts 超前 {(points[-1].ts_ms - now_ms) / 1000:.0f}s，超过未来窗口 "
                        f"{TS_FUTURE_LIMIT_MS / 1000:.0f}s（会被 422 TS_OUT_OF_WINDOW 拒收）"
                    )
                if points[0].ts_ms < now_ms - TS_PAST_LIMIT_MS[device.channel]:
                    problems.append(f"{label}：首点 ts 超出 {device.channel} 的历史窗口，会被 422 拒收")
                if any(b.ts_ms < a.ts_ms for a, b in zip(points, points[1:])):
                    problems.append(f"{label}：批内 ts 非升序（服务端会按 TS_NOT_SORTED 拒收）")
    return problems


def next_points_for(device: Device, now_ms: int) -> list:
    """按通道产出本轮要上报的点（实时=累积的少量点；补传=一段历史积压）。

    实时通道的关键是「累积」：把墙钟流逝的时间结算进 pending_ms，再按采样间隔换成点数，
    余数留到下一轮。少了这一步，设备只会发首轮那一批，之后永远「没有新点」。
    """
    elapsed = max(now_ms - device.last_at_ms, 0)
    device.last_at_ms = now_ms
    device.pending_ms += elapsed

    if device.channel == "backfill":
        count = device.max_points
        # 把模拟器的时间轴挪到积压游标上，且首点不前进（_emitted 归零 → next_points 不 step）
        device.sim.ts_ms = device.backlog_cursor_ms
        device.sim._emitted = 0
        points = device.sim.next_points(count, device.sample_ms)
        device.backlog_cursor_ms -= count * device.sample_ms
        return points

    # 实时：elapsed 换算成点数，余数留在 pending 里，时间轴与墙钟严格同步（不漂移）
    count = min(device.pending_ms // device.sample_ms, device.max_points)
    count = max(count, 0)
    if count == 0:
        return []
    device.pending_ms -= count * device.sample_ms
    return device.sim.next_points(int(count), device.sample_ms)


# --------------------------------------------------------------------------- HTTP


class Session:
    """单线程复用的 keep-alive 连接（线程内使用，不跨线程共享）。

    真机不会每批重新三次握手；压测机若每批新建连接，TIME_WAIT 与握手开销会先把自己压垮，
    测出来的是压测机的连接数上限而非服务端容量。
    """

    def __init__(self, parts, timeout: float):
        self._parts = parts
        self._path = parts.path or "/"
        if parts.query:
            self._path += f"?{parts.query}"
        self._timeout = timeout
        self._conn: http.client.HTTPConnection | None = None

    def _connect(self) -> http.client.HTTPConnection:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
        cls = http.client.HTTPSConnection if self._parts.scheme == "https" else http.client.HTTPConnection
        self._conn = cls(self._parts.hostname, self._parts.port, timeout=self._timeout)
        return self._conn

    def _once(self, body: bytes, headers: dict) -> tuple[int, dict, bytes]:
        conn = self._conn or self._connect()
        conn.request("POST", self._path, body=body, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, data

    def post(self, body: bytes, headers: dict) -> tuple[int, dict, bytes, bool]:
        """返回 (status, headers, body, 是否发生过重连重发)。连接类错误重连一次后重发。"""
        try:
            status, resp_headers, data = self._once(body, headers)
            return status, resp_headers, data, False
        except (http.client.HTTPException, OSError):
            # keep-alive 被服务端/中间设备回收（RemoteDisconnected / BrokenPipe / RST）：
            # 新开连接重发一次，同一 batchId 由服务端幂等兜住，不会产生重复数据
            status, resp_headers, data = self._once(body, headers)
            return status, resp_headers, data, True

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None


def build_headers(device: Device, args: argparse.Namespace, content_type: str, content_encoding: str | None) -> dict:
    headers = {
        "Content-Type": content_type,
        "Accept": "application/json",
        # 网关鉴权后注入的身份头；直连后端时后端不校验，带上便于和访问日志对照
        "X-User-Id": device.user_id,
        "X-Device-Id": device.device_id,
    }
    if content_encoding:
        headers["Content-Encoding"] = content_encoding
    if args.token:
        headers["Authorization"] = f"Bearer {args.token}"
    return headers


# --------------------------------------------------------------------------- 单设备一次上报


def _record_outcome(
    stats: dict,
    at: float,
    tot: dict,
    tgt: dict | None,
    point_count: int,
    cost_ms: float,
    *,
    ok: int = 0,
    fail: int = 0,
    det: int = 0,
    limited: int = 0,
) -> None:
    """记一次请求的结局：全程桶、稳态桶、延迟直方图、逐秒序列。

    全程桶只记结果计数（用于「4xx / 限流全程都算问题」），直方图只记稳态，避免预热期长尾污染分位。
    """
    tot["ok"] += ok
    tot["fail"] += fail
    tot["det_fail"] += det
    tot["limited"] += limited
    if tgt is not None:
        tgt["ok"] += ok
        tgt["fail"] += fail
        tgt["det_fail"] += det
        tgt["limited"] += limited
        record_hist(tgt["lat"], cost_ms)
    record_series(stats, at, 1, ok, fail, point_count, cost_ms, 1)


def send_once(pb, device: Device, args, session: Session | None, stats: dict) -> tuple[bool, float]:
    """执行一次上报；返回 (是否继续, 下一轮延迟秒数)。

    统计口径：
    - `total` 记所有请求；`steady` 只记稳态窗口（剔除 ramp-up / warm-up），报告主指标看它；
    - 编码耗时与网络耗时分开累计，用来回答「压测机自己是瓶颈还是服务端是瓶颈」。
    """
    now = time.time()
    in_steady = now >= stats["_steady_from"]
    tgt = stats["steady"][device.channel] if in_steady else None
    tot = stats["total"][device.channel]

    points = next_points_for(device, int(now * 1000))
    if not points:
        # 实时通道「没有新点就不发」：静止设备 300s 一个点，空转是真实行为，不算失败
        stats["idle_skips"] += 1
        wait_ms = max(device.sample_ms - device.pending_ms, 500)
        return True, min(wait_ms, device.interval_ms) / 1000.0

    encode_start = time.perf_counter()
    request = GU.build_request(pb, device.ctx, points)
    body, content_type, content_encoding = GU.encode(pb, request, as_json=False, compress=not args.no_gzip)
    encode_ms = (time.perf_counter() - encode_start) * 1000.0

    for bucket in (tot, tgt):
        if bucket is None:
            continue
        bucket["batches"] += 1
        bucket["points"] += len(points)
        bucket["bytes"] += len(body)
        bucket["encode_ms"] += encode_ms

    headers = build_headers(device, args, content_type, content_encoding)
    started = time.perf_counter()
    status, resp_headers, data, reconnected = 0, {}, b"", False
    conn_error: str | None = None
    try:
        status, resp_headers, data, reconnected = session.post(body, headers)
    except (http.client.HTTPException, OSError, ValueError) as err:
        conn_error = f"{type(err).__name__}: {err}"
    cost_ms = (time.perf_counter() - started) * 1000.0

    if conn_error is not None:
        stats["status"]["conn_error"] = stats["status"].get("conn_error", 0) + 1
        if len(stats["notes"]) < 3:
            stats["notes"].append(f"连接失败：{conn_error}")
        device.attempt += 1
        _record_outcome(stats, time.time(), tot, tgt, len(points), cost_ms, fail=1)
        return True, backoff_delay(device.attempt)

    if reconnected:
        stats["conn_retries"] += 1

    stats["status"][str(status)] = stats["status"].get(str(status), 0) + 1

    # 服务端下发的上报节奏：端侧会照着调（这是真实链路的一环，压测里也要遵守）
    payload: dict = {}
    server_interval_ms = None
    if data:
        try:
            payload = json.loads(data.decode("utf-8", "replace"))
            body_data = response_data(payload)
            interval = body_data.get("nextUploadIntervalSec")
            if isinstance(interval, (int, float)):
                server_interval_ms = int(interval * 1000)
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = {}
    if server_interval_ms:
        # 只有实时通道受服务端调速：补传是「WiFi+充电时排水」，节奏由本地积压与网络条件决定，
        # 把下发的 30s 套到补传上会让本该 5min 一批的大批数据变成每 30s 一批
        if device.channel == "realtime":
            low, high = INTERVAL_CLAMP_MS
            device.interval_ms = max(low, min(high, server_interval_ms))

    if 200 <= status < 300:
        device.attempt = 0
        body_data = response_data(payload)
        accepted = int(body_data.get("accepted") or 0)
        dup = 1 if body_data.get("deduplicated") else 0
        for bucket in (tot, tgt):
            if bucket is None:
                continue
            bucket["accepted"] += accepted
            bucket["dup"] += dup
        _record_outcome(stats, time.time(), tot, tgt, len(points), cost_ms, ok=1)
        # 按真实节奏排下一轮（±20% 抖动，避免全车队同步成尖峰）
        return True, jitter_ms(device.interval_ms, args.interval_jitter) / 1000.0

    if status == 429:
        # 被限流：按 Retry-After 退避，并接受服务端建议的间隔——与端侧 SDK 一致
        retry_after = resp_headers.get("retry-after")
        wait_s = float(retry_after) if retry_after and retry_after.replace(".", "", 1).isdigit() else 30.0
        stats["error_codes"]["RATE_LIMITED"] = stats["error_codes"].get("RATE_LIMITED", 0) + 1
        _record_outcome(stats, time.time(), tot, tgt, len(points), cost_ms, limited=1)
        return True, max(wait_s, 1.0)

    if 500 <= status < 600:
        # 5xx 可重试：指数退避 + 抖动（与端侧 SDK 的退避序列一致）
        stats["retries"] += 1
        code = error_code_of(payload, status)
        stats["error_codes"][code] = stats["error_codes"].get(code, 0) + 1
        device.attempt += 1
        _record_outcome(stats, time.time(), tot, tgt, len(points), cost_ms, fail=1)
        return True, backoff_delay(device.attempt)

    # 4xx（非 429）：确定性失败，端侧整批丢弃不重试；出现即说明压测数据不合规
    code = error_code_of(payload, status)
    stats["error_codes"][code] = stats["error_codes"].get(code, 0) + 1
    if len(stats["fatal_samples"]) < 3:
        stats["fatal_samples"].append(f"HTTP {status} {code} batchId={request.header.batch_id} body={data[:300]!r}")
    device.attempt = 0
    _record_outcome(stats, time.time(), tot, tgt, len(points), cost_ms, det=1)
    return True, jitter_ms(device.interval_ms, args.interval_jitter) / 1000.0


def response_data(payload: dict) -> dict:
    """统一信封 `{code,message,data,...}` 取业务数据；兼容旧版裸 DTO。"""
    if isinstance(payload, dict) and "data" in payload:
        data = payload.get("data")
        return data if isinstance(data, dict) else {}
    return payload if isinstance(payload, dict) else {}


def error_code_of(payload: dict, status: int) -> str:
    """统一错误码口径：优先顶层 `code`（统一信封），兼容旧 `{"error":{"code":…}}` 与 HTTP 状态。"""
    if isinstance(payload, dict):
        if payload.get("code") and payload.get("code") != "OK":
            return str(payload["code"])
        err = payload.get("error")
        if isinstance(err, dict) and err.get("code"):
            return str(err["code"])
    return f"HTTP_{status}"


def backoff_delay(attempt: int) -> float:
    base = RETRY_BACKOFF_S[min(max(attempt - 1, 0), len(RETRY_BACKOFF_S) - 1)]
    return base * random.uniform(0.85, 1.15)


def jitter_ms(interval_ms: float, ratio: float) -> float:
    if ratio <= 0:
        return interval_ms
    return interval_ms * random.uniform(1.0 - ratio, 1.0 + ratio)


# --------------------------------------------------------------------------- 压测引擎（单进程内多线程）


def encode_bench(pb, device: Device, args, stats: dict, now: float) -> float:
    """只跑组包 + 编码（不发请求），满速空转以测出压测机自身的吞吐天花板。"""
    device.sim._emitted = 0  # 让 next_points 不推进时间，稳定复现同一批点位
    points = device.sim.next_points(device.max_points, device.sample_ms)
    t0 = time.perf_counter()
    request = GU.build_request(pb, device.ctx, points)
    body, _, _ = GU.encode(pb, request, as_json=False, compress=not args.no_gzip)
    cost_ms = (time.perf_counter() - t0) * 1000.0

    for bucket in (stats["total"][device.channel], stats["steady"][device.channel] if now >= stats["_steady_from"] else None):
        if bucket is None:
            continue
        bucket["batches"] += 1
        bucket["points"] += len(points)
        bucket["bytes"] += len(body)
        bucket["encode_ms"] += cost_ms
        bucket["ok"] += 1
    if now >= stats["_steady_from"]:
        record_hist(stats["steady"][device.channel]["lat"], cost_ms)
    # 满速：不排上传节奏，尽快把编码链路打满
    return 0.0


def worker_loop(pb, devices: list[Device], args, stats: dict, deadline: float) -> None:
    """一个线程负责一批设备：各自的定时器（小顶堆）串行执行，互不阻塞。"""
    if not devices:
        return
    by_idx = {d.idx: d for d in devices}
    heap = [(d.start_at, d.idx) for d in devices]
    heapq.heapify(heap)
    parts = urlsplit(args.url)
    session = None if args.no_keepalive else Session(parts, args.timeout)
    try:
        while heap:
            due, idx = heapq.heappop(heap)
            now = time.time()
            if now >= deadline:
                break
            while due > now:  # 睡到该发的时刻；分段 sleep 便于准点退出
                time.sleep(min(due - now, 0.25))
                now = time.time()
                if now >= deadline:
                    return
            device = by_idx[idx]
            sched_ms = (now - due) * 1000.0
            if sched_ms > 0 and now >= stats["_steady_from"]:
                record_hist(stats["steady"][device.channel]["sched"], sched_ms)

            if args.mode == "encode":
                next_delay = encode_bench(pb, device, args, stats, now)
            else:
                if args.no_keepalive:
                    session = Session(parts, args.timeout)
                try:
                    _, next_delay = send_once(pb, device, args, session, stats)
                finally:
                    if args.no_keepalive and session is not None:
                        session.close()
            heapq.heappush(heap, (time.time() + next_delay, idx))
    finally:
        if session is not None:
            session.close()


def record_series(stats: dict, at: float, batches: int, ok: int, fail: int, points: int, lat_sum: float, lat_n: int) -> None:
    """逐秒序列：按「距开跑的第几秒」聚合，供报告画曲线 / 落 CSV。"""
    second = int(at - stats["_start_at"])
    row = stats["series"].setdefault(second, [0, 0, 0, 0, 0.0, 0])
    row[0] += batches
    row[1] += ok
    row[2] += fail
    row[3] += points
    row[4] += lat_sum
    row[5] += lat_n


def run_shard(payload: dict) -> dict:
    """子进程入口：跑自己那一片设备，返回可合并的统计（供多进程/多机拆分）。"""
    args = argparse.Namespace(**payload["args"])
    offset, count = payload["offset"], payload["count"]
    start_at, steady_from, end_at = payload["start_at"], payload["steady_from"], payload["end_at"]

    pb = GU.load_pb()
    stats = new_stats()
    stats["_start_at"] = start_at
    stats["_steady_from"] = steady_from

    devices = build_devices(args, offset, count, int(start_at * 1000))
    stats["devices"] = {ch: sum(1 for d in devices if d.channel == ch) for ch in CHANNELS}

    # 起跑到统一开跑时刻（多进程模式下各进程启动时间不同，对齐到同一时间轴）
    now = time.time()
    if now < start_at:
        time.sleep(start_at - now)

    for d in devices:
        # encode 模式不模拟上线高峰（只测编码天花板），全部立即开跑
        d.start_at = start_at if args.mode == "encode" else max(d.start_at, start_at)

    cpu_start = time.process_time()
    threads = []
    shards = max(1, min(args.workers, len(devices)))
    for w in range(shards):
        part = devices[w::shards]
        t = threading.Thread(target=worker_loop, args=(pb, part, args, stats, end_at), daemon=True)
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    stats["cpu_s"] = time.process_time() - cpu_start
    stats["started_at"], stats["ended_at"] = start_at, time.time()
    stats.pop("_start_at"), stats.pop("_steady_from")
    return stats


# --------------------------------------------------------------------------- 服务端侧指标（可选）


class ServerSampler(threading.Thread):
    """跑压测期间定期抓 /actuator/prometheus，记录首末计数与**全程峰值**。

    为什么不能只抓「跑前 / 跑后」两次：
    - `ft_processor_lag` 是 gauge，消费跟不上时它涨上去，等消费追平又回落到 0——只比首末值
      会看到「0 - 0 = 0」，正好漏掉整场压测最该报警的那段；
    - `hikaricp_connections_pending`（等连接池的线程数）> 0 才是「DB 是瓶颈」的直接证据，
      Tomcat 的 `executor_active_threads` 打满才是「Web 线程池是瓶颈」。
    这些 gauge 都只在过程中有意义，所以按 `GAUGE_METRICS` 单独记峰值。
    """

    # 只对「瞬时值」语义的指标取峰值；其余（counter）用首末差值
    GAUGE_METRICS = (
        "ft_processor_lag",
        "hikaricp_connections_pending",
        "hikaricp_connections_active",
        "hikaricp_connections_max",
        "executor_active_threads",
        "executor_pool_max_threads",
        "executor_queued_tasks",
        "jvm_memory_used_bytes",
    )

    def __init__(self, url: str, interval: float = 15.0):
        super().__init__(daemon=True, name="server-sampler")
        self.url = url
        self.interval = interval
        self.first: dict[str, float] | None = None
        self.last: dict[str, float] | None = None
        self.peaks: dict[str, float] = {}
        self.samples = 0
        self.errors: list[str] = []
        self._stop = threading.Event()

    def sample_once(self) -> None:
        snapshot = scrape_metrics(self.url)
        if "_error" in snapshot:
            if len(self.errors) < 3:
                self.errors.append(str(snapshot["_error"]))
            return
        self.samples += 1
        if self.first is None:
            self.first = snapshot
        self.last = snapshot
        for name in self.GAUGE_METRICS:
            self.peaks[name] = max(self.peaks.get(name, 0.0), snapshot.get(name, 0.0))

    def run(self) -> None:
        while not self._stop.is_set():
            self.sample_once()
            self._stop.wait(self.interval)

    def stop(self) -> dict:
        self._stop.set()
        if self.is_alive():
            self.join(timeout=self.interval + 2)
        self.sample_once()  # 收尾再抓一次，避免最后一次采样落在结束前 15s
        if self.first is None or self.last is None:
            return {"_error": self.errors[0] if self.errors else "未采到任何样本"}
        delta: dict[str, float] = {
            key: self.last.get(key, 0.0) - self.first.get(key, 0.0)
            for key in set(self.first) | set(self.last)
        }
        for name, peak in self.peaks.items():
            delta[f"_peak_{name}"] = peak
        delta["_samples"] = float(self.samples)
        return delta


def scrape_metrics(url: str, timeout: float = 3.0) -> dict[str, float]:
    """抓 /actuator/prometheus：接入段计数、消费者滞后、以及**判定瓶颈用的资源指标**。

    瓶颈三问，各自对应一组指标：
    - Web 线程是不是瓶颈 → `executor_active_threads` 是否打满 Tomcat max（默认 200）；
    - DB 是不是瓶颈     → `hikaricp_connections_pending` 是否 > 0（等连接池的线程数）；
    - 消费是不是瓶颈    → `ft_processor_lag` 是否持续抬升、`ft_processor_points_total{result=dropped}` 是否异常。
    客户端看到 2xx 只代表「Kafka 已确认」，上面这些才是链路真相。抓不到不影响压测结论。
    """
    import urllib.request

    # counter（取首末差值）
    wanted_counters = (
        "ft_upload_requests_total",
        "ft_upload_dup_batches_total",
        "ft_kafka_send_failures_total",
        "ft_ratelimit_hits_total",
        "ft_dlq_total",
        "jvm_gc_pause_seconds_count",
        "jvm_gc_pause_seconds_sum",
        "http_server_requests_seconds_count",
        "http_server_requests_seconds_sum",
    )
    # gauge（取快照内最大值）
    wanted_gauges = (
        "ft_processor_lag",
        "hikaricp_connections_pending",
        "hikaricp_connections_active",
        "hikaricp_connections_max",
        "executor_active_threads",
        "executor_pool_max_threads",
        "executor_queued_tasks",
        "jvm_memory_used_bytes",
    )
    result: dict[str, float] = {}
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            text = response.read().decode("utf-8", "replace")
    except Exception as err:  # noqa: BLE001  指标抓取失败只是少一份对照，不影响压测结论
        return {"_error": repr(err)}

    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        head, _, tail = line.partition(" ")
        name = head.split("{", 1)[0]
        try:
            value = float(tail.strip())
        except ValueError:
            continue

        # 处理点数的 inserted/dropped 要按标签拆开：求和会把「丢了」混进「入库了」
        if name == "ft_processor_points_total":
            if 'result="inserted"' in head:
                result["ft_processor_points_inserted"] = result.get("ft_processor_points_inserted", 0.0) + value
            elif 'result="dropped"' in head:
                result["ft_processor_points_dropped"] = result.get("ft_processor_points_dropped", 0.0) + value
            continue
        if name in wanted_counters:
            result[name] = result.get(name, 0.0) + value
        elif name in wanted_gauges:
            result[name] = max(result.get(name, 0.0), value)
    return result


# --------------------------------------------------------------------------- 报告


def dwidth(text: str) -> int:
    return sum(2 if east_asian_width(ch) in "WF" else 1 for ch in str(text))


def pad(text, width: int, align: str = "left") -> str:
    text = str(text)
    fill = " " * max(0, width - dwidth(text))
    return fill + text if align == "right" else text + fill


def table(rows: list[list], aligns: list[str]) -> str:
    widths = [max(dwidth(r[i]) for r in rows) for i in range(len(rows[0]))]
    lines = []
    for index, row in enumerate(rows):
        lines.append("  ".join(pad(cell, widths[i], aligns[i]) for i, cell in enumerate(row)))
        if index == 0:
            lines.append("  ".join("-" * widths[i] for i in range(len(widths))))
    return "\n".join(lines)


def human_bytes(size: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.1f}{unit}" if unit != "B" else f"{int(size)}B"
        size /= 1024
    return f"{size:.1f}GB"


BLOCKS = "▁▂▃▄▅▆▇█"


def sparkline(values: list[float], width: int = 84) -> str:
    """把逐秒序列压成一行条形图（超过 width 秒就等分聚合取均值）。"""
    if not values:
        return ""
    if len(values) > width:
        step = len(values) / width
        buckets = []
        for i in range(width):
            lo, hi = int(i * step), max(int(i * step) + 1, int((i + 1) * step))
            chunk = [v for v in values[lo:hi] if v is not None]
            buckets.append(sum(chunk) / len(chunk) if chunk else 0.0)
        values = buckets
    hi = max(values) or 1.0
    return "".join(BLOCKS[min(len(BLOCKS) - 1, int(v / hi * (len(BLOCKS) - 1) + 1e-9))] for v in values)


def summarize(stats: dict, duration_s: float) -> dict:
    """把原始计数整理成结论：吞吐、延迟、成功率、等效容量、判定。"""
    steady = stats["steady"]
    total = stats["total"]
    batches = sum(steady[ch]["batches"] for ch in CHANNELS)
    ok = sum(steady[ch]["ok"] for ch in CHANNELS)
    fail = sum(steady[ch]["fail"] for ch in CHANNELS)
    det = sum(steady[ch]["det_fail"] for ch in CHANNELS)
    limited = sum(steady[ch]["limited"] for ch in CHANNELS)
    points = sum(steady[ch]["points"] for ch in CHANNELS)
    accepted = sum(steady[ch]["accepted"] for ch in CHANNELS)
    bytes_sent = sum(steady[ch]["bytes"] for ch in CHANNELS)
    encode_ms = sum(steady[ch]["encode_ms"] for ch in CHANNELS)

    all_batches = sum(total[ch]["batches"] for ch in CHANNELS)
    all_points = sum(total[ch]["points"] for ch in CHANNELS)

    merged_lat = new_hist()
    for ch in CHANNELS:
        for i, count in enumerate(steady[ch]["lat"]):
            merged_lat[i] += count
    merged_sched = new_hist()
    for ch in CHANNELS:
        for i, count in enumerate(steady[ch]["sched"]):
            merged_sched[i] += count

    handled = ok + fail + det + limited
    success_rate = (ok / handled) if handled else 0.0
    qps = batches / duration_s if duration_s > 0 else 0.0
    point_rate = points / duration_s if duration_s > 0 else 0.0

    return {
        "duration_s": round(duration_s, 2),
        "batches": batches,
        "ok": ok,
        "fail": fail,
        "det_fail": det,
        "limited": limited,
        "success_rate": success_rate,
        "points": points,
        "accepted": accepted,
        "batch_rate": qps,
        "point_rate": point_rate,
        "bytes": bytes_sent,
        "byte_rate": bytes_sent / duration_s if duration_s > 0 else 0.0,
        "avg_batch_points": (points / batches) if batches else 0.0,
        "encode_us_per_batch": (encode_ms / batches * 1000.0) if batches else 0.0,
        "lat_p50": hist_percentile(merged_lat, 50),
        "lat_p95": hist_percentile(merged_lat, 95),
        "lat_p99": hist_percentile(merged_lat, 99),
        "sched_p95": hist_percentile(merged_sched, 95),
        "all_batches": all_batches,
        "all_points": all_points,
        # 全程口径的失败分解：4xx 与限流哪怕落在 warm-up 也算问题，不能因为窗口过滤掉
        "fail_total": sum(total[ch]["fail"] for ch in CHANNELS),
        "det_fail_total": sum(total[ch]["det_fail"] for ch in CHANNELS),
        "limited_total": sum(total[ch]["limited"] for ch in CHANNELS),
        "equiv_points_per_day": point_rate * 86_400,
        "cpu_cores": stats["cpu_s"] / duration_s if duration_s > 0 else 0.0,
        # 分通道速率：补传大批会主导点数，不拆开看容易把平均批大小理解错
        "channels": {
            ch: {
                "batch_rate": steady[ch]["batches"] / duration_s if duration_s > 0 else 0.0,
                "point_rate": steady[ch]["points"] / duration_s if duration_s > 0 else 0.0,
            }
            for ch in CHANNELS
        },
    }


def print_report(stats: dict, summary: dict, args: argparse.Namespace, server_metrics: dict | None) -> None:
    s = summary
    rt, bf = stats["steady"]["realtime"], stats["steady"]["backfill"]
    print()
    print("=" * 78)
    print("轨迹上报压测结果")
    print("=" * 78)

    print("\n[场景]")
    print(
        table(
            [
                ["项目", "取值", "说明"],
                ["设备数", f"{sum(stats['devices'].values())}", f"实时 {stats['devices']['realtime']} / 补传 {stats['devices']['backfill']}"],
                ["运动构成", args.motion, "mix = 步行55% 驾车25% 骑行12% 静止8%"],
                ["实时节奏", f"{args.upload_interval_ms / 1000:.0f}s / 批", "以服务端 nextUploadIntervalSec 为准"],
                ["补传节奏", f"{args.backfill_interval_ms / 1000:.0f}s / {args.backfill_points}点", "WiFi+充电时的积压排水"],
                ["窗口", f"ramp {args.ramp_up:.0f}s + warm {args.warmup:.0f}s + 稳态 {s['duration_s']:.0f}s", f"目标 {args.url}"],
            ],
            ["left", "left", "left"],
        )
    )

    print("\n[吞吐]")
    print(
        table(
            [
                ["指标", "实测", "折算"],
                ["批次", f"{s['batch_rate']:.2f} 批/s", f"{s['batches']} 批（稳态窗口）"],
                ["点数", f"{s['point_rate']:.1f} 点/s", f"{s['points']} 点，平均 {s['avg_batch_points']:.1f} 点/批"],
                [
                    "实时 / 补传",
                    f"{s['channels']['realtime']['batch_rate']:.2f} / {s['channels']['backfill']['batch_rate']:.2f} 批/s",
                    f"{s['channels']['realtime']['point_rate']:.1f} / {s['channels']['backfill']['point_rate']:.1f} 点/s",
                ],
                ["流量", f"{human_bytes(s['byte_rate'])}/s", f"压缩后合计 {human_bytes(s['bytes'])}"],
                ["等效容量", f"{s['equiv_points_per_day'] / 1e6:.1f} 百万点/天", f"= 10 亿/天的 {s['equiv_points_per_day'] / 1e9 * 100:.2f}%"],
                ["压测机开销", f"{s['cpu_cores']:.2f} 核", f"编码 {s['encode_us_per_batch']:.0f} µs/批"],
                ["全窗口", f"{s['all_batches']} 批 / {s['all_points']} 点", "含 ramp-up 与 warm-up，仅作核对"],
            ],
            ["left", "right", "left"],
        )
    )

    lat_caption = (
        "（编码耗时：组包 + Protobuf 序列化 + GZIP，未发请求）"
        if args.mode == "encode"
        else "（客户端视角：组包+编码+发送+等服务端响应，本机 loopback）"
    )
    print(f"\n[时延]{lat_caption}")
    print(
        table(
            [
                ["通道", "批数", "p50", "p95", "p99", "调度延迟 p95"],
                [
                    "实时",
                    f"{rt['batches']}",
                    f"≤{hist_percentile(rt['lat'], 50) or 0:.1f}ms",
                    f"≤{hist_percentile(rt['lat'], 95) or 0:.1f}ms",
                    f"≤{hist_percentile(rt['lat'], 99) or 0:.1f}ms",
                    f"{hist_percentile(rt['sched'], 95) or 0:.1f}ms",
                ],
                [
                    "补传",
                    f"{bf['batches']}",
                    f"≤{hist_percentile(bf['lat'], 50) or 0:.1f}ms",
                    f"≤{hist_percentile(bf['lat'], 95) or 0:.1f}ms",
                    f"≤{hist_percentile(bf['lat'], 99) or 0:.1f}ms",
                    f"{hist_percentile(bf['sched'], 95) or 0:.1f}ms",
                ],
                [
                    "合计",
                    f"{s['batches']}",
                    f"≤{s['lat_p50'] or 0:.1f}ms",
                    f"≤{s['lat_p95'] or 0:.1f}ms",
                    f"≤{s['lat_p99'] or 0:.1f}ms",
                    f"{s['sched_p95'] or 0:.1f}ms",
                ],
            ],
            ["left", "right", "right", "right", "right", "right"],
        )
    )
    print("  注：分位数取直方图桶上界（低延迟段桶宽 ≤2ms）；调度延迟 = 计划发送时刻到实际发送的排队时间，")

    print("\n[结果]")
    codes = ", ".join(f"{k}:{v}" for k, v in sorted(stats["status"].items(), key=lambda kv: -kv[1])) or "（无请求）"
    print(
        table(
            [
                ["项目", "值"],
                ["HTTP 状态分布（全程）", codes],
                ["成功率（稳态）", f"{s['success_rate'] * 100:.2f}%"],
                ["失败 / 确定性失败 / 限流（全程）", f"{s['fail_total']} / {s['det_fail_total']} / {s['limited_total']}"],
                ["服务端 accepted 点数（稳态）", f"{s['accepted']}"],
                ["幂等命中批次", f"{sum(stats['total'][ch]['dup'] for ch in CHANNELS)}"],
                ["重试（5xx）/ 连接重发", f"{stats['retries']} / {stats['conn_retries']}"],
                ["空转跳过（无新点）", f"{stats['idle_skips']}"],
                ["错误码", ", ".join(f"{k}:{v}" for k, v in stats["error_codes"].items()) or "无"],
            ],
            ["left", "left"],
        )
    )

    # 逐秒曲线：只看稳态窗口，空秒补 0（序列是稀疏的，不补会把静默挤掉看起来像没停过）
    series = stats["series"]
    if series:
        start_s = int(stats.get("steady_offset_s", 0))
        end_s = start_s + int(round(s["duration_s"]))
        zero = [0, 0, 0, 0, 0.0, 0]
        rows = [series.get(k, zero) for k in range(start_s, end_s + 1)]
        qps_curve = [r[0] for r in rows]
        lat_curve = [(r[4] / r[5]) if r[5] else 0.0 for r in rows]
        print("\n[逐秒曲线]（稳态窗口，每列 1 秒）")
        print(f"  批/s   {sparkline(qps_curve)}  (峰值 {max(qps_curve)})")
        print(f"  均时延 {sparkline(lat_curve)}  (峰值 {max(lat_curve):.0f}ms)")

    if server_metrics:
        print("\n[服务端对照]（/actuator/prometheus 前后差值）")
        if "_error" in server_metrics:
            print(f"  抓取失败，已跳过：{server_metrics['_error']}")
        else:
            delta = server_metrics
            req_count = delta.get("http_server_requests_seconds_count", 0.0)
            req_sum = delta.get("http_server_requests_seconds_sum", 0.0)
            mean_ms = (req_sum / req_count * 1000.0) if req_count else 0.0
            print(
                table(
                    [
                        ["接入结果（增量）", "值"],
                        ["ft_upload_requests_total（全部 code）", f"{delta.get('ft_upload_requests_total', 0):.0f}"],
                        ["ft_upload_dup_batches_total", f"{delta.get('ft_upload_dup_batches_total', 0):.0f}"],
                        ["ft_ratelimit_hits_total", f"{delta.get('ft_ratelimit_hits_total', 0):.0f}"],
                        ["ft_kafka_send_failures_total", f"{delta.get('ft_kafka_send_failures_total', 0):.0f}"],
                        ["ft_processor_points_total{inserted}", f"{delta.get('ft_processor_points_inserted', 0):.0f}"],
                        ["ft_processor_points_total{dropped}", f"{delta.get('ft_processor_points_dropped', 0):.0f}"],
                        ["ft_dlq_total", f"{delta.get('ft_dlq_total', 0):.0f}"],
                        ["服务端平均处理耗时（http_server_requests）", f"{mean_ms:.1f}ms"],
                    ],
                    ["left", "right"],
                )
            )
            print("\n  资源信号（用来判定瓶颈在哪）：")
            gc_count = delta.get("jvm_gc_pause_seconds_count", 0.0)
            heap_peak = delta.get("_peak_jvm_memory_used_bytes", 0.0) / (1024 * 1024)
            print(
                table(
                    [
                        ["资源", "峰值 / 增量", "读法"],
                        ["ft_processor_lag", f"{delta.get('_peak_ft_processor_lag', 0):.0f}", "持续抬升 = 消费跟不上"],
                        [
                            "Hikari 等连接 / 上限",
                            f"{delta.get('_peak_hikaricp_connections_pending', 0):.0f} / {delta.get('_peak_hikaricp_connections_max', 0):.0f}",
                            ">0 = DB 连接池排队",
                        ],
                        [
                            "GC 暂停",
                            f"{delta.get('jvm_gc_pause_seconds_sum', 0):.2f}s / {gc_count:.0f} 次",
                            "暂停占稳态时长比 = GC 压力",
                        ],
                        ["JVM 堆峰值", f"{heap_peak:.0f}MB", "接近 -Xmx 需看 GC 频率"],
                    ],
                    ["left", "right", "left"],
                )
            )
            print(
                f"\n  采样 {delta.get('_samples', 0):.0f} 次（每 15s）；客户端 2xx 只代表「Kafka 已确认」，"
                f"lag 与连接池排队才是链路真相。"
            )

    if stats["fatal_samples"]:
        print("\n[确定性失败样本]（4xx 不重试，必须先修数据再压）")
        for sample in stats["fatal_samples"]:
            print(f"  - {sample}")

    for note in stats["notes"][:3]:
        print(f"\n  ! {note}")

    if args.mode == "encode":
        print("\n[结论]")
        print("  仅压组包+编码：上面的「时延」就是单批编码耗时。")
        print("  再跑 --mode http，若批/s 明显低于这里的值，说明瓶颈在压测机/网络而不是服务端。")
    else:
        print("\n[判定]")
        print(f"  {verdict_text(s, args)}")
    print()


def verdict_text(summary: dict, args: argparse.Namespace) -> str:
    s = summary
    problems = []
    # 4xx 看全程：哪怕发生在 warm-up 里也说明压测数据不合规，必须先修
    if s["det_fail_total"]:
        problems.append(f"{s['det_fail_total']} 批确定性失败（4xx，端侧整批丢弃）")
    if s["limited_total"]:
        problems.append(f"{s['limited_total']} 批被限流（设备节奏超过服务端配额，缩 --devices 或调长间隔）")
    if s["fail_total"]:
        problems.append(f"{s['fail_total']} 批 5xx / 连接失败")
    if s["success_rate"] < 1 - args.max_error_rate and s["batches"]:
        problems.append(f"成功率 {s['success_rate'] * 100:.2f}% 低于阈值 {(1 - args.max_error_rate) * 100:.2f}%")
    # 样本太少时不谈「达标」：一个 30s 周期都没跑满，分位数没有统计意义
    if s["batches"] < max(10, args.devices // 50):
        problems.append(f"稳态仅 {s['batches']} 批样本，不足以判断（把 --duration 放到至少 3 个上报周期）")
    if problems:
        return "不达标：" + "；".join(problems)
    return (
        f"达标：稳态 {s['batches']} 批 / {s['points']} 点，成功率 {s['success_rate'] * 100:.2f}%，"
        f"p95 ≤{s['lat_p95'] or 0:.0f}ms"
    )


# --------------------------------------------------------------------------- 命令行


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="轨迹上报真实场景压测（设备舰队模型：动态采样 + 30s 触发 + 攒点触发 + 补传大量批）",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    # 目标与场景
    parser.add_argument("--url", default="http://localhost:8080/v1/traces/batch", help="上报地址（可指向网关）")
    parser.add_argument("--token", default=None, help="Bearer token（经网关时必须）")
    parser.add_argument("--devices", type=int, default=1000, help="虚拟设备数")
    parser.add_argument("--duration", type=float, default=120.0, help="稳态测量时长（秒）")
    parser.add_argument("--ramp-up", type=float, default=20.0, help="设备陆续上线时长（秒），模拟 App 打开高峰")
    parser.add_argument("--warmup", type=float, default=10.0, help="稳态前的预热时长（秒），不计入指标")
    parser.add_argument("--motion", default="mix", choices=["mix", "static", "walking", "cycling", "driving"], help="运动档位")
    parser.add_argument("--sample-ms", type=int, default=None, help="强制采样间隔（缺省按运动档位）")
    parser.add_argument("--spread-km", type=float, default=8.0, help="设备撒点半径（公里），0 = 同一起点")
    parser.add_argument("--start-lat", type=float, default=39.9042, help="起点纬度")
    parser.add_argument("--start-lng", type=float, default=116.4074, help="起点经度")
    # 通道节奏
    parser.add_argument("--upload-interval-ms", type=int, default=REALTIME_INTERVAL_MS, help="实时通道基础上报间隔")
    parser.add_argument("--max-points", type=int, default=MAX_POINTS["realtime"], help="实时通道单批点数上限（攒点触发）")
    parser.add_argument("--backfill-ratio", type=float, default=0.10, help="补传型设备占比（0~1）")
    parser.add_argument("--backfill-points", type=int, default=MAX_POINTS["backfill"], help="补传单批点数")
    parser.add_argument("--backfill-interval-ms", type=int, default=BACKFILL_INTERVAL_MS, help="补传轮询间隔")
    parser.add_argument("--interval-jitter", type=float, default=0.2, help="上报间隔抖动比例（避免全车队同步）")
    # 执行
    parser.add_argument("--workers", type=int, default=16, help="单进程发送线程数")
    parser.add_argument("--processes", type=int, default=1, help="进程数（单进程 CPU 打满时再抬）")
    parser.add_argument("--timeout", type=float, default=5.0, help="单次请求超时（秒）")
    parser.add_argument("--no-gzip", action="store_true", help="不压缩（对照用，真实路径必带 gzip）")
    parser.add_argument("--no-keepalive", action="store_true", help="每批新建连接（对照用，别在正式压测开）")
    parser.add_argument("--mode", choices=["http", "encode"], default="http", help="http=真发请求；encode=只压组包编码")
    parser.add_argument("--skip-self-check", action="store_true", help="跳过开跑前的批次自检（时间戳窗口/点数上限/ts 升序）")
    parser.add_argument("--max-error-rate", type=float, default=0.01, help="可接受失败率（超过则退出码非 0）")
    # 身份与复现
    parser.add_argument("--device-prefix", default="lt-dev", help="deviceId 前缀")
    parser.add_argument("--user-prefix", default="lt-user", help="userId 前缀")
    parser.add_argument("--task-prefix", default="lt-task", help="taskId 前缀")
    parser.add_argument("--devices-per-user", type=int, default=4, help="每用户设备数（真实一个用户几台设备）")
    parser.add_argument("--sdk-version", default="1.0.0", help="SDK 版本（服务端只收 1.0.x）")
    parser.add_argument("--run-id", default=None, help="本次压测 ID（缺省时间戳+随机后缀，用于隔离设备身份）")
    parser.add_argument("--seed", type=int, default=42, help="随机种子（同种子 = 同一车队与轨迹）")
    # 输出
    parser.add_argument("--with-server-metrics", action="store_true", help="抓 /actuator/prometheus 前后对照")
    parser.add_argument("--actuator-url", default="http://localhost:8080/actuator/prometheus", help="指标地址")
    parser.add_argument("--report-json", default=None, help="报告落盘路径（缺省 scripts/.gen/loadtest-<runId>.json）")
    parser.add_argument("--timeseries-csv", default=None, help="逐秒序列 CSV（画图用）")

    args = parser.parse_args(argv)
    if args.devices < 1:
        parser.error("--devices 至少为 1")
    if not 0 <= args.backfill_ratio <= 1:
        parser.error("--backfill-ratio 必须在 0~1")
    if not 1 <= args.max_points <= MAX_POINTS["realtime"]:
        parser.error(f"--max-points 必须在 1..{MAX_POINTS['realtime']}（实时通道真实攒点上限，服务端硬限 100）")
    if not 1 <= args.backfill_points <= MAX_POINTS["backfill"]:
        parser.error(f"--backfill-points 必须在 1..{MAX_POINTS['backfill']}（补传上限）")
    if args.upload_interval_ms < 10_000:
        # 允许，但要清楚这不是真实端侧节奏（只用于刻意打限流分支）
        print(
            f"[warn] --upload-interval-ms {args.upload_interval_ms}ms 短于真实节奏（30s），会超过设备配额并触发 429；"
            f"只有在专门测限流分支时才这么设",
            file=sys.stderr,
        )
    args.run_id = args.run_id or time.strftime("%m%d%H%M%S") + uuid.uuid4().hex[:4]
    return args


def warn_fleet_shape(args: argparse.Namespace) -> None:
    """提前指出「参数不像真实场景」的地方，避免把限流/超限误判成服务端问题。"""
    realtime_devices = int(args.devices * (1 - args.backfill_ratio))
    cycles_s = 3 * args.upload_interval_ms / 1000.0
    if args.mode == "http" and args.duration < cycles_s:
        print(
            f"[warn] --duration {args.duration:.0f}s 不足 3 个实时上报周期（{cycles_s:.0f}s）："
            f"稳态只会采到每台设备的第一两批，分位数没有代表性，建议 --duration ≥ {cycles_s:.0f}",
            file=sys.stderr,
        )
    if args.mode == "http" and args.backfill_ratio > 0 and args.duration < args.backfill_interval_ms / 1000.0:
        print(
            f"[warn] --duration {args.duration:.0f}s < 补传间隔 {args.backfill_interval_ms / 1000:.0f}s："
            f"每台补传设备只排到首批（边界效应），补传吞吐会被高估，长跑才能看真实均值",
            file=sys.stderr,
        )
    rate_per_device = 60_000.0 / args.upload_interval_ms
    if rate_per_device > LIMIT_BATCH_PER_MIN["realtime"]:
        print(
            f"[warn] 实时设备 {rate_per_device:.0f} 批/分钟 > 服务端 {LIMIT_BATCH_PER_MIN['realtime']} 批/分钟，会触发 429（真实端侧不会这么发）",
            file=sys.stderr,
        )
    points_per_min = (args.max_points if realtime_devices else 0) * rate_per_device
    if points_per_min > LIMIT_POINTS_PER_MIN:
        print(
            f"[warn] 单设备 {points_per_min:.0f} 点/分钟 > 配额 {LIMIT_POINTS_PER_MIN} 点/分钟，会触发 429",
            file=sys.stderr,
        )
    # 补传积压回溯：每轮向前吃 span，跨轮次逐次变旧，超过 7d 窗口会被 422 拒收
    span_s = args.backfill_points * (args.sample_ms or SAMPLE_MS["driving"]) / 1000.0
    cycles = int(args.duration / (args.backfill_interval_ms / 1000.0)) + 1
    projected_h = span_s * cycles / 3600.0
    if projected_h > 24 * 6.5:
        print(
            f"[warn] 补传积压将回溯约 {projected_h:.0f}h（超过补传 7d 窗口会 422）：请调小 --backfill-points 或缩短 --duration",
            file=sys.stderr,
        )
    estimate = args.devices * (1 - args.backfill_ratio) / (args.sample_ms or 20_000) * 1000
    estimate += args.devices * args.backfill_ratio * args.backfill_points / (args.backfill_interval_ms / 1000.0)
    print(
        f"[info] 车队规模 {args.devices} 台，预估 {estimate:.1f} 点/s ≈ {estimate * 86400 / 1e6:.1f} 百万点/天"
        f"（10 亿/天需 {1e9 / 86400 / max(estimate / args.devices, 1e-9):.0f} 台同构设备或提高补传占比）",
        file=sys.stderr,
    )


def write_outputs(args: argparse.Namespace, stats: dict, summary: dict, server_metrics: dict | None) -> Path:
    report_path = Path(args.report_json) if args.report_json else GEN_DIR / f"loadtest-{args.run_id}.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "runId": args.run_id,
        "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "config": {k: v for k, v in vars(args).items()},
        "summary": summary,
        "stats": {
            "devices": stats["devices"],
            "total": stats["total"],
            "steady": {
                ch: {k: v for k, v in stats["steady"][ch].items() if k not in ("lat", "sched")}
                for ch in CHANNELS
            },
            "status": stats["status"],
            "errorCodes": stats["error_codes"],
            "retries": stats["retries"],
            "connRetries": stats["conn_retries"],
            "idleSkips": stats["idle_skips"],
            "cpuSeconds": round(stats["cpu_s"], 3),
            "fatalSamples": stats["fatal_samples"],
            # 逐秒序列（second -> [批, 成功, 失败, 点数, 延迟合计, 延迟样本数]），画图/对比用
            "series": {str(second): row for second, row in sorted(stats["series"].items())},
        },
        "serverMetrics": server_metrics,
    }
    report_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    if args.timeseries_csv:
        csv_path = Path(args.timeseries_csv)
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        with csv_path.open("w", encoding="utf-8") as handle:
            handle.write("second,batches,ok,fail,points,avg_latency_ms\n")
            for second in sorted(stats["series"]):
                row = stats["series"][second]
                avg = (row[4] / row[5]) if row[5] else 0.0
                handle.write(f"{second},{row[0]},{row[1]},{row[2]},{row[3]},{avg:.2f}\n")
    return report_path


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.mode == "encode":
        # 编码天花板与端侧节奏无关：不模拟上线高峰，预热也缩短
        args.ramp_up = 0.0
        args.warmup = min(args.warmup, 2.0)
    warn_fleet_shape(args)
    GU.load_pb()  # 提前触发 protoc 生成，避免每个子进程各生成一遍

    if not args.skip_self_check:
        problems = self_check(args)
        if problems:
            print("[preflight] 生成的批次不符合服务端校验口径，未发任何请求（先修数据再压）：", file=sys.stderr)
            for problem in problems[:8]:
                print(f"  - {problem}", file=sys.stderr)
            return 2

    now = time.time()
    start_at = now + START_LEAD_S
    steady_from = start_at + args.ramp_up + args.warmup
    end_at = steady_from + args.duration

    print(
        f"[run] runId={args.run_id} 设备={args.devices} 进程={args.processes} 线程/进程={args.workers} "
        f"目标={args.url} 模式={args.mode}",
        file=sys.stderr,
    )

    # 指标采样线程：跑前先抓一次作为基线，跑中每 15s 抓一次记录滞后峰值
    sampler = ServerSampler(args.actuator_url) if args.with_server_metrics else None
    if sampler is not None:
        sampler.start()

    stats = new_stats()
    shards = []
    base, extra = divmod(args.devices, args.processes)
    for index in range(args.processes):
        count = base + (1 if index < extra else 0)
        if count:
            shards.append({"offset": sum(s["count"] for s in shards), "count": count})

    payloads = [
        {
            "args": vars(args),
            "offset": shard["offset"],
            "count": shard["count"],
            "start_at": start_at,
            "steady_from": steady_from,
            "end_at": end_at,
        }
        for shard in shards
    ]

    if args.processes == 1:
        stats = run_shard(payloads[0])
    else:
        # spawn：子进程独立解释器，统计通过返回值合并（不共享内存，避免锁开销影响时序）
        with ProcessPoolExecutor(max_workers=args.processes, mp_context=mp.get_context("spawn")) as pool:
            for result in pool.map(run_shard, payloads):
                merge_stats(stats, result)

    server_delta = sampler.stop() if sampler is not None else None

    # 实际稳态窗口：设备可能因排不上线程而提前收工，用真实结束时刻校准分母，
    # 否则「少发了但按满窗口算」会把吞吐算低；反过来也不能超过设定窗口。
    actual_end = stats["ended_at"] or end_at
    measured = max(1.0, min(args.duration, actual_end - steady_from))
    stats["steady_offset_s"] = round(steady_from - start_at, 2)

    summary = summarize(stats, measured)
    print_report(stats, summary, args, server_delta)
    report_path = write_outputs(args, stats, summary, server_delta)
    print(f"[out] 报告：{report_path}")

    if args.mode == "encode":
        print(f"[encode] 压测机组包+编码上限 ≈ {summary['batch_rate']:.0f} 批/s（{summary['point_rate']:.0f} 点/s）")
        return 0
    # 4xx = 压测数据不合规（422/413），直接判失败；5xx/限流/成功率看稳态窗口
    if summary["det_fail_total"]:
        return 2
    if summary["fail_total"] or summary["limited_total"] or summary["success_rate"] < 1 - args.max_error_rate:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
