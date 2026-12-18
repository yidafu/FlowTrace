#!/usr/bin/env python3
"""重放原生轨迹存档（track_point_obf.jsonl）到 FlowTrace 上报接口。

数据来源：业务库 PostGIS 导出（一行一个定位点，geom 为 EWKB），字段与上报协议**不同源**，
所以本脚本分两段：**先适配，再重放**。

一、适配（原生行 → 协议点）
    原生字段                新格式                                    处理
    timestamp "… 17:50:52"  header.base.ts_ms + d_ts                 按 --tz（默认 Asia/Shanghai）解释成本地时间 → epoch ms
    latitude / longitude    base.lat_q/lng_q + d_lat/d_lng            ×1e7 四舍五入取整（sint64），批内做链式增量
    accuracy（米）           accuracy_cm                              ×100；0 视作「未知」保留 0
    altitude（米）           altitude_cm                              ×100（可为负，WGS84）
    speed（m/s）             speed_mps                                负数（脏值）归零，>85 的仍原样上报，交给 processor 清洗
    （无）                   bearing_deg                              由相邻点算初始方位角；位移 <1m 记 0（= 缺省）
    （无）                   source                                   统一 SOURCE_GPS
    satellite_count/battery/  ——                                      协议无对应字段，丢弃
    id/geom/user_name/x/y/uuid

    另外三件事是「新格式」自己要求的，原生数据里没有：
    - **排序**：批内 d_ts 必须 ≥ 0，故按设备把点按 (ts, 坐标) 升序；
    - **去重**：同设备同 ts 同坐标的完全重复行合并；同秒不同坐标的点是真实采样，保留（数据里 232 条同秒点）；
    - **会话切分**：间隙 > --session-gap（默认 600s，对齐 processor 的 split-gap-ms）或换用户即开新会话，
      session_id 用 UUIDv5 派生（重跑结果一致，segment_id 才不会漂）。会话只用于派生 session_id 与统计：
      批默认**跨会话打包**（一群碎片会话会把批次数从 158 抬到 412，直接吃满设备配额），
      header 里的 session_id 取该批首点所属会话；要「一批一会话」用 --batch-per-session。

二、重放（协议点 → HTTP 批次）
    - 编码契约与 gen-and-upload.py 一致：Protobuf + Delta + GZIP，坐标整数量化，批头放首点绝对值；
    - **batchId 确定性派生**（UUIDv5(salt, device:session:seq:首个 ts:点数)）：同一脚本重跑 = 服务端幂等
      命中（accepted=0），不会写重复数据；要真正再灌一遍请换 --batch-id-salt。
      **但幂等粒度是「批」不是「点」**：pointId = UUIDv5(batchId, idx)，所以改了 --max-points /
      --batch-points / --channel（任何会改变切批的参数）再跑，同一批点会以不同 batchId 二次入库。
      只想补数据时请用同一组参数整体重跑，不要用不同参数做局部重发；
    - **重灌历史数据要先让处理器忘掉这一批**：删掉点/段/批次行后，Redis 的 `idem:batch:*`、`wm:dev:*`
      和**处理器进程内的分段窗口**都还留着上一轮的痕迹。内存窗口没清时，重放点全比窗口末点旧，
      会被 OnlineSegmenter 当乱序点跳过——点入得了库，段一条都不建，台账还显示 PROCESSED。
      所以「清库重灌」的正确顺序是：删行 → 清 `idem:batch:*` / `wm:dev:*` → **重启后端** → 重放；
    - **逐设备串行**：同设备批次严格按时间顺序先后发出（Kafka 分区键是 deviceId，乱序会被水位窗口吸收但
      不如不发），不同设备并行；
    - **限流自控**：按服务端口径（批/分钟按通道、点数/分钟按设备共享）在客户端滑窗排队，正常情况不会触发
      429；仍收到 429 时按 Retry-After 退避重试（同一 batchId，服务端幂等）；
    - **时间窗口预检**：实时通道只收 48h 内、补传 7d 内、未来 10min 内的点。数据放久了会全批 422，
      预检直接报出来，可用 --time-mode rebase 把整条时间轴平移到「刚采集完」。

依赖：python3 + protobuf 运行时（`python3 -m pip install protobuf`）+ protoc（`brew install protobuf`）。

示例：
    # 先只看适配结果与批次计划，不发请求
    python3 scripts/replay-track.py --dry-run

    # 全量重放（补传通道 500 点/批，按限流自动排队）
    python3 scripts/replay-track.py

    # 抽一台设备 200 点冒烟
    python3 scripts/replay-track.py --device e883900d62215a10 --max-points 200

    # 按原始节奏 60 倍速回放（1 = 真实时间，看实时链路时用）
    python3 scripts/replay-track.py --speed 60

    # 数据已超出 48h 窗口时，把时间轴整体平移到「5 秒前」
    python3 scripts/replay-track.py --time-mode rebase --channel realtime

    # 适配结果落盘（审计/给别的工具复用）
    python3 scripts/replay-track.py --dry-run --normalize-out scripts/.gen/normalized.jsonl

退出码：0 = 全部批次 2xx；1 = 存在失败批次；2 = 预检不通过（未发请求）。
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
PROTO_FILE = REPO_ROOT / "proto" / "trace.proto"
GEN_DIR = Path(__file__).resolve().parent / ".gen"
DEFAULT_INPUT = REPO_ROOT / "track_point_obf.jsonl"

# 与 proto/trace.proto 的枚举数值保持一致
CHANNEL_REALTIME = 1
CHANNEL_BACKFILL = 2
SOURCE_GPS = 1

# 服务端口径（backend/flowtrace-app/src/main/resources/application.yaml 的 flowtrace.upload.*）
MAX_POINTS = {"realtime": 100, "backfill": 500}          # 单批点数上限
LIMIT_BATCH_PER_MIN = {"realtime": 12, "backfill": 6}    # 批/分钟（按通道）
LIMIT_POINTS_PER_MIN = 6_000                             # 点/分钟（两通道共享设备额度）
TS_WINDOW_PAST_MS = {"realtime": 172_800_000, "backfill": 604_800_000}  # 48h / 7d
TS_WINDOW_FUTURE_MS = 600_000                            # 未来 10min
PAYLOAD_MAX_BYTES = 262_144                              # 网关 256KB
SUPPORTED_SDK_VERSION = "1.0.0"                           # 后端只收 1.0.x

# 确定性 ID 命名空间：同输入永远派生同一 batchId / sessionId
NS_SESSION = uuid.uuid5(uuid.NAMESPACE_URL, "https://flowtrace.dev/replay/session")
NS_BATCH = uuid.uuid5(uuid.NAMESPACE_URL, "https://flowtrace.dev/replay/batch")

METERS_PER_DEG_LAT = 111_320.0
# 位移小于此值不推算航向（停在原地时方位角是噪声）
BEARING_MIN_MOVE_M = 1.0


# --------------------------------------------------------------------------- 依赖与代码生成


def load_pb():
    """加载 protobuf 生成模块；proto 比生成产物新时用 protoc 重新生成（与 gen-and-upload.py 同策略）。"""
    try:
        import google.protobuf  # noqa: F401
    except ImportError:
        sys.exit("缺少 protobuf 运行时：python3 -m pip install protobuf")

    GEN_DIR.mkdir(parents=True, exist_ok=True)
    pb2_path = GEN_DIR / "trace_pb2.py"
    if not pb2_path.exists() or pb2_path.stat().st_mtime < PROTO_FILE.stat().st_mtime:
        protoc = os.environ.get("PROTOC") or shutil.which("protoc")
        if not protoc:
            if not pb2_path.exists():
                sys.exit("找不到 protoc：brew install protobuf（或设置 PROTOC 环境变量）")
            print(f"[warn] 没找到 protoc，沿用已有的 {pb2_path}", file=sys.stderr)
        else:
            subprocess.run(
                [protoc, f"-I{PROTO_FILE.parent}", f"--python_out={GEN_DIR}", str(PROTO_FILE)],
                check=True,
            )
            shutil.rmtree(GEN_DIR / "__pycache__", ignore_errors=True)

    sys.path.insert(0, str(GEN_DIR))
    import trace_pb2  # noqa: E402  （生成产物，路径依赖运行时才可 import）

    return trace_pb2


# --------------------------------------------------------------------------- 数据模型


@dataclass
class Point:
    """适配后的协议点（绝对坐标；编码阶段才转成相对前一点的增量）。"""

    device_id: str
    user_id: str
    ts_ms: int
    lat_q: int
    lng_q: int
    accuracy_cm: int = 0
    speed_mps: float = 0.0
    bearing_deg: int = 0
    altitude_cm: int = 0
    source: int = SOURCE_GPS
    flags: int = 0
    session_id: str = ""


@dataclass
class Batch:
    """一次上报 = 一个批头 + 一串同设备同用户同会话的点。"""

    device_id: str
    user_id: str
    session_id: str
    channel: int
    seq: int            # 设备内序号，确定性 batchId 的入参之一
    points: list[Point]
    batch_id: str = ""
    offset_ms: int = 0  # 相对回放起点的排期偏移（首点 ts - 全局最早 ts）
    body: bytes = b""
    content_type: str = ""
    content_encoding: str | None = None


@dataclass
class Stats:
    """适配阶段的计数（打印 + 落盘，便于核对丢了多少、改了多少）。"""

    read: int = 0
    dropped_ts: int = 0
    dropped_coord: int = 0
    dropped_identity: int = 0
    neg_speed: int = 0
    dedup: int = 0
    devices: int = 0
    users: int = 0
    sessions: int = 0
    batches: int = 0
    reasons: dict[str, int] = field(default_factory=dict)

    def drop(self, reason: str) -> None:
        self.reasons[reason] = self.reasons.get(reason, 0) + 1
        if reason == "ts":
            self.dropped_ts += 1
        elif reason == "coord":
            self.dropped_coord += 1
        else:
            self.dropped_identity += 1


# --------------------------------------------------------------------------- 适配：原生行 → 协议点


def resolve_tz(name: str):
    try:
        from zoneinfo import ZoneInfo

        return ZoneInfo(name)
    except Exception:  # 缺 tzdata（精简镜像）时退化为固定 +08:00
        if name in ("Asia/Shanghai", "PRC", "UTC+8"):
            return timezone(timedelta(hours=8))
        raise SystemExit(f"无法解析时区 {name}（可装 tzdata 或改用 --tz Asia/Shanghai）")


def parse_ts_ms(raw: str, tz) -> int | None:
    """原生 timestamp 是 PG `timestamp without time zone`（本地时间），按 --tz 解释。"""
    text = raw.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=tz)
    return int(parsed.timestamp() * 1000)


def quantize(value: float) -> int:
    """度 → ×1e7 整数（四舍五入，与 SDK/服务端一致）。"""
    return int(round(value * 1e7))


def norm_accuracy_m(value) -> int:
    """米 → 厘米；非法/未知（0、负数、None）统一 0，由 processor 按缺省处理。"""
    try:
        meters = float(value)
    except (TypeError, ValueError):
        return 0
    if not math.isfinite(meters) or meters <= 0:
        return 0
    return int(round(meters * 100))


def norm_altitude_cm(value) -> int:
    try:
        meters = float(value)
    except (TypeError, ValueError):
        return 0
    if not math.isfinite(meters):
        return 0
    return int(round(meters * 100))


def norm_speed(raw, stats: Stats) -> float:
    """负速度是脏值（数据里确实有 -3.55），归零；过大的值原样上报，交 processor 的 clean-speed-max 清洗。"""
    try:
        speed = float(raw)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(speed):
        return 0.0
    if speed < 0:
        stats.neg_speed += 1
        return 0.0
    return round(speed, 3)


def bearing_between(a: Point, b: Point) -> int:
    """从 a 到 b 的初始方位角（0..359）；位移过小返回 0（协议里 0 = 缺省）。"""
    lat1, lat2 = math.radians(a.lat_q / 1e7), math.radians(b.lat_q / 1e7)
    d_lng = math.radians((b.lng_q - a.lng_q) / 1e7)
    if lat1 == lat2 and d_lng == 0:
        return 0
    y = math.sin(d_lng) * math.cos(lat2)
    x = math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(d_lng)
    if x == 0 and y == 0:
        return 0
    return int((math.degrees(math.atan2(y, x)) + 360) % 360)


def haversine_m(a: Point, b: Point) -> float:
    lat1, lat2 = math.radians(a.lat_q / 1e7), math.radians(b.lat_q / 1e7)
    d_lat = lat2 - lat1
    d_lng = math.radians((b.lng_q - a.lng_q) / 1e7)
    h = math.sin(d_lat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(d_lng / 2) ** 2
    return 2 * 6_371_000 * math.asin(min(1.0, math.sqrt(h)))


def read_native(path: Path, tz, stats: Stats) -> dict[str, list[Point]]:
    """逐行读原生 JSONL 并适配成协议点，按 device 归组。

    用 device 而不是 (device, user) 归组：Kafka 分区键与设备串行都以 device 为单位，
    而 3 台设备在数据里跨过用户，批内用户一致性靠「换用户即切会话/切批」保证。
    """
    by_device: dict[str, list[Point]] = defaultdict(list)
    with path.open("r", encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, 1):
            line = line.strip()
            if not line:
                continue
            stats.read += 1
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                stats.drop("json")
                continue

            device_id = str(row.get("device_id") or "").strip()
            user_id = str(row.get("user_id") or "").strip()
            if not device_id or not user_id:
                stats.drop("identity")
                continue

            ts_ms = parse_ts_ms(str(row.get("timestamp") or ""), tz)
            if ts_ms is None:
                stats.drop("ts")
                continue

            try:
                lat, lng = float(row["latitude"]), float(row["longitude"])
            except (KeyError, TypeError, ValueError):
                stats.drop("coord")
                continue
            if not (math.isfinite(lat) and math.isfinite(lng)) or not (-90 <= lat <= 90 and -180 <= lng <= 180):
                stats.drop("coord")
                continue

            by_device[device_id].append(
                Point(
                    device_id=device_id,
                    user_id=user_id,
                    ts_ms=ts_ms,
                    lat_q=quantize(lat),
                    lng_q=quantize(lng),
                    accuracy_cm=norm_accuracy_m(row.get("accuracy")),
                    speed_mps=norm_speed(row.get("speed"), stats),
                    altitude_cm=norm_altitude_cm(row.get("altitude")),
                )
            )
    return by_device


def sort_dedup(points: list[Point], stats: Stats) -> list[Point]:
    """按 ts 升序（同 ts 用坐标兜底）并合并完全重复的相邻点。

    批内 d_ts 必须 ≥ 0，服务端会对负增量整批 422，所以排序是硬要求。
    重复判定只比相邻点：与 upload 的 foldedPoints 口径一致，远距离重复（A→B→A）是真实轨迹。
    """
    points.sort(key=lambda p: (p.ts_ms, p.lat_q, p.lng_q))
    out: list[Point] = []
    for point in points:
        if out and out[-1].ts_ms == point.ts_ms and out[-1].lat_q == point.lat_q and out[-1].lng_q == point.lng_q:
            stats.dedup += 1
            continue
        out.append(point)
    # 航向依赖前后点，去重排序后才能算
    previous: Point | None = None
    for point in out:
        if previous is not None and haversine_m(previous, point) >= BEARING_MIN_MOVE_M:
            point.bearing_deg = bearing_between(previous, point)
        previous = point
    return out


def annotate_sessions(points: list[Point], gap_ms: int, stats: Stats) -> None:
    """按间隙/换用户切会话，并把 sessionId 打到点上。

    原生数据里没有会话概念，这里按 processor 的 split-gap-ms（10min）口径切：
    间隙超过阈值或用户换了，几乎不可能是同一次采集。sessionId 用 UUIDv5 派生，重跑结果一致
    （segment_id = UUIDv5(userId:sessionId:start_ts)，会话不稳定会让段 ID 跟着漂）。
    """
    if not points:
        return
    session_start = points[0].ts_ms
    session_user = points[0].user_id
    for index, point in enumerate(points):
        if index and (point.ts_ms - points[index - 1].ts_ms > gap_ms or point.user_id != session_user):
            session_start = point.ts_ms
            session_user = point.user_id
            stats.sessions += 1
        point.session_id = str(uuid.uuid5(NS_SESSION, f"{point.device_id}:{session_user}:{session_start}"))
    stats.sessions += 1


def batch_points(points: list[Point], max_points: int, per_session: bool) -> list[list[Point]]:
    """把一台设备的点切成批。

    默认**跨会话打包**（只在换用户处断开）：批内的 session_id 取首点所属会话。
    理由：协议里 session_id 只是批头元数据，点没有会话字段，processor 仍按 10min 间隙切段；
    而碎片会话会让批次数暴涨（实测 82 台设备从 158 批涨到 412 批），直接吃满设备配额。
    需要「一批一会话」的严格形态时用 --batch-per-session。
    """
    chunks: list[list[Point]] = []
    current: list[Point] = []
    for point in points:
        needs_cut = (
            current
            and (
                len(current) >= max_points
                or point.user_id != current[-1].user_id
                or (per_session and point.session_id != current[-1].session_id)
            )
        )
        if needs_cut:
            chunks.append(current)
            current = []
        current.append(point)
    if current:
        chunks.append(current)
    return chunks


def build_batches(by_device, args, stats: Stats) -> list[Batch]:
    """会话标注 → 切批 → 派生确定性 batchId。"""
    max_points = MAX_POINTS[args.channel]
    if args.batch_points:
        max_points = min(max_points, args.batch_points)
    channel = CHANNEL_REALTIME if args.channel == "realtime" else CHANNEL_BACKFILL
    gap_ms = int(args.session_gap * 1000) if args.session_gap > 0 else 1 << 62

    batches: list[Batch] = []
    seq_by_device: dict[str, int] = defaultdict(int)

    for device_id in sorted(by_device):
        points = by_device[device_id]
        annotate_sessions(points, gap_ms, stats)
        for chunk in batch_points(points, max_points, args.batch_per_session):
            seq_by_device[device_id] += 1
            batch = Batch(
                device_id=device_id,
                user_id=chunk[0].user_id,
                session_id=chunk[0].session_id,
                channel=channel,
                seq=seq_by_device[device_id],
                points=chunk,
            )
            batch.batch_id = str(
                uuid.uuid5(
                    NS_BATCH,
                    f"{args.batch_id_salt}:{device_id}:{batch.session_id}:{batch.seq}:{chunk[0].ts_ms}:{len(chunk)}",
                )
            )
            batches.append(batch)
    stats.batches = len(batches)
    stats.devices = len(by_device)
    stats.users = len({p.user_id for pts in by_device.values() for p in pts})
    return batches


def shift_timeline(by_device: dict[str, list[Point]], target_last_ms: int) -> int:
    """整体平移时间轴，让最新点落在 target_last_ms（保持所有采样间隔不变）。"""
    last = max(p.ts_ms for pts in by_device.values() for p in pts)
    offset = target_last_ms - last
    if offset:
        for points in by_device.values():
            for point in points:
                point.ts_ms += offset
    return offset


# --------------------------------------------------------------------------- 编码


def build_request(pb, batch: Batch, args):
    """批头放首点绝对值，批内点存相对前一点的链式增量（proto/trace.proto）。"""
    first = batch.points[0]
    request = pb.TraceBatchRequest()
    header = request.header
    header.batch_id = batch.batch_id
    header.schema_version = "1.0"
    header.device_id = batch.device_id
    header.user_id = batch.user_id
    header.session_id = batch.session_id
    header.task_id = args.task_id
    header.base.ts_ms = first.ts_ms
    header.base.lat_q = first.lat_q
    header.base.lng_q = first.lng_q
    header.channel = batch.channel
    header.sdk.sdk_version = args.sdk_version
    header.sdk.app_version = args.app_version
    header.sdk.platform = args.platform
    header.sdk.os_version = args.os_version
    header.sdk.model = args.model
    header.client_ts_ms = int(time.time() * 1000)

    previous = first
    for point in batch.points:
        delta = request.points.add()
        delta.d_ts = point.ts_ms - previous.ts_ms
        delta.d_lat = point.lat_q - previous.lat_q
        delta.d_lng = point.lng_q - previous.lng_q
        delta.accuracy_cm = point.accuracy_cm
        delta.speed_mps = point.speed_mps
        delta.bearing_deg = point.bearing_deg
        delta.altitude_cm = point.altitude_cm
        delta.source = point.source
        delta.flags = point.flags
        previous = point
    return request


def encode(pb, request, as_json: bool, compress: bool) -> tuple[bytes, str, str | None]:
    if as_json:
        from google.protobuf import json_format as jf

        body = json.dumps(jf.MessageToDict(request, preserving_proto_field_name=False), ensure_ascii=False).encode()
        content_type = "application/json"
    else:
        body = request.SerializeToString()
        content_type = "application/x-protobuf"
    content_encoding = None
    if compress:
        body = gzip.compress(body, compresslevel=6, mtime=0)
        content_encoding = "gzip"
    return body, content_type, content_encoding


def decode_roundtrip(pb, batch: Batch):
    """把待发字节解回协议对象（dry-run 自检：确认服务端展开出的坐标与源数据逐点一致）。"""
    body = gzip.decompress(batch.body) if batch.content_encoding == "gzip" else batch.body
    request = pb.TraceBatchRequest()
    if batch.content_type == "application/json":
        from google.protobuf import json_format as jf

        jf.Parse(body.decode("utf-8"), request)
    else:
        request.ParseFromString(body)
    return request


def expand(request) -> list[tuple[int, int, int, int, float, int, int]]:
    """按服务端口径展开：cur = prev + delta，prev₀ = base。"""
    ts, lat, lng = request.header.base.ts_ms, request.header.base.lat_q, request.header.base.lng_q
    out = []
    for delta in request.points:
        ts += delta.d_ts
        lat += delta.d_lat
        lng += delta.d_lng
        out.append((ts, lat, lng, delta.accuracy_cm, delta.speed_mps, delta.bearing_deg, delta.altitude_cm))
    return out


# --------------------------------------------------------------------------- 限流


class DeviceQuota:
    """设备级滑窗配额（服务端 ReteLimiter 的客户端翻版），避免把限流当故障。

    窗口固定 60s：批数按通道各算一份，点数两通道共享。超限时**在这里等**，而不是发出去换 429——
    429 每个请求都要走完解码/校验/设备注册才被拒，白烧 CPU 还会污染限流指标。
    """

    def __init__(self, batch_limit_rt: int, batch_limit_bf: int, points_per_min: int, window_sec: float = 60.0):
        self._window = window_sec
        self._limits = {"realtime": batch_limit_rt, "backfill": batch_limit_bf}
        self._points = points_per_min
        self._lock = threading.Lock()
        self._queues: dict[str, dict[str, deque]] = {}

    def acquire(self, device_id: str, channel_name: str, points: int, should_stop=None) -> float:
        """占用配额；返回累计等待秒数（统计用）。[should_stop] 用于 Ctrl-C 时尽快跳出等待。"""
        waited = 0.0
        while True:
            with self._lock:
                queues = self._queues.setdefault(
                    device_id,
                    {"realtime": deque(), "backfill": deque(), "points": deque()},
                )
                now = time.monotonic()
                horizon = now - self._window
                for queue in queues.values():
                    while queue and queue[0][0] <= horizon:
                        queue.popleft()

                wait = 0.0
                batch_queue = queues[channel_name]
                if len(batch_queue) >= self._limits[channel_name]:
                    wait = max(wait, batch_queue[0][0] + self._window - now)
                point_queue = queues["points"]
                total = sum(count for _, count in point_queue)
                if total + points > self._points and point_queue:
                    remaining = total
                    for ts, count in point_queue:
                        remaining -= count
                        if remaining + points <= self._points:
                            wait = max(wait, ts + self._window - now)
                            break
                if wait <= 0:
                    # 留 0.2s 余量：客户端计时起点早于服务端接收时刻，卡边界会偶发 429
                    batch_queue.append((now, 1))
                    point_queue.append((now, points))
                    return waited
            deadline = time.monotonic() + wait + 0.2
            while time.monotonic() < deadline:
                if should_stop is not None and should_stop.is_set():
                    return waited
                time.sleep(min(1.0, max(0.05, deadline - time.monotonic())))
            waited += wait + 0.2


# --------------------------------------------------------------------------- 发送


def response_data(payload):
    """统一信封 `{code,message,data,...}` 取业务数据；兼容旧版裸 DTO。"""
    if isinstance(payload, dict) and "data" in payload:
        data = payload.get("data")
        return data if isinstance(data, dict) else {}
    return payload if isinstance(payload, dict) else {}


def post(args, batch: Batch) -> dict:
    headers = {
        "Content-Type": batch.content_type,
        "Accept": "application/json",
        # 网关鉴权后注入的身份头；本地直连后端时后端不校验，带上便于和访问日志对照
        "X-User-Id": batch.user_id,
        "X-Device-Id": batch.device_id,
    }
    if batch.content_encoding:
        headers["Content-Encoding"] = batch.content_encoding
    if args.token:
        headers["Authorization"] = f"Bearer {args.token}"

    request = urllib.request.Request(args.url, data=batch.body, headers=headers, method="POST")
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=args.timeout) as response:
            status, text, resp_headers = response.status, response.read().decode("utf-8", "replace"), response.headers
    except urllib.error.HTTPError as err:
        status, text, resp_headers = err.code, err.read().decode("utf-8", "replace"), err.headers
    except urllib.error.URLError as err:
        return {"ok": False, "status": 0, "text": f"连接失败：{err.reason}", "cost_ms": 0, "headers": {}}
    except OSError as err:
        return {"ok": False, "status": 0, "text": f"连接失败：{err}", "cost_ms": 0, "headers": {}}
    return {
        "ok": 200 <= status < 300,
        "status": status,
        "text": text,
        "cost_ms": int((time.perf_counter() - started) * 1000),
        "headers": resp_headers,
    }


@dataclass
class ReplayContext:
    args: argparse.Namespace
    quota: DeviceQuota
    inflight: threading.BoundedSemaphore
    lock: threading.Lock = field(default_factory=threading.Lock)
    stop: threading.Event = field(default_factory=threading.Event)
    started_monotonic: float = 0.0
    attempts: int = 0
    ok: int = 0
    failed: int = 0
    deduplicated: int = 0
    accepted_points: int = 0
    status_counts: dict[int, int] = field(default_factory=dict)
    response_status_counts: dict[int, int] = field(default_factory=dict)
    failures: list[dict] = field(default_factory=list)
    conn_failures: int = 0
    quota_wait_s: float = 0.0
    inflight_now: int = 0
    peak_inflight: int = 0

    def enter_request(self) -> None:
        """进在途计数：用来报告真实并发峰值（82 台设备时应该是 82）。"""
        self.inflight.acquire()
        with self.lock:
            self.inflight_now += 1
            if self.inflight_now > self.peak_inflight:
                self.peak_inflight = self.inflight_now

    def exit_request(self) -> None:
        with self.lock:
            self.inflight_now -= 1
        self.inflight.release()

    def record(self, batch: Batch, result: dict, attempt: int, terminal: bool) -> None:
        """记一次尝试。[terminal] 表示这是该批的最后一次尝试（成功或放弃），只有它计入成败。"""
        with self.lock:
            self.attempts += 1
            # 每次响应都记一份：429 重试成功时终态是 200，但「重试过」本身值得在报告里留痕
            self.response_status_counts[result["status"]] = self.response_status_counts.get(result["status"], 0) + 1
            if result["ok"]:
                self.ok += 1
                self.status_counts[result["status"]] = self.status_counts.get(result["status"], 0) + 1
                try:
                    payload = json.loads(result["text"])
                except json.JSONDecodeError:
                    payload = {}
                data = response_data(payload)
                if data.get("deduplicated"):
                    self.deduplicated += 1
                self.accepted_points += int(data.get("accepted") or 0)
            elif terminal:
                self.failed += 1
                self.status_counts[result["status"]] = self.status_counts.get(result["status"], 0) + 1
                if result["status"] == 0:
                    self.conn_failures += 1
                if len(self.failures) < 50:
                    self.failures.append(
                        {
                            "batchId": batch.batch_id,
                            "deviceId": batch.device_id,
                            "status": result["status"],
                            "attempts": attempt + 1,
                            "body": result["text"][:300],
                        }
                    )
            detail = ""
            if result["ok"]:
                try:
                    data = response_data(json.loads(result["text"]))
                    detail = f"accepted={data.get('accepted')}"
                    if data.get("deduplicated"):
                        detail += "（幂等命中）"
                except json.JSONDecodeError:
                    detail = f"body={result['text'][:120]}"
            elif result["status"] == 429:
                retry_after = result["headers"].get("Retry-After") if result["headers"] else None
                detail = f"Retry-After={retry_after}s"
            else:
                detail = f"body={result['text'][:200]}"
            note = f"重试{attempt}次 " if attempt else ""
            print(
                f"  [{batch.device_id}] seq={batch.seq} ch={batch.channel} pts={len(batch.points)} "
                f"ts={fmt_ts(batch.points[0].ts_ms)} -> {result['status']} {note}{detail} {result['cost_ms']}ms",
                flush=True,
            )


def fmt_ts(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000).strftime("%m-%d %H:%M:%S")


def run_device(device_id: str, batches: list[Batch], ctx: ReplayContext) -> None:
    """单设备串行重放：保证同设备批次先后发出（Kafka 分区键 = deviceId）。"""
    args = ctx.args
    for batch in batches:
        if ctx.stop.is_set():
            return
        if args.speed > 0:
            target = ctx.started_monotonic + (batch.offset_ms / 1000.0) / args.speed
            delay = target - time.monotonic()
            if delay > 0:
                # 分片睡，方便 Ctrl-C 及时退出
                while delay > 0 and not ctx.stop.is_set():
                    time.sleep(min(delay, 1.0))
                    delay = target - time.monotonic()
                if ctx.stop.is_set():
                    return
        wait_s = ctx.quota.acquire(device_id, args.channel, len(batch.points), ctx.stop)
        with ctx.lock:
            ctx.quota_wait_s += wait_s
        if ctx.stop.is_set():
            return

        attempt = 0
        while True:
            ctx.enter_request()
            try:
                result = post(args, batch)
            finally:
                ctx.exit_request()
            # 确定性失败（422 校验 / 400 版本 / 403 设备禁用 / 413 超限）重发同样的字节也不会变
            permanent = result["status"] in (400, 403, 413, 422)
            terminal = result["ok"] or permanent or attempt >= args.max_retries
            ctx.record(batch, result, attempt, terminal)

            if terminal:
                break
            backoff = 2.0**attempt
            if result["headers"]:
                try:
                    backoff = max(backoff, float(result["headers"].get("Retry-After") or 0))
                except (TypeError, ValueError):
                    pass
            if ctx.stop.wait(min(backoff, 60.0)):
                return
            attempt += 1

        if ctx.conn_failures >= 3:
            if not ctx.stop.is_set():
                print(
                    "\n[abort] 连续 3 个请求连不上后端，停止重放"
                    "（确认 ./gradlew :flowtrace-app:bootRun 已启动，或检查 --url）",
                    file=sys.stderr,
                )
            ctx.stop.set()
            return


# --------------------------------------------------------------------------- 预检与自检


def preflight(batches: list[Batch], stats: Stats, args) -> list[str]:
    """发请求前把会被服务端确定性拒收的情况一次说清（省得看到几百条 422 才去查文档）。"""
    problems: list[str] = []
    now_ms = int(time.time() * 1000)
    past = TS_WINDOW_PAST_MS[args.channel]
    lower, upper = now_ms - past, now_ms + TS_WINDOW_FUTURE_MS

    all_points = [p for b in batches for p in b.points]
    too_old = sum(1 for p in all_points if p.ts_ms < lower)
    in_future = sum(1 for p in all_points if p.ts_ms > upper)
    if too_old or in_future:
        hints = ["--time-mode rebase（把整条时间轴平移到最近，保留采样间隔）"]
        if args.channel == "realtime":
            hints.append("--channel backfill（窗口放宽到 7d）")
        problems.append(
            f"{too_old + in_future} 个点超出 {args.channel} 通道时间窗口"
            f"（允许 {fmt_ts(lower)} ~ {fmt_ts(upper)}，共 {len(all_points)} 点）；可用 " + "，或用 ".join(hints)
        )

    bad_coord = sum(1 for p in all_points if abs(p.lat_q) > 900_000_000 or abs(p.lng_q) > 1_800_000_000)
    if bad_coord:
        problems.append(f"{bad_coord} 个点坐标越界（适配阶段未拦住，属脚本 bug）")

    for batch in batches:
        limit = MAX_POINTS[args.channel]
        if len(batch.points) > limit:
            problems.append(f"批次 {batch.batch_id} 点数 {len(batch.points)} 超过通道上限 {limit}")
            break
        if len(batch.body) > PAYLOAD_MAX_BYTES:
            problems.append(
                f"批次 {batch.batch_id} 载荷 {len(batch.body)}B 超过网关 {PAYLOAD_MAX_BYTES}B 上限，请调小 --batch-points"
            )
            break
        for prev, cur in zip(batch.points, batch.points[1:]):
            if cur.ts_ms < prev.ts_ms:
                problems.append(f"批次 {batch.batch_id} 内 ts 倒退（排序逻辑异常）")
                break

    if stats.dropped_ts + stats.dropped_coord + stats.dropped_identity:
        print(
            f"[适配] 丢弃 {stats.dropped_ts + stats.dropped_coord + stats.dropped_identity} 行"
            f"（时间 {stats.dropped_ts} / 坐标 {stats.dropped_coord} / 身份 {stats.dropped_identity}）",
            file=sys.stderr,
        )
    return problems


def dry_run(pb, batches: list[Batch], args) -> int:
    """只解回比对，不连服务端：确认 Delta 展开逐点还原源数据（字节已在主流程里编好）。"""
    ok_batches = 0
    for batch in batches:
        decoded = decode_roundtrip(pb, batch)
        expanded = expand(decoded)
        mismatch = 0
        for point, (ts, lat, lng, _acc, _speed, _bearing, _alt) in zip(batch.points, expanded):
            if (ts, lat, lng) != (point.ts_ms, point.lat_q, point.lng_q):
                mismatch += 1
        ok_batches += 1 if mismatch == 0 else 0
        first, last = batch.points[0], batch.points[-1]
        print(
            f"  [{batch.device_id}] seq={batch.seq} pts={len(batch.points)} "
            f"raw={decoded.ByteSize()}B body={len(batch.body)}B "
            f"{fmt_ts(first.ts_ms)} → {fmt_ts(last.ts_ms)}"
            + (f"  ← 展开后有 {mismatch} 点不一致" if mismatch else "")
        )
    print(
        f"[dry-run] 共 {len(batches)} 批，编码/解码自检通过 {ok_batches} 批，"
        f"覆盖 {sum(len(b.points) for b in batches)} 点，未发请求"
    )
    return 0 if ok_batches == len(batches) else 1


def write_normalized(path: Path, batches: list[Batch]) -> None:
    """落盘适配结果（协议口径的绝对坐标点），便于审计或给其它工具复用。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for batch in batches:
            for point in batch.points:
                handle.write(
                    json.dumps(
                        {
                            "device_id": point.device_id,
                            "user_id": point.user_id,
                            "session_id": batch.session_id,
                            "batch_id": batch.batch_id,
                            "ts_ms": point.ts_ms,
                            "lat_q": point.lat_q,
                            "lng_q": point.lng_q,
                            "accuracy_cm": point.accuracy_cm,
                            "speed_mps": point.speed_mps,
                            "bearing_deg": point.bearing_deg,
                            "altitude_cm": point.altitude_cm,
                            "source": point.source,
                            "flags": point.flags,
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )
    print(f"[适配] 已写出 {path}")


# --------------------------------------------------------------------------- 主流程


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="重放原生轨迹存档到 POST /v1/traces/batch（先适配原生格式，再 Protobuf + Delta + GZIP 上报）",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT, help="原生轨迹 JSONL")
    parser.add_argument("--url", default="http://localhost:8080/v1/traces/batch", help="上报地址")
    parser.add_argument("--channel", choices=["backfill", "realtime"], default="backfill", help="上报通道（历史数据走补传）")
    parser.add_argument("--batch-points", type=int, default=None, help="单批点数（缺省取通道上限：补传 500 / 实时 100）")
    parser.add_argument("--session-gap", type=float, default=600.0, help="会话切分间隙（秒），对齐 processor split-gap-ms；0=不切")
    parser.add_argument(
        "--batch-per-session",
        action="store_true",
        help="一批一会话（默认跨会话打包，批头 session_id 取首点会话；开启后批次数会明显变多）",
    )
    parser.add_argument("--tz", default="Asia/Shanghai", help="原生 timestamp 的时区")
    parser.add_argument(
        "--time-mode",
        choices=["keep", "rebase"],
        default="keep",
        help="keep=保留原始时间戳（超出窗口会被拒收）；rebase=整体平移到最近，保证落在窗口内",
    )
    parser.add_argument("--speed", type=float, default=0.0, help="回放倍速：0=全速（只受限流约束），1=按原始节奏")
    parser.add_argument("--device", action="append", default=None, help="只重放指定 device_id（可重复）")
    parser.add_argument("--user", action="append", default=None, help="只重放指定 user_id（可重复）")
    parser.add_argument("--max-points", type=int, default=None, help="最多重放多少个点（冒烟用，按设备轮转截取；会改变切批，慎用于已入库数据）")
    parser.add_argument("--task-id", default="", help="业务任务 ID（透传存储，可空）")
    parser.add_argument(
        "--batch-id-salt",
        default="v1",
        help="确定性 batchId 的盐；同一盐重跑会被服务端幂等丢弃，要重灌请换值",
    )
    parser.add_argument("--token", default=None, help="Bearer token（本地直连后端时不需要）")
    parser.add_argument("--sdk-version", default=SUPPORTED_SDK_VERSION, help="SDK 版本（后端只接受 1.0.x）")
    parser.add_argument("--app-version", default="9.9.9-replay", help="宿主 App 版本")
    parser.add_argument("--platform", default="android", help="android | ios")
    parser.add_argument("--os-version", default="34", help="系统版本")
    parser.add_argument("--model", default="replay", help="机型")
    parser.add_argument("--limit-batch-per-min", type=int, default=None, help="覆盖批/分钟配额（默认按通道取服务端口径）")
    parser.add_argument("--limit-points-per-min", type=int, default=LIMIT_POINTS_PER_MIN, help="覆盖点/分钟配额")
    parser.add_argument("--no-rate-limit", action="store_true", help="不在客户端排队（后端已调高限流时才用）")
    parser.add_argument(
        "--max-workers",
        type=int,
        default=0,
        help="同时在发的设备数；0=全部设备并行（设备内部仍串行保序）",
    )
    parser.add_argument("--max-retries", type=int, default=3, help="单批重试次数（429/5xx/连接失败）")
    parser.add_argument("--timeout", type=float, default=15.0, help="单次请求超时（秒）")
    parser.add_argument("--json", action="store_true", help="改用 proto JSON 映射发送（仅调试）")
    parser.add_argument("--no-gzip", action="store_true", help="不压缩")
    parser.add_argument("--dry-run", action="store_true", help="只适配 + 编码自检，不发请求")
    parser.add_argument("--normalize-out", type=Path, default=None, help="把适配结果写成 JSONL")
    parser.add_argument("--report", type=Path, default=GEN_DIR / "replay-report.json", help="重放报告落盘路径")
    parser.add_argument("--list-devices", action="store_true", help="只打印设备/用户/点数分布，退出")
    args = parser.parse_args()

    if args.batch_points is not None and args.batch_points < 1:
        parser.error("--batch-points 必须 ≥ 1")
    if args.speed < 0:
        parser.error("--speed 不能为负（0 = 全速）")
    if args.channel == "realtime" and args.batch_points is None:
        args.batch_points = MAX_POINTS["realtime"]
    return args


def apply_filters(by_device, args) -> dict[str, list[Point]]:
    """按 --device / --user / --max-points 收窄数据（冒烟与小范围验证）。"""
    devices = set(args.device) if args.device else None
    users = set(args.user) if args.user else None
    filtered: dict[str, list[Point]] = {}
    for device_id, points in by_device.items():
        if devices and device_id not in devices:
            continue
        if users:
            points = [p for p in points if p.user_id in users]
        if points:
            filtered[device_id] = points

    if args.max_points:
        # 按设备轮转截取：样本覆盖多台设备，而不是把第一台设备的点全发出去
        budget = args.max_points
        keep: dict[str, list[Point]] = {device: [] for device in filtered}
        cursor = {device: 0 for device in filtered}
        while budget > 0 and any(cursor[d] < len(filtered[d]) for d in filtered):
            for device in filtered:
                if budget <= 0:
                    break
                if cursor[device] < len(filtered[device]):
                    keep[device].append(filtered[device][cursor[device]])
                    cursor[device] += 1
                    budget -= 1
        filtered = {device: pts for device, pts in keep.items() if pts}
    return filtered


def print_device_table(by_device) -> None:
    print(f"{'device_id':<18}{'users':<8}{'points':<9}{'first':<16}{'last':<16}")
    for device_id in sorted(by_device, key=lambda d: -len(by_device[d])):
        points = by_device[device_id]
        users = len({p.user_id for p in points})
        print(
            f"{device_id:<18}{users:<8}{len(points):<9}"
            f"{fmt_ts(points[0].ts_ms):<16}{fmt_ts(points[-1].ts_ms):<16}"
        )
    print(f"合计 {len(by_device)} 台设备 / {sum(len(v) for v in by_device.values())} 点")


def main() -> int:
    args = parse_args()
    tz = resolve_tz(args.tz)
    pb = load_pb()

    if not args.input.exists():
        sys.exit(f"输入文件不存在：{args.input}")

    print(f"[适配] 读取 {args.input}")
    stats = Stats()
    by_device = read_native(args.input, tz, stats)
    by_device = {device: sort_dedup(points, stats) for device, points in by_device.items() if points}

    if args.list_devices:
        print_device_table(by_device)
        return 0

    # 时间窗口：keep 会在预检里报出来；rebase 直接平移到「5 秒前采集完」
    if args.time_mode == "rebase":
        offset = shift_timeline(by_device, int(time.time() * 1000) - 5_000)
        print(f"[适配] 时间轴平移 {offset / 1000:+.0f}s（最新点对齐到 5 秒前）")

    by_device = apply_filters(by_device, args)
    if not by_device:
        sys.exit("过滤后没有可重放的点（检查 --device / --user / --max-points）")

    batches = build_batches(by_device, args, stats)
    total_points = sum(len(b.points) for b in batches)
    print(
        f"[适配] 读入 {stats.read} 行 → 保留 {total_points} 点"
        f"（去掉重复 {stats.dedup} 行、负速度归零 {stats.neg_speed} 处）"
    )
    print(
        f"[适配] {len(by_device)} 台设备 / {stats.users} 个用户 / {stats.sessions} 个会话 → "
        f"{len(batches)} 批（≤{MAX_POINTS[args.channel] if not args.batch_points else min(args.batch_points, MAX_POINTS[args.channel])} 点/批，{args.channel} 通道）"
    )

    if args.normalize_out:
        write_normalized(args.normalize_out, batches)

    # 排期：offset 相对全局最早点
    timeline_start = min(p.ts_ms for pts in by_device.values() for p in pts)
    for batch in batches:
        batch.offset_ms = batch.points[0].ts_ms - timeline_start
        if not batch.body:
            request = build_request(pb, batch, args)
            batch.body, batch.content_type, batch.content_encoding = encode(pb, request, args.json, not args.no_gzip)

    if args.dry_run:
        return dry_run(pb, batches, args)

    problems = preflight(batches, stats, args)
    if problems:
        print("\n[预检失败]", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 2

    span_s = (max(p.ts_ms for pts in by_device.values() for p in pts) - timeline_start) / 1000
    quota_minutes = max((len(pts) / args.limit_points_per_min for pts in by_device.values()), default=0)

    quota = DeviceQuota(
        batch_limit_rt=args.limit_batch_per_min or LIMIT_BATCH_PER_MIN["realtime"],
        batch_limit_bf=args.limit_batch_per_min or LIMIT_BATCH_PER_MIN["backfill"],
        points_per_min=args.limit_points_per_min,
    )
    if args.no_rate_limit:
        quota = DeviceQuota(batch_limit_rt=10**9, batch_limit_bf=10**9, points_per_min=10**12)

    plan: dict[str, list[Batch]] = defaultdict(list)
    for batch in sorted(batches, key=lambda b: (b.offset_ms, b.seq)):
        plan[batch.device_id].append(batch)

    # 0 = 全部设备并行：每台设备一个 worker（设备内批次串行，保 Kafka 分区有序）
    # 每台设备同一时刻最多 1 个在途请求，所以在途上限取设备数的 2 倍就够，不必再压
    workers = len(plan) if args.max_workers <= 0 else min(args.max_workers, len(plan))
    ctx = ReplayContext(args=args, quota=quota, inflight=threading.BoundedSemaphore(max(8, workers * 2)))
    ctx.started_monotonic = time.monotonic()

    print(
        f"[重放] {workers} 台设备并行（每台内部按时间串行保序），时间跨度 {span_s / 3600:.2f}h，"
        f"倍速 {args.speed or '全速'}，限流下限约 {quota_minutes * 60:.0f}s（单设备点数额度）→ {args.url}"
    )

    started = time.monotonic()
    from concurrent.futures import ThreadPoolExecutor, as_completed

    pool = ThreadPoolExecutor(max_workers=workers)
    try:
        futures = [pool.submit(run_device, device, device_batches, ctx) for device, device_batches in plan.items()]
        for future in as_completed(futures):
            future.result()
    except KeyboardInterrupt:
        # 必须在这里置位：with 语句会先 shutdown(wait=True)，worker 看不到 stop 会继续发
        print("\n[中断] 正在停止（等待在途请求返回）……", file=sys.stderr)
        ctx.stop.set()
        pool.shutdown(wait=True, cancel_futures=True)
    else:
        pool.shutdown(wait=True)

    elapsed = time.monotonic() - started
    summary = {
        "input": str(args.input),
        "url": args.url,
        "channel": args.channel,
        "batchIdSalt": args.batch_id_salt,
        "timeMode": args.time_mode,
        "points": total_points,
        "devices": len(plan),
        "batches": len(batches),
        "attempts": ctx.attempts,
        "ok": ctx.ok,
        "failed": ctx.failed,
        "deduplicated": ctx.deduplicated,
        "acceptedPoints": ctx.accepted_points,
        "statusCounts": {str(k): v for k, v in sorted(ctx.status_counts.items())},
        "responseStatusCounts": {str(k): v for k, v in sorted(ctx.response_status_counts.items())},
        "quotaWaitSec": round(ctx.quota_wait_s, 1),
        "elapsedSec": round(elapsed, 1),
        "peakInflight": ctx.peak_inflight,
        "normalized": {
            "dropped": stats.dropped_ts + stats.dropped_coord + stats.dropped_identity,
            "dedup": stats.dedup,
            "negSpeedFixed": stats.neg_speed,
        },
        "failures": ctx.failures,
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    print(
        f"[summary] 批次 {len(batches)}（{ctx.attempts} 次请求）成功 {ctx.ok} 失败 {ctx.failed} 幂等命中 {ctx.deduplicated} "
        f"accepted点数 {ctx.accepted_points}/{total_points} 用时 {elapsed:.1f}s "
        f"并发峰值 {ctx.peak_inflight} 限流等待 {ctx.quota_wait_s:.1f}s"
    )
    retried = ctx.attempts - len(batches)
    if retried:
        retry_brief = "、".join(f"{status}×{count}" for status, count in sorted(ctx.response_status_counts.items()) if status != 200)
        print(f"[重试] {retried} 次被拒后重发（{retry_brief}）；「幂等命中」为正常现象，说明该批此前已受理")
    # 面板观感提示：全速重放是亚秒突发，Prometheus 15s 抓取 + 面板 rate(...[1m]) 只会留一两个非零点，
    # 常见误解是「跑完了 QPS 面板还是 0」。真实吞吐以本行用时为准，要看面板就用 --speed 拉长。
    if not args.dry_run and elapsed < 60 and len(batches) > 1:
        print(
            f"[提示] 本轮 {elapsed:.1f}s 打完 {len(batches)} 批 ≈ {len(batches) / max(elapsed, 0.001):.0f} 批/s。"
            "这一突发在「上报 QPS」面板上最多留一两个非零点（rate[1m] + 15s 抓取），之后自然归 0；"
            "要在面板上看到持续曲线，用 --speed 摊到分钟级（如 --speed 815 ≈ 2 分钟）。"
        )
    print(f"[report] {args.report}")
    if ctx.failures:
        print("[失败样例]", file=sys.stderr)
        for failure in ctx.failures[:5]:
            print(f"  - {failure}", file=sys.stderr)
    return 0 if ctx.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
