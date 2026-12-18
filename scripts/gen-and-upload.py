#!/usr/bin/env python3
"""上报接口测试脚本：生成模拟轨迹 -> Protobuf + Delta 编码 -> GZIP -> POST /v1/traces/batch。

用途：本地联调 / 压测 flowtrace-upload（04 §2），也可用于造数据后到 processor / 查询侧核对结果。

约定对齐（AGENTS.md「关键设计约定」、proto/trace.proto）：
- 编码链路只用 Protobuf + Delta + GZIP：批头 base 放首点绝对值，批内点做「相对前一点」的链式增量；
- 坐标整数量化 ×1e7（lat_q / lng_q）；
- 批内点按 ts 升序，实时通道 ≤50 点、补传通道 ≤500 点；
- batchId 必须是 UUID（服务端拿它做幂等键与 trace_batch 主键，非法直接 422）。

依赖：python3 + protobuf 运行时（`pip install protobuf`）+ protoc（`brew install protobuf`）。
本次生成的 `trace_pb2.py` 落在 scripts/.gen/（已 gitignore），proto 变更后会自动重新生成。

示例：
    # 本地发一批 20 点（默认实时通道，gzip + protobuf）
    python3 scripts/gen-and-upload.py

    # 连发 10 批、每批 100 点、补传通道，每批间隔 200ms（注意补传限流 6 批/分钟）
    python3 scripts/gen-and-upload.py --channel backfill --points 100 --batches 10 --batch-gap-ms 200

    # 只生成不发请求，把编码后的字节解回来核对 Delta 展开结果
    python3 scripts/gen-and-upload.py --points 30 --dry-run

    # 编码链路出问题时的对照调试：走 proto JSON 映射（服务端同样支持，仅调试用）
    python3 scripts/gen-and-upload.py --json

退出码：0 = 全部批次 2xx；1 = 存在失败批次（含连接失败）。
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import random
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
PROTO_FILE = REPO_ROOT / "proto" / "trace.proto"
GEN_DIR = Path(__file__).resolve().parent / ".gen"

# 与 proto/trace.proto 的枚举数值保持一致（避免依赖生成模块里的常量名）
CHANNEL_REALTIME = 1
CHANNEL_BACKFILL = 2
SOURCE_GPS = 1

# 端侧契约上限（proto 注释：points 1..500；实时通道小批 ≤50 点）
MAX_POINTS_REALTIME = 50
MAX_POINTS_BACKFILL = 500

# 服务端限流口径（application.yaml flowtrace.upload.limit-*），仅用于提示，不参与逻辑
LIMIT_BATCH_PER_MIN = {"realtime": 12, "backfill": 6}
LIMIT_POINTS_PER_MIN = 6000

# 服务端载荷上限（07 §3）：Content-Length ≤256KB，解压后 ≤2MB
PAYLOAD_MAX_BYTES = 262_144
GUNZIP_MAX_BYTES = 2_097_152

# 运动档位：速度区间（m/s）、每步航向抖动（弧度）、停车概率
MOTION_PROFILES = {
    "static": {"speed": (0.0, 0.3), "turn": 0.4, "stop": 0.0},
    "walking": {"speed": (0.8, 1.8), "turn": 0.25, "stop": 0.02},
    "cycling": {"speed": (3.0, 6.5), "turn": 0.15, "stop": 0.02},
    "driving": {"speed": (6.0, 18.0), "turn": 0.08, "stop": 0.08},
}

METERS_PER_DEG_LAT = 111_320.0


# --------------------------------------------------------------------------- 依赖与代码生成


def load_pb():
    """加载 protobuf 生成模块；proto 比生成产物新时用 protoc 重新生成。"""
    try:
        import google.protobuf  # noqa: F401
    except ImportError:
        sys.exit("缺少 protobuf 运行时：python3 -m pip install protobuf")

    if not GEN_DIR.is_dir():
        GEN_DIR.mkdir(parents=True)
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


# --------------------------------------------------------------------------- 数据生成


@dataclass
class SimPoint:
    """一个绝对位置的轨迹点（编码前；批内会被转成相对前一点的 Delta）。"""

    ts_ms: int
    lat_q: int
    lng_q: int
    accuracy_cm: int
    speed_mps: float
    bearing_deg: int
    altitude_cm: int
    source: int


class TrackSimulator:
    """沿「航向随机游走」生成连续轨迹：多批之间位置与时间自然衔接，像同一台设备一直跑。"""

    def __init__(self, rng: random.Random, lat: float, lng: float, ts_ms: int, motion: str):
        self.rng = rng
        self.lat = lat
        self.lng = lng
        self.ts_ms = ts_ms
        self.profile = MOTION_PROFILES[motion]
        self.heading = rng.uniform(0, 2 * math.pi)
        self.altitude_cm = rng.randint(3_000, 6_000)
        self._emitted = 0

    def next_points(self, count: int, interval_ms: int) -> list[SimPoint]:
        points: list[SimPoint] = []
        for _ in range(count):
            # 除全局首点外都先推进一个采样间隔：多批之间时间与位置连续，不产生跨批重复点
            if self._emitted > 0:
                self._step(interval_ms)
            points.append(self._snapshot())
            self._emitted += 1
        return points

    def _step(self, interval_ms: int) -> None:
        """按当前档位推进一个采样间隔：航向随机漂移 + 速度涨落 + 偶发停车。"""
        dt = interval_ms / 1000.0
        low, high = self.profile["speed"]
        speed = 0.0 if self.rng.random() < self.profile["stop"] else self.rng.uniform(low, high)
        self.heading += self.rng.gauss(0, self.profile["turn"])

        meters = speed * dt
        d_lat = meters * math.cos(self.heading) / METERS_PER_DEG_LAT
        d_lng = meters * math.sin(self.heading) / (METERS_PER_DEG_LAT * math.cos(math.radians(self.lat)))
        self.lat = min(max(self.lat + d_lat, -85.0), 85.0)
        self.lng = ((self.lng + d_lng + 180.0) % 360.0) - 180.0
        self.ts_ms += interval_ms
        self.altitude_cm = max(0, self.altitude_cm + self.rng.randint(-60, 60))
        self._last_speed = speed

    def _snapshot(self) -> SimPoint:
        speed = getattr(self, "_last_speed", 0.0)
        return SimPoint(
            ts_ms=self.ts_ms,
            lat_q=int(round(self.lat * 1e7)),
            lng_q=int(round(self.lng * 1e7)),
            # 定位精度 68% 置信，米级抖动
            accuracy_cm=self.rng.randint(400, 2_500),
            speed_mps=round(speed, 2),
            bearing_deg=int(math.degrees(self.heading)) % 360,
            altitude_cm=self.altitude_cm,
            source=SOURCE_GPS,
        )


# --------------------------------------------------------------------------- 编码


def build_request(pb, args, points: list[SimPoint]):
    """按 proto 契约装配 TraceBatchRequest：批头放首点绝对值，其余点存链式增量。"""
    first = points[0]
    req = pb.TraceBatchRequest()
    header = req.header
    header.batch_id = str(uuid.uuid4())  # 服务端只要求合法 UUID（SDK 侧用 UUIDv7，排序友好）
    header.schema_version = "1.0"
    header.device_id = args.device_id
    header.user_id = args.user_id
    header.session_id = args.session_id
    header.task_id = args.task_id
    header.base.ts_ms = first.ts_ms
    header.base.lat_q = first.lat_q
    header.base.lng_q = first.lng_q
    header.channel = CHANNEL_BACKFILL if args.channel == "backfill" else CHANNEL_REALTIME
    header.sdk.sdk_version = args.sdk_version
    header.sdk.app_version = "0.1.0"
    header.sdk.platform = "android"
    header.sdk.os_version = "34"
    header.sdk.model = "Pixel 8"
    header.client_ts_ms = int(time.time() * 1000)

    prev = first
    for point in points:
        delta = req.points.add()
        delta.d_ts = point.ts_ms - prev.ts_ms
        delta.d_lat = point.lat_q - prev.lat_q
        delta.d_lng = point.lng_q - prev.lng_q
        delta.accuracy_cm = point.accuracy_cm
        delta.speed_mps = point.speed_mps
        delta.bearing_deg = point.bearing_deg
        delta.altitude_cm = point.altitude_cm
        delta.source = point.source
        delta.flags = 0
        prev = point
    return req


def encode(pb, req, as_json: bool, compress: bool) -> tuple[bytes, str, str | None]:
    """序列化 + 可选 gzip；返回 (body, Content-Type, Content-Encoding)。"""
    if as_json:
        # proto JSON 映射（字段名 camelCase），服务端 ProtobufJsonFormatHttpMessageConverter 可直接解
        body = json.dumps(json_format(pb, req), ensure_ascii=False).encode("utf-8")
        content_type = "application/json"
    else:
        body = req.SerializeToString()
        content_type = "application/x-protobuf"

    content_encoding = None
    if compress:
        body = gzip.compress(body, compresslevel=6, mtime=0)
        content_encoding = "gzip"
    return body, content_type, content_encoding


def json_format(pb, req) -> dict:
    from google.protobuf import json_format as jf

    return jf.MessageToDict(req, preserving_proto_field_name=False)


def decode_roundtrip(pb, body: bytes, content_type: str, content_encoding: str | None):
    """把待发送字节解回来，确认服务端将看到什么（dry-run 自检用）。"""
    if content_encoding == "gzip":
        body = gzip.decompress(body)
    req = pb.TraceBatchRequest()
    if content_type == "application/json":
        from google.protobuf import json_format as jf

        jf.Parse(body.decode("utf-8"), req)
    else:
        req.ParseFromString(body)
    return req


def expand(base, points) -> list[tuple[int, int, int]]:
    """按服务端口径展开 Delta 链：cur = prev + delta，prev₀ = 批头 base。"""
    ts, lat, lng = base.ts_ms, base.lat_q, base.lng_q
    out: list[tuple[int, int, int]] = []
    for delta in points:
        ts += delta.d_ts
        lat += delta.d_lat
        lng += delta.d_lng
        out.append((ts, lat, lng))
    return out


# --------------------------------------------------------------------------- 发送


def response_data(payload):
    """统一信封 `{code,message,data,...}` 取业务数据；兼容旧版裸 DTO。"""
    if isinstance(payload, dict) and "data" in payload:
        data = payload.get("data")
        return data if isinstance(data, dict) else {}
    return payload if isinstance(payload, dict) else {}


def post(args, body: bytes, content_type: str, content_encoding: str | None) -> dict:
    headers = {
        "Content-Type": content_type,
        "Accept": "application/json",
        # 网关鉴权后注入的身份头，本地直连后端时后端不校验，带上便于和访问日志对照
        "X-User-Id": args.user_id,
        "X-Device-Id": args.device_id,
    }
    if content_encoding:
        headers["Content-Encoding"] = content_encoding
    if args.token:
        headers["Authorization"] = f"Bearer {args.token}"

    request = urllib.request.Request(args.url, data=body, headers=headers, method="POST")
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=args.timeout) as response:
            status, text, resp_headers = response.status, response.read().decode("utf-8", "replace"), response.headers
    except urllib.error.HTTPError as err:
        status, text, resp_headers = err.code, err.read().decode("utf-8", "replace"), err.headers
    except urllib.error.URLError as err:
        return {"ok": False, "status": 0, "text": f"连接失败：{err.reason}", "cost_ms": 0, "headers": {}}
    return {
        "ok": 200 <= status < 300,
        "status": status,
        "text": text,
        "cost_ms": int((time.perf_counter() - started) * 1000),
        "headers": resp_headers,
    }


# --------------------------------------------------------------------------- 主流程


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="生成模拟轨迹并上报 POST /v1/traces/batch（Protobuf + Delta + GZIP）",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--url", default="http://localhost:8080/v1/traces/batch", help="上报地址")
    parser.add_argument("--device-id", default="test-dev-001", help="设备 ID（Kafka 分区键）")
    parser.add_argument("--user-id", default="test-user-001", help="用户 ID")
    parser.add_argument("--session-id", default=None, help="采集会话 ID，缺省随机 UUID")
    parser.add_argument("--task-id", default="test-task-001", help="业务任务 ID（透传存储）")
    parser.add_argument("--token", default=None, help="Bearer token（本地直连后端时不需要）")
    parser.add_argument("--sdk-version", default="1.0.0", help="SDK 版本（服务端只接受 1.0.x）")
    parser.add_argument("--channel", choices=["realtime", "backfill"], default="realtime", help="上报通道")
    parser.add_argument("--points", type=int, default=None, help="每批点数（缺省实时 20 / 补传 200）")
    parser.add_argument("--batches", type=int, default=1, help="连续发送批次数")
    parser.add_argument("--batch-gap-ms", type=int, default=1_000, help="批间隔（毫秒）")
    parser.add_argument("--interval-ms", type=int, default=5_000, help="相邻采样点时间间隔（毫秒）")
    parser.add_argument("--motion", choices=sorted(MOTION_PROFILES), default="walking", help="运动档位模拟")
    parser.add_argument("--start-lat", type=float, default=39.9042, help="起点纬度")
    parser.add_argument("--start-lng", type=float, default=116.4074, help="起点经度")
    parser.add_argument("--seed", type=int, default=None, help="随机种子（便于复现同一批数据）")
    parser.add_argument("--json", action="store_true", help="改用 proto JSON 映射发送（仅调试）")
    parser.add_argument("--no-gzip", action="store_true", help="不压缩（不发 Content-Encoding）")
    parser.add_argument("--dry-run", action="store_true", help="只生成并自检，不发请求")
    parser.add_argument("--timeout", type=float, default=10.0, help="单次请求超时（秒）")
    args = parser.parse_args()

    if args.points is None:
        args.points = 20 if args.channel == "realtime" else 200
    args.session_id = args.session_id or str(uuid.uuid4())

    limit = MAX_POINTS_REALTIME if args.channel == "realtime" else MAX_POINTS_BACKFILL
    if not 1 <= args.points <= limit:
        parser.error(f"--points 必须在 1..{limit}（{args.channel} 通道上限）")
    if args.batches < 1:
        parser.error("--batches 至少为 1")
    return args


def warn_rate_limit(args) -> None:
    """超出服务端限流口径时提前提示，避免把「429」误判成接口故障。"""
    batch_limit = LIMIT_BATCH_PER_MIN[args.channel]
    if args.batches > batch_limit and args.batch_gap_ms * args.batches < 60_000:
        print(
            f"[warn] {args.batches} 批在 1 分钟内可能超过 {args.channel} 通道限流（{batch_limit} 批/分钟），"
            f"预计会收到 429 + Retry-After",
            file=sys.stderr,
        )
    total_points = args.points * args.batches
    if total_points > LIMIT_POINTS_PER_MIN and args.batch_gap_ms * args.batches < 60_000:
        print(f"[warn] 合计 {total_points} 点，可能超过设备点数配额（{LIMIT_POINTS_PER_MIN} 点/分钟）", file=sys.stderr)


def human_bytes(size: int) -> str:
    return f"{size}B" if size < 1024 else f"{size / 1024:.1f}KB"


def main() -> int:
    args = parse_args()
    pb = load_pb()
    rng = random.Random(args.seed)
    simulator = TrackSimulator(
        rng=rng,
        lat=args.start_lat,
        lng=args.start_lng,
        ts_ms=int(time.time() * 1000) - args.points * args.interval_ms,
        motion=args.motion,
    )

    warn_rate_limit(args)
    total_accepted = failed = 0

    for index in range(1, args.batches + 1):
        points = simulator.next_points(args.points, args.interval_ms)
        req = build_request(pb, args, points)
        body, content_type, content_encoding = encode(pb, req, args.json, not args.no_gzip)

        if len(body) > PAYLOAD_MAX_BYTES:
            print(f"[warn] 载荷 {human_bytes(len(body))} 超过网关 256KB 上限", file=sys.stderr)

        tag = f"{index}/{args.batches}"
        head = (
            f"[{tag}] batchId={req.header.batch_id} points={len(points)} "
            f"raw={human_bytes(req.ByteSize())} body={human_bytes(len(body))}"
        )

        if args.dry_run:
            decoded = decode_roundtrip(pb, body, content_type, content_encoding)
            absolute = expand(decoded.header.base, decoded.points)
            first_ts, first_lat, first_lng = absolute[0]
            last_ts, last_lat, last_lng = absolute[-1]
            print(
                f"{head} channel={decoded.header.channel} "
                f"首点=({first_lat / 1e7:.7f},{first_lng / 1e7:.7f}) "
                f"末点=({last_lat / 1e7:.7f},{last_lng / 1e7:.7f}) "
                f"跨度={(last_ts - first_ts) / 1000:.0f}s [dry-run 已解回 {len(absolute)} 点]"
            )
            total_accepted += decoded.points.__len__()
            if index < args.batches:
                time.sleep(args.batch_gap_ms / 1000)
            continue

        result = post(args, body, content_type, content_encoding)
        extra = ""
        if result["ok"]:
            try:
                data = response_data(json.loads(result["text"]))
                total_accepted += int(data.get("accepted", 0))
                extra = f"accepted={data.get('accepted')} next={data.get('nextUploadIntervalSec')}s"
            except json.JSONDecodeError:
                extra = f"body={result['text'][:200]}"
        else:
            failed += 1
            if result["status"] == 0:
                extra = result["text"] + "（后端起了吗？./gradlew :flowtrace-app:bootRun）"
            elif result["status"] == 429:
                retry_after = result["headers"].get("Retry-After") if result["headers"] else None
                extra = f"Retry-After={retry_after}s（限流，非接口故障） body={result['text'][:300]}"
            else:
                extra = f"body={result['text'][:300]}"

        print(f"{head} -> {result['status']} {extra} {result['cost_ms']}ms")

        if index < args.batches:
            time.sleep(args.batch_gap_ms / 1000)

    if args.dry_run:
        print(f"[dry-run] 共 {args.batches} 批 {total_accepted} 点，编码/解码自检通过，未发请求")
        return 0

    print(f"[summary] 批次数={args.batches} 失败={failed} accepted点数={total_accepted}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
