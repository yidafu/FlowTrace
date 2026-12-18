#!/usr/bin/env python3
"""生成 golden vectors（proto/testdata/v1/，02 §8）：SDK(KMP)/后端(Kotlin)/python 三端对拍的一致性锚。

一致性口径：断言落在 **pre-gzip protobuf 字节** 的 sha256（`sha256ProtobufRaw`）+ 解码语义 +
pointId（UUIDv5(POINT_NS, "{batchId}:{idx}")）；**不比对 gzip 字节**（各端 GZIP 的 OS 字节/
压缩级别差异属传输层兼容，RFC 1952 即可）。

目录约定（02 §8）：
    proto/testdata/v1/
      README.md                    # 本脚本说明（格式与再生成步骤）
      cases/<name>.bin/.json       # .bin = gzip 后的 TraceBatchRequest 字节
                                   # .json = 元信息 + 期望解码绝对值 + 期望 pointId + sha256ProtobufRaw
      invalid/<name>.bin/.json     # 期望 422 + 对应错误码

再生成：`.venv/bin/python3 scripts/gen-golden-vectors.py`（依赖 .venv 的 protobuf 运行时 +
brew protoc；脚本确定性：固定随机种子与固定 batchId，重复运行字节级幂等）。
修改协议 = 新增向量 + 旧向量保留（02 §8）。
"""

from __future__ import annotations

import gzip
import hashlib
import json
import math
import os
import random
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
PROTO_FILE = REPO_ROOT / "proto" / "trace.proto"
GEN_DIR = Path(__file__).resolve().parent / ".gen"
OUT_DIR = REPO_ROOT / "proto" / "testdata" / "v1"

CHANNEL_REALTIME = 1
CHANNEL_BACKFILL = 2
SOURCE_GPS = 1

POINT_NS = uuid.UUID("7d1a6b34-8f2c-4e5a-9b0d-1c2e3f4a5b6c")

# 固定基准时间（确定性）
BASE_TS_MS = 1_735_689_600_000

# 固定 batchId（合法 UUID 字符串；服务端只要求 UUID，SDK 侧生产环境用 UUIDv7）
BATCH_IDS = {
    "single-point": "0192c40a-7000-7000-8000-000000000001",
    "walk-20": "0192c40a-7000-7000-8000-000000000002",
    "drive-50-full": "0192c40a-7000-7000-8000-000000000003",
    "backfill-500": "0192c40a-7000-7000-8000-000000000004",
    "negative-coords": "0192c40a-7000-7000-8000-000000000005",
    "dateline": "0192c40a-7000-7000-8000-000000000006",
    "high-latitudes": "0192c40a-7000-7000-8000-000000000007",
    "min-deltas": "0192c40a-7000-7000-8000-000000000008",
    "empty-points": "0192c40a-7000-7000-8000-000000000101",
    "unsorted": "0192c40a-7000-7000-8000-000000000102",
    "coord-overflow": "0192c40a-7000-7000-8000-000000000103",
}

DEVICE_ID = "device-golden-0001"
USER_ID = "user-golden-0001"
SESSION_ID = "0192c40a-7000-7000-8000-0000000000ff"
TASK_ID = "task-golden-0001"

# 量化上限（02 §2 / 后端 BatchValidator）
MAX_LAT_Q = 900_000_000
MAX_LNG_Q = 1_800_000_000  # noqa: F841（向量未用，保留对齐文档）

METERS_PER_DEG_LAT = 111_320.0


def load_pb():
    """加载 protobuf 生成模块；proto 比生成产物新时用 protoc 重新生成（与 gen-and-upload.py 同链）。"""
    try:
        import google.protobuf  # noqa: F401
    except ImportError:
        sys.exit("缺少 protobuf 运行时：.venv/bin/python3 -m pip install protobuf")

    if not GEN_DIR.is_dir():
        GEN_DIR.mkdir(parents=True)
    pb2_path = GEN_DIR / "trace_pb2.py"
    if not pb2_path.exists() or pb2_path.stat().st_mtime < PROTO_FILE.stat().st_mtime:
        protoc = os.environ.get("PROTOC") or shutil.which("protoc")
        if not protoc:
            sys.exit("找不到 protoc：brew install protobuf（或设置 PROTOC 环境变量）")
        subprocess.run(
            [protoc, f"-I{PROTO_FILE.parent}", f"--python_out={GEN_DIR}", str(PROTO_FILE)],
            check=True,
        )
        shutil.rmtree(GEN_DIR / "__pycache__", ignore_errors=True)

    sys.path.insert(0, str(GEN_DIR))
    import trace_pb2  # noqa: E402

    return trace_pb2


def build_request(pb, name: str, channel: int, points: list[dict], base_ts: int, base_lat_q: int, base_lng_q: int):
    """按 proto 契约装配 TraceBatchRequest：批头放首点绝对值，其余点存链式增量。

    points 为绝对值 dict；空批（invalid 用）以 (base_ts/base_lat_q/base_lng_q) 显式给 base。
    """
    req = pb.TraceBatchRequest()
    header = req.header
    header.batch_id = BATCH_IDS[name]
    header.schema_version = "1.0"
    header.device_id = DEVICE_ID
    header.user_id = USER_ID
    header.session_id = SESSION_ID
    header.task_id = TASK_ID
    header.base.ts_ms = base_ts
    header.base.lat_q = base_lat_q
    header.base.lng_q = base_lng_q
    header.channel = channel
    header.sdk.sdk_version = "0.1.0"
    header.sdk.app_version = "1.0.0"
    header.sdk.platform = "android"
    header.sdk.os_version = "34"
    header.sdk.model = "Pixel 8"
    header.client_ts_ms = BASE_TS_MS + 999_999

    prev_ts, prev_lat, prev_lng = base_ts, base_lat_q, base_lng_q
    for p in points:
        delta = req.points.add()
        delta.d_ts = p["tsMs"] - prev_ts
        delta.d_lat = p["latQ"] - prev_lat
        delta.d_lng = p["lngQ"] - prev_lng
        delta.accuracy_cm = p["accuracyCm"]
        delta.speed_mps = p["speedMps"]
        delta.bearing_deg = p["bearingDeg"]
        delta.altitude_cm = p["altitudeCm"]
        delta.source = p["source"]
        delta.flags = p["flags"]
        prev_ts, prev_lat, prev_lng = p["tsMs"], p["latQ"], p["lngQ"]
    return req


def quantize(deg: float) -> int:
    # python 内建 round 即银行家舍入，02 §2「半数舍入到偶数」
    return int(round(deg * 1e7))


def walk_points(
    rng: random.Random,
    count: int,
    start_lat: float,
    start_lng: float,
    step_s: int,
    flags_at: dict[int, int] | None = None,
    start_ts_ms: int | None = None,
) -> list[dict]:
    """确定性「航向随机游走」轨迹（速度 1.0~1.8 m/s；flags_at 按点序注入标志位）。

    start_ts_ms：段起始绝对时间（拼接多段时传续接时间，保证批内 ts 升序）。
    """
    flags_at = flags_at or {}
    points = []
    lat, lng = start_lat, start_lng
    ts = BASE_TS_MS if start_ts_ms is None else start_ts_ms
    heading = rng.uniform(0, 360)
    for i in range(count):
        speed = rng.uniform(1.0, 1.8)
        heading = (heading + rng.gauss(0, 15)) % 360
        meters = speed * step_s
        rad = math.radians(heading)
        d_lat = meters * math.cos(rad) / METERS_PER_DEG_LAT
        d_lng = meters * math.sin(rad) / (METERS_PER_DEG_LAT * math.cos(math.radians(lat)))
        lat += d_lat
        lng += d_lng
        points.append(
            {
                "tsMs": ts + i * step_s * 1000,
                "latQ": quantize(lat),
                "lngQ": quantize(lng),
                "accuracyCm": rng.randint(400, 2500),
                "speedMps": round(speed, 2),
                "bearingDeg": int(heading) % 360,
                "altitudeCm": 3500 + rng.randint(-60, 60),
                "source": SOURCE_GPS,
                "flags": flags_at.get(i, 0),
            }
        )
    return points


def case_vectors(pb) -> list[dict]:
    """全部 cases（02 §8 命名与语义）。"""
    rng = random.Random(42)  # 固定种子 → 重复运行字节级幂等
    vectors = []

    def add(name: str, description: str, channel: int, points: list[dict], base=None):
        if base is None:
            base = (points[0]["tsMs"], points[0]["latQ"], points[0]["lngQ"])
        req = build_request(pb, name, channel, points, *base)
        raw = req.SerializeToString()
        header = req.header
        meta = {
            "name": name,
            "description": description,
            "header": {
                "batchId": header.batch_id,
                "schemaVersion": header.schema_version,
                "deviceId": header.device_id,
                "userId": header.user_id,
                "sessionId": header.session_id,
                "taskId": header.task_id,
                "channel": header.channel,
                "clientTsMs": header.client_ts_ms,
                "base": {"tsMs": header.base.ts_ms, "latQ": header.base.lat_q, "lngQ": header.base.lng_q},
                "sdk": {
                    "sdkVersion": header.sdk.sdk_version,
                    "appVersion": header.sdk.app_version,
                    "platform": header.sdk.platform,
                    "osVersion": header.sdk.os_version,
                    "model": header.sdk.model,
                },
            },
            "expectedPoints": points,
            "expectedPointIds": [
                str(uuid.uuid5(POINT_NS, f"{header.batch_id}:{idx}")) for idx in range(len(points))
            ],
            "sha256ProtobufRaw": hashlib.sha256(raw).hexdigest(),
        }
        vectors.append(
            {
                "name": name,
                "bin": gzip.compress(raw, compresslevel=6, mtime=0),
                "json": meta,
            }
        )

    # 1. single-point：1 点（批头 base = 唯一点，三个 delta 全 0）
    add(
        "single-point",
        "单点批：批头 base 即唯一点绝对值，三个 delta 全 0（proto3 省略）",
        CHANNEL_REALTIME,
        [
            {
                "tsMs": BASE_TS_MS,
                "latQ": quantize(39.9087),
                "lngQ": quantize(116.3975),
                "accuracyCm": 1200,
                "speedMps": 0.0,
                "bearingDeg": 0,
                "altitudeCm": 4300,
                "source": SOURCE_GPS,
                "flags": 0,
            }
        ],
    )

    # 2. walk-20：20 点步行实时批（含 flags 透传：0x04 MOTION_CHANGE / 0x10 LOW_BATTERY）
    add(
        "walk-20",
        "20 点步行实时批（≤50 点上限内；含 flags 0x04/0x10）",
        CHANNEL_REALTIME,
        walk_points(rng, 20, 39.9087, 116.3975, 20, flags_at={3: 0x04, 19: 0x10}),
    )

    # 3. drive-50-full：50 点驾车实时批（打满端侧实时通道上限）
    add(
        "drive-50-full",
        "50 点实时批（打满端侧实时通道 ≤50 点上限；服务端宽限 ≤100）",
        CHANNEL_REALTIME,
        walk_points(rng, 50, 31.2304, 121.4737, 8, flags_at={10: 0x01, 30: 0x04}),
    )

    # 4. backfill-500：500 点补传批（打满补传上限）
    add(
        "backfill-500",
        "500 点补传批（打满补传通道 ≤500 点上限；WiFi+充电准入）",
        CHANNEL_BACKFILL,
        walk_points(rng, 500, 39.9847, 116.4663, 15),
    )

    # 5. negative-coords：南半球/西经（sint64 zigzag 负值编码）
    add(
        "negative-coords",
        "南半球/西经负坐标（sint64 zigzag 负值场景）",
        CHANNEL_REALTIME,
        walk_points(rng, 5, -34.6037, -58.3816, 20),
    )

    # 6. dateline：跨 ±180° 经度（大负 delta）
    lngs = [179.9990, 179.9997, -180.0000, -179.9993, -179.9986]  # 东经 → 跳过日界线 → 西经
    dateline = [
        {
            "tsMs": BASE_TS_MS + i * 20_000,
            "latQ": quantize(65.0 + i * 0.001),
            "lngQ": quantize(lng),
            "accuracyCm": 1500,
            "speedMps": 5.0,
            "bearingDeg": 270,
            "altitudeCm": 500,
            "source": SOURCE_GPS,
            "flags": 0,
        }
        for i, lng in enumerate(lngs)
    ]
    add("dateline", "跨 ±180° 经度（Delta 大负数 + zigzag）", CHANNEL_REALTIME, dateline)

    # 7. high-latitudes：±80° 以上（两段时间续接，保证批内 ts 升序）
    add(
        "high-latitudes",
        "高纬度 ±80° 以上（投影收敛场景；北纬 + 南纬各 4 点，时间续接）",
        CHANNEL_REALTIME,
        walk_points(rng, 4, 80.5, 15.0, 30) + walk_points(rng, 4, -82.0, 5.0, 30, start_ts_ms=BASE_TS_MS + 4 * 30 * 1000),
    )

    # 8. min-deltas：静止场景，全部 delta 为 0（同 ts 同坐标；服务端折叠相邻相同点）
    add(
        "min-deltas",
        "静止场景：全部 delta 为 0（同 ts 同坐标；服务端折叠相邻相同点，向量保留原始点）",
        CHANNEL_REALTIME,
        [
            {
                "tsMs": BASE_TS_MS,
                "latQ": quantize(31.2304),
                "lngQ": quantize(121.4737),
                "accuracyCm": 800,
                "speedMps": 0.0,
                "bearingDeg": 0,
                "altitudeCm": 4000,
                "source": SOURCE_GPS,
                "flags": 0,
            }
        ]
        * 10,
    )

    return vectors


def invalid_vectors(pb) -> list[dict]:
    """invalid 向量（期望 422 + 错误码，02 §8）。"""
    vectors = []
    rng = random.Random(43)

    def add_invalid(
        name: str,
        description: str,
        channel: int,
        points: list[dict],
        base: tuple[int, int, int],
        expect_error: str,
    ):
        req = build_request(pb, name, channel, points, *base)
        raw = req.SerializeToString()
        meta = {
            "name": name,
            "description": description,
            "header": {
                "batchId": req.header.batch_id,
                "schemaVersion": req.header.schema_version,
                "channel": req.header.channel,
            },
            "expectedError": expect_error,
            "sha256ProtobufRaw": hashlib.sha256(raw).hexdigest(),
        }
        vectors.append({"name": name, "bin": gzip.compress(raw, compresslevel=6, mtime=0), "json": meta})

    # empty-points：空批 → PROTOCOL_ERROR
    add_invalid(
        "empty-points",
        "空批（points 1..500）",
        CHANNEL_REALTIME,
        [],
        (BASE_TS_MS, quantize(39.9), quantize(116.4)),
        "PROTOCOL_ERROR",
    )

    # unsorted：批内点时间倒退（d_ts < 0）→ TS_NOT_SORTED
    pts = walk_points(rng, 5, 39.9, 116.4, 20)
    pts[3]["tsMs"] = pts[2]["tsMs"] - 60_000
    add_invalid(
        "unsorted",
        "批内点未按 ts 升序（d_ts < 0）",
        CHANNEL_REALTIME,
        pts,
        (pts[0]["tsMs"], pts[0]["latQ"], pts[0]["lngQ"]),
        "TS_NOT_SORTED",
    )

    # coord-overflow：解码后纬度越界 → INVALID_COORD
    pts2 = walk_points(rng, 3, 89.9, 10.0, 20)
    pts2[2]["latQ"] = MAX_LAT_Q + 2_000_000  # 90.2° > ±90°
    add_invalid(
        "coord-overflow",
        "解码后坐标越界（lat > ±90°）",
        CHANNEL_REALTIME,
        pts2,
        (pts2[0]["tsMs"], pts2[0]["latQ"], pts2[0]["lngQ"]),
        "INVALID_COORD",
    )
    return vectors


README = """# Golden Vectors（一致性测试向量，02 §8）

SDK（KMP）编码器 / 后端 Kotlin 解码器 / python 工具三方对拍的一致性锚。

- `cases/<name>.bin`：gzip 后的 `TraceBatchRequest` 字节（RFC 1952，各端 GZIP 字节可不同）
- `cases/<name>.json`：元信息 + 期望解码绝对值（`expectedPoints`）+ 期望 pointId
  （`expectedPointIds`，`UUIDv5(POINT_NS, "{batchId}:{idx}")`）+ 期望 pre-gzip protobuf 字节
  sha256（`sha256ProtobufRaw`，**一致性只锚定这段字节**，不比对 gzip 字节）
- `invalid/<name>.bin/.json`：非法批（`expectedError` 期望 422 错误码：
  PROTOCOL_ERROR / TS_NOT_SORTED / INVALID_COORD）

再生成（确定性，重复运行字节级幂等）：

```bash
.venv/bin/python3 scripts/gen-golden-vectors.py
```

修改协议 = 新增向量 + 旧向量保留（02 §8）；`POINT_NS` 常量改动必须重跑向量。
"""


def main() -> None:
    pb = load_pb()
    (OUT_DIR / "cases").mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "invalid").mkdir(parents=True, exist_ok=True)

    for v in case_vectors(pb) + invalid_vectors(pb):
        sub = "invalid" if "expectedError" in v["json"] else "cases"
        (OUT_DIR / sub / f"{v['name']}.bin").write_bytes(v["bin"])
        (OUT_DIR / sub / f"{v['name']}.json").write_text(
            json.dumps(v["json"], ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(f"  {sub}/{v['name']}: {len(v['bin'])}B gz, sha256={v['json']['sha256ProtobufRaw'][:16]}…")

    (OUT_DIR / "README.md").write_text(README, encoding="utf-8")
    print(f"OK → {OUT_DIR}")


if __name__ == "__main__":
    main()
