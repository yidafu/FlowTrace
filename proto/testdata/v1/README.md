# Golden Vectors（一致性测试向量，02 §8）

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
