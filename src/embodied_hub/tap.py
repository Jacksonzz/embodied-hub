#!/usr/bin/env python3
"""Embodied Hub 透明 WebSocket + MsgPack 策略推理旁路分发器（`:8601 -> upstream:8600`）。

核心安全与性能保证：
1. **零改协议、零干扰上游策略服务**：
   - 纯 Python 标准库 `asyncio` 实现字节级透明 WebSocket 中继；
   - 仅在收到有效客户端 HTTP Upgrade 请求后才建立上游连接（纯 TCP 端口探活不会惊动上游服务）；
   - 双向数据块均**先原样转发再旁路解析**，任何解析失败或中控台断网均严格隔离在后台线程中，
     绝不丢弃、篡改或延迟主链路哪怕 1 个字节。
2. **自带纯 Python 轻量只读 Msgpack 解包器**：
   - 不依赖外部 `msgpack` 包，兼容 Python 3.10 ~ 3.14；
   - 完整支持 `nil / bool / int / uint / float32 / float64 / str / bin / array / map / ext`
     以及 `msgpack_numpy` 的 `__ndarray__` / `__npgeneric__`（仅放行数值 dtype，拒绝 object 反序列化）；
   - 存在 `numpy` 时自动零拷贝还原为 `np.ndarray`，无 `numpy` 时降级为 `PureNdarray` 轻量视图。
3. **原地图像与状态抄送**：
   - 自动提取 OpenPI / WLA / LeRobot 等 VLA 观测中的多路相机图像（`cam_high` / `cam_left_wrist` / `cam_right_wrist` 等）、
     任务指令、末端位姿、手爪/关节状态以及上游响应的动作块摘要与推理 RTT；
   - 通过 `embodied_hub.telemetry` 容量=1 覆盖式信箱异步抄送给中控台。
"""

from __future__ import annotations

import argparse
import asyncio
import math
import os
import signal
import struct
import sys
import threading
import time
import urllib.parse
import zlib
from dataclasses import dataclass
from typing import Any, Callable, Mapping

# 兼容 Windows / Linux UTF-8 控制台
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
if hasattr(sys.stderr, "reconfigure"):
    try:
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

try:
    from embodied_hub.telemetry import LiveTelemetryClient
except ImportError:
    from telemetry import LiveTelemetryClient  # type: ignore[no-redef]

try:
    from embodied_hub.protocol import (
        DEFAULT_HUB_PORT,
        DEFAULT_POLICY_UPSTREAM_PORT,
        DEFAULT_TAP_PORT,
        DEFAULT_WLA_UPSTREAM_PORT,
        sanitize_channel,
    )
except Exception:
    DEFAULT_HUB_PORT = 8788
    DEFAULT_TAP_PORT = 8601
    DEFAULT_POLICY_UPSTREAM_PORT = 8600
    DEFAULT_WLA_UPSTREAM_PORT = 8600

    def sanitize_channel(channel: Any, fallback: str = "head") -> str:
        raw = str(channel or "").strip()
        cleaned = "".join(c if (c.isalnum() or c in "._-") else "_" for c in raw).strip("._-")
        return (cleaned[:48] or fallback) if cleaned else fallback


try:
    import numpy as _np  # type: ignore[import-not-found]
except Exception:
    _np = None


# ---------------------------------------------------------------------------
# 纯 Python 轻量只读 Msgpack 解包器（零第三方 msgpack 依赖）
# ---------------------------------------------------------------------------


class MsgpackDecodeError(ValueError):
    """当 msgpack 字节流损坏、截断或含非法数值格式时抛出。"""


@dataclass(frozen=True)
class MsgpackExt:
    """MessagePack 扩展类型占位对象。"""

    code: int
    data: bytes


# 安全允许的 NumPy dtype 映射：dtype 字符串 -> (struct 字符, 单元素字节数)
_PURE_DTYPE_SPECS: dict[str, tuple[str, int]] = {
    "|b1": ("?", 1),
    "bool": ("?", 1),
    "|i1": ("b", 1),
    "int8": ("b", 1),
    "|u1": ("B", 1),
    "uint8": ("B", 1),
    "<i2": ("<h", 2),
    ">i2": (">h", 2),
    "int16": ("<h", 2),
    "<u2": ("<H", 2),
    ">u2": (">H", 2),
    "uint16": ("<H", 2),
    "<i4": ("<i", 4),
    ">i4": (">i", 4),
    "int32": ("<i", 4),
    "<u4": ("<I", 4),
    ">u4": (">I", 4),
    "uint32": ("<I", 4),
    "<i8": ("<q", 8),
    ">i8": (">q", 8),
    "int64": ("<q", 8),
    "<u8": ("<Q", 8),
    ">u8": (">Q", 8),
    "uint64": ("<Q", 8),
    "<f2": ("<e", 2),
    ">f2": (">e", 2),
    "float16": ("<e", 2),
    "<f4": ("<f", 4),
    ">f4": (">f", 4),
    "float32": ("<f", 4),
    "<f8": ("<d", 8),
    ">f8": (">d", 8),
    "float64": ("<d", 8),
}


@dataclass(frozen=True)
class PureNdarray:
    """无 numpy 环境下的纯 Python ndarray 只读视图。"""

    data: bytes
    dtype: str
    shape: tuple[int, ...]

    @property
    def ndim(self) -> int:
        return len(self.shape)

    @property
    def size(self) -> int:
        return math.prod(self.shape) if self.shape else 1

    def flat_values(self, limit: int | None = None) -> list[Any]:
        """将扁平二进制数据按 dtype 解为 Python 数值列表（可选截断前 limit 个）。"""
        spec = _PURE_DTYPE_SPECS.get(self.dtype)
        if spec is None:
            raise MsgpackDecodeError(f"不支持的纯 Python dtype: {self.dtype!r}")
        fmt_unit, itemsize = spec
        count = self.size if limit is None else min(self.size, max(0, int(limit)))
        if count == 0:
            return []
        endian = fmt_unit[0] if fmt_unit[0] in ("<", ">") else "="
        code = fmt_unit[-1]
        return list(struct.unpack(f"{endian}{count}{code}", self.data[: count * itemsize]))

    def tolist(self) -> Any:
        """按 shape 重塑为嵌套 Python 列表。"""
        flat = self.flat_values()
        if not self.shape:
            return flat[0] if flat else None
        return _reshape_list(flat, self.shape)


def _reshape_list(flat: list[Any], shape: tuple[int, ...]) -> Any:
    if len(shape) == 1:
        return flat
    stride = math.prod(shape[1:])
    dim = shape[0]
    if stride == 0:
        return [[] for _ in range(dim)]
    return [
        _reshape_list(flat[i * stride : (i + 1) * stride], shape[1:])
        for i in range(dim)
    ]


def _decode_numpy_hook(obj: dict[Any, Any], *, use_numpy: bool = True) -> Any:
    """安全还原 OpenPI（__ndarray__/__npgeneric__）与 PyPI msgpack-numpy（nd/type/data）字典。"""
    is_openpi_array = b"__ndarray__" in obj or "__ndarray__" in obj
    is_openpi_scalar = b"__npgeneric__" in obj or "__npgeneric__" in obj
    has_py_nd = (
        (b"nd" in obj and (b"type" in obj or "type" in obj) and (b"data" in obj or "data" in obj))
        or ("nd" in obj and ("type" in obj or b"type" in obj) and ("data" in obj or b"data" in obj))
    )

    if is_openpi_array or is_openpi_scalar:
        if is_openpi_array and is_openpi_scalar:
            raise MsgpackDecodeError("歧义的 NumPy msgpack 字典")
        is_scalar = is_openpi_scalar
        raw_dtype = obj.get(b"dtype", obj.get("dtype"))
    elif has_py_nd:
        nd_flag = obj.get(b"nd", obj.get("nd"))
        if type(nd_flag) is not bool:
            return obj
        raw_kind = obj.get(b"kind", obj.get("kind", b""))
        if raw_kind not in (b"", "", None):
            raise MsgpackDecodeError(f"拒绝不安全的 msgpack-numpy kind: {raw_kind!r}")
        is_scalar = nd_flag is False
        raw_dtype = obj.get(b"type", obj.get("type"))
    else:
        return obj

    if isinstance(raw_dtype, bytes):
        dtype_name = raw_dtype.decode("ascii", errors="strict")
    elif isinstance(raw_dtype, str):
        dtype_name = raw_dtype
    else:
        raise MsgpackDecodeError("无效的 NumPy dtype 字段")
    if not (1 <= len(dtype_name) <= 16):
        raise MsgpackDecodeError("无效的 NumPy dtype 长度")

    data = obj.get(b"data", obj.get("data"))

    # 优先使用真实 numpy（且严格限制 biuf 数值类型，杜绝 object 反序列化漏洞）
    if use_numpy and _np is not None:
        try:
            dt = _np.dtype(dtype_name)
        except TypeError as exc:
            raise MsgpackDecodeError(f"无法识别的 NumPy dtype: {dtype_name!r}") from exc
        if dt.kind not in "biuf" or dt.hasobject:
            raise MsgpackDecodeError(f"拒绝不安全的 NumPy dtype: {dt}")
        if is_scalar:
            if type(data) in (bool, int, float):
                return dt.type(data)
            if isinstance(data, (bytes, bytearray, memoryview)) and len(data) == dt.itemsize:
                return _np.frombuffer(bytes(data), dtype=dt)[0]
            raise MsgpackDecodeError("无效的 NumPy 标量值")
        shape = obj.get(b"shape", obj.get("shape"))
        if (
            not isinstance(shape, (list, tuple))
            or len(shape) > 32
            or any(type(n) is not int or n < 0 for n in shape)
            or not isinstance(data, (bytes, bytearray, memoryview))
        ):
            raise MsgpackDecodeError("无效的 NumPy shape 或 data")
        expected = math.prod(shape) * dt.itemsize
        if expected != len(data):
            raise MsgpackDecodeError(f"NumPy 缓冲区长度不匹配: 期望 {expected}, 实际 {len(data)}")
        return _np.frombuffer(bytes(data), dtype=dt).reshape(tuple(shape))

    # 纯 Python 回退路径（无需安装 numpy）
    if dtype_name not in _PURE_DTYPE_SPECS:
        raise MsgpackDecodeError(f"不支持或禁止的 dtype: {dtype_name!r}")
    fmt_unit, itemsize = _PURE_DTYPE_SPECS[dtype_name]
    if is_scalar:
        if type(data) in (bool, int, float):
            return data
        if isinstance(data, (bytes, bytearray, memoryview)) and len(data) == itemsize:
            return struct.unpack(fmt_unit, bytes(data))[0]
        raise MsgpackDecodeError("无效的 NumPy 标量值")
    shape = obj.get(b"shape", obj.get("shape"))
    if (
        not isinstance(shape, (list, tuple))
        or len(shape) > 32
        or any(type(n) is not int or n < 0 for n in shape)
        or not isinstance(data, (bytes, bytearray, memoryview))
    ):
        raise MsgpackDecodeError("无效的 ndarray shape 或 data")
    expected = math.prod(shape) * itemsize
    if expected != len(data):
        raise MsgpackDecodeError(f"ndarray 缓冲区长度不匹配: 期望 {expected}, 实际 {len(data)}")
    return PureNdarray(data=bytes(data), dtype=dtype_name, shape=tuple(shape))


class _PureMsgpackReader:
    """基于 memoryview 偏移的零拷贝纯 Python msgpack 递归解码器。"""

    __slots__ = ("_buf", "_len", "_pos", "_decode_numpy", "_use_numpy", "_max_depth")

    def __init__(
        self,
        data: bytes | bytearray | memoryview,
        *,
        decode_numpy: bool = True,
        use_numpy: bool = True,
        max_depth: int = 32,
    ) -> None:
        self._buf = memoryview(data)
        self._len = len(self._buf)
        self._pos = 0
        self._decode_numpy = decode_numpy
        self._use_numpy = use_numpy
        self._max_depth = max(4, int(max_depth))

    @property
    def pos(self) -> int:
        return self._pos

    def _read_bytes(self, n: int) -> bytes:
        end = self._pos + n
        if n < 0 or end > self._len:
            raise MsgpackDecodeError(f"msgpack 字节截断: 偏移 {self._pos}, 需要 {n}, 剩余 {self._len - self._pos}")
        out = self._buf[self._pos : end].tobytes()
        self._pos = end
        return out

    def _read_struct(self, fmt: str, size: int) -> Any:
        end = self._pos + size
        if end > self._len:
            raise MsgpackDecodeError(f"msgpack 数值截断: 偏移 {self._pos}, 需要 {size}")
        val = struct.unpack_from(fmt, self._buf, self._pos)[0]
        self._pos = end
        return val

    def read_value(self, depth: int = 0) -> Any:
        if depth > self._max_depth:
            raise MsgpackDecodeError("msgpack 嵌套深度超过安全上限")
        if self._pos >= self._len:
            raise MsgpackDecodeError("msgpack 意外到达末尾")

        b = self._buf[self._pos]
        self._pos += 1

        # positive fixint: 0x00 .. 0x7f
        if b <= 0x7F:
            return b
        # fixmap: 0x80 .. 0x8f
        if 0x80 <= b <= 0x8F:
            return self._read_map(b & 0x0F, depth)
        # fixarray: 0x90 .. 0x9f
        if 0x90 <= b <= 0x9F:
            return self._read_array(b & 0x0F, depth)
        # fixstr: 0xa0 .. 0xbf
        if 0xA0 <= b <= 0xBF:
            return self._read_bytes(b & 0x1F).decode("utf-8", errors="replace")
        # negative fixint: 0xe0 .. 0xff
        if b >= 0xE0:
            return b - 256

        if b == 0xC0:
            return None
        if b == 0xC2:
            return False
        if b == 0xC3:
            return True
        if b == 0xC4:  # bin 8
            return self._read_bytes(self._read_struct(">B", 1))
        if b == 0xC5:  # bin 16
            return self._read_bytes(self._read_struct(">H", 2))
        if b == 0xC6:  # bin 32
            return self._read_bytes(self._read_struct(">I", 4))
        if b == 0xC7:  # ext 8
            n = self._read_struct(">B", 1)
            code = self._read_struct(">b", 1)
            return MsgpackExt(code, self._read_bytes(n))
        if b == 0xC8:  # ext 16
            n = self._read_struct(">H", 2)
            code = self._read_struct(">b", 1)
            return MsgpackExt(code, self._read_bytes(n))
        if b == 0xC9:  # ext 32
            n = self._read_struct(">I", 4)
            code = self._read_struct(">b", 1)
            return MsgpackExt(code, self._read_bytes(n))
        if b == 0xCA:  # float 32
            return self._read_struct(">f", 4)
        if b == 0xCB:  # float 64
            return self._read_struct(">d", 8)
        if b == 0xCC:  # uint 8
            return self._read_struct(">B", 1)
        if b == 0xCD:  # uint 16
            return self._read_struct(">H", 2)
        if b == 0xCE:  # uint 32
            return self._read_struct(">I", 4)
        if b == 0xCF:  # uint 64
            return self._read_struct(">Q", 8)
        if b == 0xD0:  # int 8
            return self._read_struct(">b", 1)
        if b == 0xD1:  # int 16
            return self._read_struct(">h", 2)
        if b == 0xD2:  # int 32
            return self._read_struct(">i", 4)
        if b == 0xD3:  # int 64
            return self._read_struct(">q", 8)
        if b == 0xD4:  # fixext 1
            return MsgpackExt(self._read_struct(">b", 1), self._read_bytes(1))
        if b == 0xD5:  # fixext 2
            return MsgpackExt(self._read_struct(">b", 1), self._read_bytes(2))
        if b == 0xD6:  # fixext 4
            return MsgpackExt(self._read_struct(">b", 1), self._read_bytes(4))
        if b == 0xD7:  # fixext 8
            return MsgpackExt(self._read_struct(">b", 1), self._read_bytes(8))
        if b == 0xD8:  # fixext 16
            return MsgpackExt(self._read_struct(">b", 1), self._read_bytes(16))
        if b == 0xD9:  # str 8
            return self._read_bytes(self._read_struct(">B", 1)).decode("utf-8", errors="replace")
        if b == 0xDA:  # str 16
            return self._read_bytes(self._read_struct(">H", 2)).decode("utf-8", errors="replace")
        if b == 0xDB:  # str 32
            return self._read_bytes(self._read_struct(">I", 4)).decode("utf-8", errors="replace")
        if b == 0xDC:  # array 16
            return self._read_array(self._read_struct(">H", 2), depth)
        if b == 0xDD:  # array 32
            return self._read_array(self._read_struct(">I", 4), depth)
        if b == 0xDE:  # map 16
            return self._read_map(self._read_struct(">H", 2), depth)
        if b == 0xDF:  # map 32
            return self._read_map(self._read_struct(">I", 4), depth)

        raise MsgpackDecodeError(f"非法 msgpack 类型字节: 0x{b:02x}")

    def _read_array(self, length: int, depth: int) -> list[Any]:
        if length > self._len - self._pos:
            raise MsgpackDecodeError(f"msgpack array 声明长度 {length} 超出剩余字节")
        next_depth = depth + 1
        return [self.read_value(next_depth) for _ in range(length)]

    def _read_map(self, length: int, depth: int) -> Any:
        if length * 2 > self._len - self._pos:
            raise MsgpackDecodeError(f"msgpack map 声明长度 {length} 超出剩余字节")
        next_depth = depth + 1
        result: dict[Any, Any] = {}
        for _ in range(length):
            key = self.read_value(next_depth)
            val = self.read_value(next_depth)
            if isinstance(key, (list, dict)):
                key = str(key)
            result[key] = val
        if self._decode_numpy:
            return _decode_numpy_hook(result, use_numpy=self._use_numpy)
        return result


def pure_msgpack_unpack(
    data: bytes | bytearray | memoryview,
    *,
    decode_numpy: bool = True,
    use_numpy: bool = True,
    max_depth: int = 32,
) -> Any:
    """使用纯 Python 解包单个 msgpack 对象（无需第三方 msgpack 库）。"""
    reader = _PureMsgpackReader(
        data,
        decode_numpy=decode_numpy,
        use_numpy=use_numpy,
        max_depth=max_depth,
    )
    return reader.read_value(0)


def pure_msgpack_pack(obj: Any) -> bytes:
    """轻量纯 Python msgpack 编码器（支持 ndarray/dict/list/str/bytes/float/int/bool/None），

    便于离线测试与零依赖环境自检；旁路主路径仅做只读解包。
    """
    out = bytearray()
    _pack_into(obj, out)
    return bytes(out)


def _pack_into(obj: Any, out: bytearray) -> None:
    # 支持 numpy ndarray / scalar
    if _np is not None:
        if isinstance(obj, _np.ndarray):
            if obj.dtype.kind not in "biuf":
                raise ValueError(f"不支持的 ndarray dtype: {obj.dtype}")
            _pack_into(
                {
                    b"__ndarray__": True,
                    b"data": obj.tobytes(),
                    b"dtype": obj.dtype.str,
                    b"shape": list(obj.shape),
                },
                out,
            )
            return
        if isinstance(obj, _np.generic):
            if obj.dtype.kind not in "biuf":
                raise ValueError(f"不支持的 np.generic dtype: {obj.dtype}")
            _pack_into(
                {
                    b"__npgeneric__": True,
                    b"data": obj.item(),
                    b"dtype": obj.dtype.str,
                },
                out,
            )
            return
    if isinstance(obj, PureNdarray):
        _pack_into(
            {
                b"__ndarray__": True,
                b"data": obj.data,
                b"dtype": obj.dtype,
                b"shape": list(obj.shape),
            },
            out,
        )
        return

    if obj is None:
        out.append(0xC0)
    elif isinstance(obj, bool):
        out.append(0xC3 if obj else 0xC2)
    elif isinstance(obj, int):
        if 0 <= obj <= 0x7F:
            out.append(obj)
        elif -32 <= obj < 0:
            out.append(obj & 0xFF)
        elif 0 <= obj <= 0xFF:
            out.extend(struct.pack(">BB", 0xCC, obj))
        elif 0 <= obj <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xCD, obj))
        elif 0 <= obj <= 0xFFFFFFFF:
            out.extend(struct.pack(">BI", 0xCE, obj))
        elif 0 <= obj <= 0xFFFFFFFFFFFFFFFF:
            out.extend(struct.pack(">BQ", 0xCF, obj))
        elif -128 <= obj < 0:
            out.extend(struct.pack(">Bb", 0xD0, obj))
        elif -32768 <= obj < 0:
            out.extend(struct.pack(">Bh", 0xD1, obj))
        elif -2147483648 <= obj < 0:
            out.extend(struct.pack(">Bi", 0xD2, obj))
        else:
            out.extend(struct.pack(">Bq", 0xD3, obj))
    elif isinstance(obj, float):
        out.extend(struct.pack(">Bd", 0xCB, obj))
    elif isinstance(obj, str):
        raw = obj.encode("utf-8")
        n = len(raw)
        if n <= 31:
            out.append(0xA0 | n)
        elif n <= 0xFF:
            out.extend(struct.pack(">BB", 0xD9, n))
        elif n <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xDA, n))
        else:
            out.extend(struct.pack(">BI", 0xDB, n))
        out.extend(raw)
    elif isinstance(obj, (bytes, bytearray, memoryview)):
        raw = bytes(obj)
        n = len(raw)
        if n <= 0xFF:
            out.extend(struct.pack(">BB", 0xC4, n))
        elif n <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xC5, n))
        else:
            out.extend(struct.pack(">BI", 0xC6, n))
        out.extend(raw)
    elif isinstance(obj, (list, tuple)):
        n = len(obj)
        if n <= 15:
            out.append(0x90 | n)
        elif n <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xDC, n))
        else:
            out.extend(struct.pack(">BI", 0xDD, n))
        for item in obj:
            _pack_into(item, out)
    elif isinstance(obj, Mapping):
        n = len(obj)
        if n <= 15:
            out.append(0x80 | n)
        elif n <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xDE, n))
        else:
            out.extend(struct.pack(">BI", 0xDF, n))
        for k, v in obj.items():
            _pack_into(k, out)
            _pack_into(v, out)
    else:
        raise TypeError(f"pure_msgpack_pack 不支持的类型: {type(obj).__name__}")


# ---------------------------------------------------------------------------
# WLA / pi0.5 载荷图像与状态摘要提取（只读、零副作用）
# ---------------------------------------------------------------------------

_CHANNEL_ALIAS_MAP: dict[str, str] = {
    "cam_left_high": "cam_high",
    "cam_high": "cam_high",
    "head": "cam_high",
    "head_left": "cam_high",
    "top": "cam_high",
    "cam_left_wrist": "cam_left_wrist",
    "wrist_left": "cam_left_wrist",
    "left_wrist": "cam_left_wrist",
    "cam_right_wrist": "cam_right_wrist",
    "wrist_right": "cam_right_wrist",
    "right_wrist": "cam_right_wrist",
}


def _map_camera_channel(key: str) -> str:
    short = key
    for prefix in ("observation.images.", "images.", "obs.images."):
        if short.startswith(prefix):
            short = short[len(prefix) :]
            break
    alias = _CHANNEL_ALIAS_MAP.get(short.lower())
    if alias:
        return alias
    return sanitize_channel(short, fallback="cam_high")


def _extract_image_hwc(val: Any) -> Any | None:
    """若 val 是有效的 (H,W,3) 或 (3,H,W) uint8 图像，返回 (H,W,3) numpy ndarray 或 None。"""
    if _np is None:
        return None
    if not isinstance(val, _np.ndarray):
        return None
    if val.ndim != 3:
        return None
    if val.dtype != _np.uint8:
        return None
    h, w, c = val.shape
    if c in (3, 4) and h >= 16 and w >= 16:
        return val[:, :, :3]
    # 兼容 CHW (3, H, W)
    if val.shape[0] == 3 and val.shape[1] >= 16 and val.shape[2] >= 16:
        return _np.ascontiguousarray(_np.transpose(val, (1, 2, 0)))
    return None


def _numeric_summary(val: Any) -> tuple[int, list[float]] | None:
    """安全提取数组长度与前几个有限浮点值，供指标摘要展示。"""
    if _np is not None and isinstance(val, _np.ndarray):
        if val.size == 0:
            return (0, [])
        flat = val.reshape(-1)
        head = [float(x) for x in flat[:6] if math.isfinite(float(x))]
        return (int(val.size), head)
    if isinstance(val, PureNdarray):
        vals = [float(x) for x in val.flat_values(limit=6) if math.isfinite(float(x))]
        return (val.size, vals)
    if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val)):
        return (1, [float(val)])
    if isinstance(val, (list, tuple)) and val and all(isinstance(x, (int, float)) for x in val[:6]):
        return (len(val), [float(x) for x in val[:6] if math.isfinite(float(x))])
    return None


def extract_wla_telemetry(decoded: Any, direction: str = "c2s") -> dict[str, Any]:
    """从解包后的 WLA / pi0.5 msgpack 字典中提取图像帧、指标摘要、指令与握手元信息。"""
    result: dict[str, Any] = {
        "kind": "unknown",
        "images": {},
        "metrics": [],
        "instruction": None,
        "meta": None,
    }
    if not isinstance(decoded, Mapping):
        return result

    # 统一将 bytes 键映射为 str 查找，避免漏读
    norm: dict[str, Any] = {}
    for k, v in decoded.items():
        ks = k.decode("utf-8", errors="replace") if isinstance(k, bytes) else str(k)
        norm[ks] = v

    # 1. 服务端连接握手 metadata 帧
    if direction == "s2c" and (
        "data_keys" in norm
        or "model_family" in norm
        or "ckpt_path" in norm
        or "checkpoint" in norm
    ) and not any(k.startswith("action.") or k == "actions" for k in norm):
        result["kind"] = "handshake"
        data_keys = norm.get("data_keys")
        result["meta"] = {
            "model_family": str(norm.get("model_family") or "wla"),
            "action_space": str(norm.get("action_space") or "ee"),
            "data_keys_count": len(data_keys) if isinstance(data_keys, (list, tuple)) else 0,
            "ckpt_path": str(norm.get("ckpt_path") or norm.get("checkpoint") or ""),
        }
        return result

    # 2. 客户端观测请求帧（c2s）
    if direction == "c2s":
        obs_dict: Mapping[str, Any] = norm
        nested_obs = norm.get("obs")
        if isinstance(nested_obs, Mapping):
            merged: dict[str, Any] = dict(norm)
            for k, v in nested_obs.items():
                ks = k.decode("utf-8", errors="replace") if isinstance(k, bytes) else str(k)
                merged[ks] = v
            obs_dict = merged

        result["kind"] = "observation"
        instr = obs_dict.get("instruction") or obs_dict.get("prompt")
        if isinstance(instr, bytes):
            instr = instr.decode("utf-8", errors="replace")
        if isinstance(instr, str) and instr.strip():
            result["instruction"] = instr.strip()

        # 提取所有图像通道（支持平铺 observation.images.* 与嵌套 images={}）
        images: dict[str, Any] = {}
        for k, v in obs_dict.items():
            if k == "images" and isinstance(v, Mapping):
                for sub_k, sub_v in v.items():
                    sub_ks = sub_k.decode("utf-8", errors="replace") if isinstance(sub_k, bytes) else str(sub_k)
                    img = _extract_image_hwc(sub_v)
                    if img is not None:
                        images[_map_camera_channel(sub_ks)] = img
                continue
            if "image" in k.lower() or "cam" in k.lower():
                img = _extract_image_hwc(v)
                if img is not None:
                    images[_map_camera_channel(k)] = img
        result["images"] = images

        # 提取关键状态指标
        metrics: list[dict[str, Any]] = []
        for state_key, metric_key, label, unit in (
            ("observation.state.left_gripper", "obs_left_gripper", "左爪观测开合", "raw"),
            ("observation.state.right_gripper", "obs_right_gripper", "右爪观测开合", "raw"),
        ):
            if state_key in obs_dict:
                summ = _numeric_summary(obs_dict[state_key])
                if summ and summ[1]:
                    metrics.append(
                        {
                            "key": metric_key,
                            "label": label,
                            "value": round(summ[1][0], 3),
                            "unit": unit,
                            "level": "ok",
                        }
                    )

        for ee_key, prefix, label_prefix in (
            ("observation.state.left_ee_6d", "obs_left_ee", "左臂末端"),
            ("observation.state.right_ee_6d", "obs_right_ee", "右臂末端"),
        ):
            if ee_key in obs_dict:
                summ = _numeric_summary(obs_dict[ee_key])
                if summ and len(summ[1]) >= 3:
                    x, y, z = summ[1][0], summ[1][1], summ[1][2]
                    metrics.append(
                        {
                            "key": f"{prefix}_z",
                            "label": f"{label_prefix} Z",
                            "value": round(z, 3),
                            "unit": "m",
                            "level": "ok",
                        }
                    )
                    metrics.append(
                        {
                            "key": f"{prefix}_xy",
                            "label": f"{label_prefix} XY半径",
                            "value": round(math.hypot(x, y), 3),
                            "unit": "m",
                            "level": "ok",
                        }
                    )

        if "observation.state.hand_state" in obs_dict:
            summ = _numeric_summary(obs_dict["observation.state.hand_state"])
            if summ and summ[1]:
                metrics.append(
                    {
                        "key": "obs_hand_mean",
                        "label": "灵巧手状态均值",
                        "value": round(sum(summ[1]) / len(summ[1]), 3),
                        "unit": "q",
                        "level": "ok",
                    }
                )
        elif "state" in obs_dict:
            summ = _numeric_summary(obs_dict["state"])
            if summ and summ[1]:
                metrics.append(
                    {
                        "key": "obs_state_dim",
                        "label": "观测状态维度",
                        "value": summ[0],
                        "unit": "dim",
                        "level": "ok",
                    }
                )

        result["metrics"] = metrics
        return result

    # 3. 服务端动作块响应帧（s2c）
    result["kind"] = "action"
    metrics = []
    chunk_steps = 0

    for ee_act_key, m_key, label in (
        ("action.left_ee_rpy", "act_left_ee_step_mm", "左臂动作幅值"),
        ("action.right_ee_rpy", "act_right_ee_step_mm", "右臂动作幅值"),
    ):
        val = norm.get(ee_act_key)
        if _np is not None and isinstance(val, _np.ndarray) and val.size >= 6:
            arr = val
            while arr.ndim > 2 and arr.shape[0] == 1:
                arr = arr[0]
            if arr.ndim == 2 and arr.shape[0] >= 1 and arr.shape[1] >= 3:
                chunk_steps = max(chunk_steps, int(arr.shape[0]))
                delta = arr[-1, :3] - arr[0, :3]
                disp_mm = float(_np.linalg.norm(delta) * 1000.0)
                if math.isfinite(disp_mm):
                    metrics.append(
                        {
                            "key": m_key,
                            "label": label,
                            "value": round(disp_mm, 1),
                            "unit": "mm",
                            "level": "ok" if disp_mm < 250.0 else "warn",
                        }
                    )

    for grip_act_key, m_key, label in (
        ("action.left_gripper", "act_left_gripper", "左爪预测指令"),
        ("action.right_gripper", "act_right_gripper", "右爪预测指令"),
    ):
        val = norm.get(grip_act_key)
        summ = _numeric_summary(val)
        if summ and summ[1]:
            chunk_steps = max(chunk_steps, summ[0])
            metrics.append(
                {
                    "key": m_key,
                    "label": label,
                    "value": round(summ[1][0], 3),
                    "unit": "cmd",
                    "level": "ok",
                }
            )

    if "actions" in norm or "action.joint_pos" in norm:
        raw_act = norm.get("actions") if "actions" in norm else norm.get("action.joint_pos")
        if _np is not None and isinstance(raw_act, _np.ndarray) and raw_act.size > 0:
            arr = raw_act
            while arr.ndim > 2 and arr.shape[0] == 1:
                arr = arr[0]
            if arr.ndim == 2:
                chunk_steps = max(chunk_steps, int(arr.shape[0]))
                metrics.append(
                    {
                        "key": "act_joint_dim",
                        "label": "动作空间维度",
                        "value": int(arr.shape[1]),
                        "unit": "dim",
                        "level": "ok",
                    }
                )

    if chunk_steps > 0:
        metrics.insert(
            0,
            {
                "key": "wla_chunk_steps",
                "label": "推理动作块步数",
                "value": chunk_steps,
                "unit": "steps",
                "level": "ok",
            },
        )
    result["metrics"] = metrics
    return result


# ---------------------------------------------------------------------------
# 增量式 RFC 6455 WebSocket 旁路帧解析器（只读、零修改、失败隔离）
# ---------------------------------------------------------------------------


def _unmask_bytes(payload: bytes, mask_key: bytes) -> bytes:
    """使用纯 Python C-level 大整数按位异或高速解掩码（600 KB 仅需 < 1 ms）。"""
    n = len(payload)
    if n == 0:
        return b""
    full_mask = (mask_key * ((n // 4) + 1))[:n]
    return (
        int.from_bytes(payload, "little") ^ int.from_bytes(full_mask, "little")
    ).to_bytes(n, "little")


class _WsFrameTapParser:
    """被动消费原始 TCP 字节流，重组完整 WebSocket 二进制消息并触发回调。"""

    def __init__(
        self,
        direction: str,
        on_binary_message: Callable[[str, bytes], None],
        *,
        max_message_bytes: int = 32 * 1024 * 1024,
    ) -> None:
        self._direction = direction
        self._on_binary = on_binary_message
        self._max_message_bytes = max(65536, int(max_message_bytes))
        self._buf = bytearray()
        self._frag_opcode: int | None = None
        self._frag_rsv1: int = 0
        self._frag_buf = bytearray()
        self._frag_skip = False
        self._disabled = False

    def feed(self, chunk: bytes) -> None:
        if self._disabled or not chunk:
            return
        self._buf.extend(chunk)
        while True:
            buf_len = len(self._buf)
            if buf_len < 2:
                return
            b0 = self._buf[0]
            b1 = self._buf[1]
            fin = (b0 >> 7) & 1
            rsv1 = (b0 >> 6) & 1
            opcode = b0 & 0x0F
            masked = (b1 >> 7) & 1
            length = b1 & 0x7F
            pos = 2

            if length == 126:
                if buf_len < 4:
                    return
                length = struct.unpack_from(">H", self._buf, 2)[0]
                pos = 4
            elif length == 127:
                if buf_len < 10:
                    return
                length = struct.unpack_from(">Q", self._buf, 2)[0]
                pos = 10

            mask_key = b""
            if masked:
                if buf_len < pos + 4:
                    return
                mask_key = bytes(self._buf[pos : pos + 4])
                pos += 4

            if length > self._max_message_bytes:
                # 异常超大帧直接放弃后续旁路解析，绝不影响主转发
                self._disabled = True
                self._buf.clear()
                self._frag_buf.clear()
                return

            if buf_len < pos + length:
                return

            raw_payload = bytes(self._buf[pos : pos + length])
            del self._buf[: pos + length]

            # 控制帧（Close=8, Ping=9, Pong=10）可穿插在分片中，忽略即可
            if opcode >= 0x8:
                continue

            if masked and raw_payload:
                payload = _unmask_bytes(raw_payload, mask_key)
            else:
                payload = raw_payload

            if opcode in (1, 2):
                self._frag_opcode = opcode
                self._frag_rsv1 = rsv1
                self._frag_buf.clear()
                self._frag_skip = opcode != 2
                if not self._frag_skip:
                    self._frag_buf.extend(payload)
            elif opcode == 0:
                if self._frag_opcode is None:
                    continue
                if not self._frag_skip:
                    if len(self._frag_buf) + len(payload) > self._max_message_bytes:
                        self._frag_skip = True
                        self._frag_buf.clear()
                    else:
                        self._frag_buf.extend(payload)
            else:
                continue

            if fin:
                if self._frag_opcode == 2 and not self._frag_skip and self._frag_buf:
                    msg_bytes = bytes(self._frag_buf)
                    if self._frag_rsv1:
                        try:
                            dec = zlib.decompressobj(-zlib.MAX_WBITS)
                            msg_bytes = dec.decompress(msg_bytes + b"\x00\x00\xff\xff")
                        except Exception:
                            msg_bytes = b""
                    if msg_bytes:
                        try:
                            self._on_binary(self._direction, msg_bytes)
                        except Exception:
                            pass
                self._frag_opcode = None
                self._frag_rsv1 = 0
                self._frag_skip = False
                self._frag_buf.clear()


# ---------------------------------------------------------------------------
# 后台解包与中控台抄送工作器（容量=1 覆盖式，与 asyncio 转发线程彻底解耦）
# ---------------------------------------------------------------------------


class _TapInspector:
    """将旁路捕获的 msgpack 二进制帧在低优先级后台线程中解包并抄送给 :8788。"""

    def __init__(
        self,
        telemetry: LiveTelemetryClient | None,
        *,
        jpeg_quality: int = 78,
        max_fps: float = 10.0,
        images_are_bgr: bool = False,
        session_id: str | None = None,
    ) -> None:
        self._telemetry = telemetry
        self._jpeg_quality = int(jpeg_quality)
        self._min_frame_interval = (1.0 / float(max_fps)) if max_fps and max_fps > 0 else 0.0
        self._images_are_bgr = bool(images_are_bgr)
        self._session_id = session_id

        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()

        # 容量=1 覆盖式信箱：c2s 与 s2c 各保留最新一包
        self._pending: dict[str, tuple[float, bytes]] = {}
        self._session_started = False
        self._last_instruction = ""
        self._last_req_ts = 0.0
        self._last_frame_push_ts = 0.0
        self._req_count = 0
        self._resp_count = 0
        self._decode_errors = 0

        self._thread: threading.Thread | None = None
        if self._telemetry is not None and self._telemetry.enabled:
            self._thread = threading.Thread(
                target=self._run,
                name="WlaTapInspector",
                daemon=True,
            )
            self._thread.start()

    def submit(self, direction: str, payload: bytes) -> None:
        """在 asyncio 事件循环中被调用：仅微秒级覆盖写入信箱，绝不阻塞、绝不抛异常。"""
        try:
            if self._telemetry is None or not self._telemetry.enabled or self._stop.is_set():
                return
            now_m = time.monotonic()
            with self._lock:
                self._pending[direction] = (now_m, payload)
            self._wake.set()
        except Exception:
            pass

    def notify_connection(self, peer: str, upstream: str) -> None:
        try:
            if self._telemetry is None or not self._telemetry.enabled:
                return
            self._ensure_session()
            self._telemetry.push_step("connect", "done", detail=f"客户端 {peer} 已接入 -> {upstream}")
            self._telemetry.push_event(
                "WLA 旁路会话建立",
                level="info",
                reason=f"{peer} 通过 :8601 透明旁路连接至 {upstream}",
                step_id="connect",
            )
        except Exception:
            pass

    def notify_upstream_error(self, upstream: str, err: str) -> None:
        try:
            if self._telemetry is None or not self._telemetry.enabled:
                return
            self._ensure_session()
            self._telemetry.push_event(
                "策略上游连接失败",
                level="warn",
                reason=f"无法连接上游 {upstream}: {err}",
                hint="请确认上游策略推理 WebSocket 服务正在运行（本旁路绝不会主动干扰或重启上游服务）",
                step_id="connect",
            )
        except Exception:
            pass

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "req_inspected": self._req_count,
                "resp_inspected": self._resp_count,
                "decode_errors": self._decode_errors,
            }

    def close(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=0.5)

    def _ensure_session(self, task_name: str = "WLA :8601 实时推理旁路监测", meta: dict[str, Any] | None = None) -> None:
        if self._telemetry is None or not self._telemetry.enabled:
            return
        if not self._session_started or meta:
            self._session_started = True
            self._telemetry.start_session(
                task_name,
                source="wla_monitor_tap",
                session_id=self._session_id,
                steps=[
                    {"id": "connect", "label": "客户端接入旁路", "status": "done"},
                    {"id": "handshake", "label": "WLA 握手元数据", "status": "running"},
                    {"id": "inference", "label": "实时观测与动作推流", "status": "pending"},
                ],
                meta=meta or {"mode": "transparent_ws_tap"},
            )

    def _run(self) -> None:
        while not self._stop.is_set():
            work: list[tuple[str, float, bytes]] = []
            with self._lock:
                for direction in ("c2s", "s2c"):
                    item = self._pending.pop(direction, None)
                    if item is not None:
                        work.append((direction, item[0], item[1]))
            if not work:
                self._wake.wait(timeout=0.25)
                self._wake.clear()
                continue
            for direction, ts_m, raw in work:
                try:
                    self._inspect_one(direction, ts_m, raw)
                except Exception:
                    with self._lock:
                        self._decode_errors += 1

    def _inspect_one(self, direction: str, ts_m: float, raw: bytes) -> None:
        if self._telemetry is None:
            return
        decoded = pure_msgpack_unpack(raw, decode_numpy=True)
        extracted = extract_wla_telemetry(decoded, direction=direction)
        kind = extracted["kind"]

        if kind == "handshake":
            meta = extracted.get("meta") or {}
            fam = meta.get("model_family", "wla")
            self._ensure_session(task_name=f"WLA 旁路监测 ({fam})", meta=meta)
            self._telemetry.push_step(
                "handshake",
                "done",
                detail=f"model={fam} space={meta.get('action_space')} keys={meta.get('data_keys_count')}",
            )
            self._telemetry.push_step("inference", "running", detail="等待实时观测帧")
            return

        if kind == "observation":
            self._ensure_session()
            with self._lock:
                self._req_count += 1
                req_n = self._req_count
            self._last_req_ts = ts_m

            instr = extracted.get("instruction")
            if instr and instr != self._last_instruction:
                self._last_instruction = instr
                self._telemetry.push_event(
                    f"WLA 任务指令: {instr}",
                    level="info",
                    step_id="inference",
                )

            # 节流推送图像帧到中控台，避免高频推理挤占带宽
            images: dict[str, Any] = extracted.get("images") or {}
            if images and (self._min_frame_interval <= 0 or (ts_m - self._last_frame_push_ts) >= self._min_frame_interval):
                self._last_frame_push_ts = ts_m
                fps_est = (1.0 / self._min_frame_interval) if self._min_frame_interval > 0 else None
                for ch_name, img_arr in images.items():
                    self._telemetry.push_frame(
                        img_arr,
                        channel=ch_name,
                        quality=self._jpeg_quality,
                        fps=fps_est,
                        is_bgr=self._images_are_bgr,
                    )

            metrics = list(extracted.get("metrics") or [])
            metrics.append(
                {
                    "key": "wla_req_count",
                    "label": "旁路观测包数",
                    "value": req_n,
                    "unit": "pkt",
                    "level": "ok",
                }
            )
            self._telemetry.push_metric(metrics)
            if req_n == 1:
                self._telemetry.push_step("inference", "running", detail="正在实时抄送观测与动作流")
            return

        if kind == "action":
            self._ensure_session()
            with self._lock:
                self._resp_count += 1
                resp_n = self._resp_count
            metrics = list(extracted.get("metrics") or [])
            if self._last_req_ts > 0:
                rtt_ms = max(0.0, (ts_m - self._last_req_ts) * 1000.0)
                metrics.insert(
                    0,
                    {
                        "key": "wla_rtt_ms",
                        "label": "WLA 推理延迟",
                        "value": round(rtt_ms, 1),
                        "unit": "ms",
                        "expect": "< 250 ms",
                        "level": "ok" if rtt_ms < 250.0 else ("warn" if rtt_ms < 500.0 else "error"),
                    },
                )
            metrics.append(
                {
                    "key": "wla_resp_count",
                    "label": "旁路动作包数",
                    "value": resp_n,
                    "unit": "pkt",
                    "level": "ok",
                }
            )
            self._telemetry.push_metric(metrics)


# ---------------------------------------------------------------------------
# 透明 WebSocket TCP/HTTP-Upgrade 代理服务端
# ---------------------------------------------------------------------------


def _parse_upstream_url(url: str) -> tuple[str, int, str]:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("ws", "http", "tcp", ""):
        raise ValueError(f"仅支持明文本地 ws:// 上游，收到: {url!r}")
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or DEFAULT_WLA_UPSTREAM_PORT
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    return host, int(port), path


def _rewrite_upgrade_headers(raw_head: bytes, *, strip_extensions: bool = True) -> bytes:
    """按需剥离可选的 Sec-WebSocket-Extensions（避免压缩导致旁路不可读），其余原样透传。"""
    if not strip_extensions:
        return raw_head
    lines = raw_head.split(b"\r\n")
    kept = [lines[0]]
    for line in lines[1:]:
        if line.lower().startswith(b"sec-websocket-extensions:"):
            continue
        kept.append(line)
    return b"\r\n".join(kept)


async def _read_http_head(
    reader: asyncio.StreamReader,
    *,
    timeout: float = 10.0,
    max_bytes: int = 65536,
) -> tuple[bytes, bytes]:
    """读取 HTTP 握手头（至 \\r\\n\\r\\n），并完整保留紧随其后的首包粘包字节。"""
    buf = bytearray()
    while True:
        idx = buf.find(b"\r\n\r\n")
        if idx != -1:
            end = idx + 4
            return bytes(buf[:end]), bytes(buf[end:])
        if len(buf) >= max_bytes:
            raise ValueError("HTTP 握手头超出大小限制")
        chunk = await asyncio.wait_for(reader.read(4096), timeout=timeout)
        if not chunk:
            return bytes(buf), b""
        buf.extend(chunk)


class WlaMonitorTap:
    """`listen_host:listen_port` -> `upstream_url` 透明 WebSocket 旁路分发器。"""

    def __init__(
        self,
        *,
        listen_host: str = "0.0.0.0",
        listen_port: int = DEFAULT_TAP_PORT,
        upstream_url: str = f"ws://127.0.0.1:{DEFAULT_WLA_UPSTREAM_PORT}",
        monitor_url: str | None = f"http://127.0.0.1:{DEFAULT_HUB_PORT}",
        ingest_token: str | None = None,
        jpeg_quality: int = 78,
        max_fps: float = 10.0,
        images_are_bgr: bool = False,
        strip_extensions: bool = True,
        session_id: str | None = None,
        telemetry_timeout: float = 0.25,
    ) -> None:
        self.listen_host = str(listen_host)
        self.listen_port = int(listen_port)
        self.upstream_url = str(upstream_url)
        self.upstream_host, self.upstream_port, _ = _parse_upstream_url(self.upstream_url)
        self.strip_extensions = bool(strip_extensions)

        self.telemetry: LiveTelemetryClient | None = None
        if monitor_url:
            self.telemetry = LiveTelemetryClient(
                monitor_url,
                source="wla_monitor_tap",
                session_id=session_id,
                ingest_token=ingest_token,
                timeout=telemetry_timeout,
            )

        self.inspector = _TapInspector(
            self.telemetry,
            jpeg_quality=jpeg_quality,
            max_fps=max_fps,
            images_are_bgr=images_are_bgr,
            session_id=session_id,
        )

        self._server: asyncio.AbstractServer | None = None
        self._active_tasks: set[asyncio.Task[Any]] = set()
        self.bytes_c2s = 0
        self.bytes_s2c = 0
        self.connections_total = 0

    @property
    def bound_port(self) -> int:
        if self._server and self._server.sockets:
            return int(self._server.sockets[0].getsockname()[1])
        return self.listen_port

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client,
            host=self.listen_host,
            port=self.listen_port,
        )

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
            self._server = None

        for task in list(self._active_tasks):
            task.cancel()
        if self._active_tasks:
            await asyncio.gather(*list(self._active_tasks), return_exceptions=True)
        self._active_tasks.clear()

        self.inspector.close()
        if self.telemetry is not None:
            self.telemetry.close()

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def _handle_client(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        peer = client_writer.get_extra_info("peername")
        peer_str = f"{peer[0]}:{peer[1]}" if isinstance(peer, tuple) and len(peer) >= 2 else str(peer)
        upstream_writer: asyncio.StreamWriter | None = None
        try:
            # 1. 先读客户端 HTTP Upgrade 握手头（空连接探活直接退出，绝不触碰 :8600）
            try:
                req_head, req_extra = await _read_http_head(client_reader, timeout=10.0)
            except (asyncio.TimeoutError, ConnectionError, ValueError):
                return
            if not req_head:
                return

            self.connections_total += 1
            fwd_req_head = _rewrite_upgrade_headers(req_head, strip_extensions=self.strip_extensions)

            # 2. 建立到上游 WLA (:8600) 的 TCP 连接
            try:
                upstream_reader, upstream_writer = await asyncio.wait_for(
                    asyncio.open_connection(self.upstream_host, self.upstream_port),
                    timeout=5.0,
                )
            except Exception as exc:
                self.inspector.notify_upstream_error(self.upstream_url, str(exc))
                try:
                    client_writer.write(
                        b"HTTP/1.1 502 Bad Gateway\r\n"
                        b"Content-Length: 0\r\n"
                        b"Connection: close\r\n\r\n"
                    )
                    await client_writer.drain()
                except Exception:
                    pass
                return

            # 3. 透传客户端握手请求 + 任何已到达的粘包字节
            upstream_writer.write(fwd_req_head)
            if req_extra:
                upstream_writer.write(req_extra)
            await upstream_writer.drain()

            # 4. 读取并原样透传上游 101 Switching Protocols 响应 + 粘包首帧（如 WLA metadata）
            try:
                resp_head, resp_extra = await _read_http_head(upstream_reader, timeout=10.0)
            except (asyncio.TimeoutError, ConnectionError, ValueError):
                return
            if not resp_head:
                return

            client_writer.write(resp_head)
            if resp_extra:
                client_writer.write(resp_extra)
                self.bytes_s2c += len(resp_extra)
            await client_writer.drain()

            # 非 101 升级响应（例如普通 HTTP 404/426）：透传完即结束
            first_line = resp_head.split(b"\r\n", 1)[0]
            if b" 101 " not in first_line:
                return

            self.inspector.notify_connection(peer_str, self.upstream_url)

            # 5. 初始化只读旁路帧解析器（粘包字节立即送入旁路）
            c2s_parser = _WsFrameTapParser("c2s", self.inspector.submit)
            s2c_parser = _WsFrameTapParser("s2c", self.inspector.submit)
            if req_extra:
                self.bytes_c2s += len(req_extra)
                try:
                    c2s_parser.feed(req_extra)
                except Exception:
                    pass
            if resp_extra:
                try:
                    s2c_parser.feed(resp_extra)
                except Exception:
                    pass

            # 6. 双向原样毫秒级转发
            t_c2s = asyncio.create_task(
                self._pump(client_reader, upstream_writer, "c2s", c2s_parser)
            )
            t_s2c = asyncio.create_task(
                self._pump(upstream_reader, client_writer, "s2c", s2c_parser)
            )
            self._active_tasks.add(t_c2s)
            self._active_tasks.add(t_s2c)
            try:
                done, pending = await asyncio.wait(
                    {t_c2s, t_s2c}, return_when=asyncio.FIRST_COMPLETED
                )
                # 给对端留出极短窗口排空尾帧（如 WebSocket Close 帧）
                if pending:
                    _, still_pending = await asyncio.wait(pending, timeout=0.35)
                    for p in still_pending:
                        p.cancel()
                    if still_pending:
                        await asyncio.gather(*still_pending, return_exceptions=True)
                for d in done:
                    d.exception() if not d.cancelled() else None
            finally:
                self._active_tasks.discard(t_c2s)
                self._active_tasks.discard(t_s2c)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        finally:
            for w in (client_writer, upstream_writer):
                if w is not None:
                    try:
                        w.close()
                        await asyncio.wait_for(w.wait_closed(), timeout=0.5)
                    except Exception:
                        pass

    async def _pump(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        direction: str,
        parser: _WsFrameTapParser,
    ) -> None:
        """零修改双向字节泵：先写目标 socket，再将只读副本送入旁路解析。"""
        try:
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    break
                # 主转发链路第一优先级
                writer.write(chunk)
                await writer.drain()
                if direction == "c2s":
                    self.bytes_c2s += len(chunk)
                else:
                    self.bytes_s2c += len(chunk)
                # 旁路观测完全隔离异常
                try:
                    parser.feed(chunk)
                except Exception:
                    pass
        except (ConnectionError, asyncio.CancelledError, OSError):
            pass
        finally:
            try:
                if writer.can_write_eof():
                    writer.write_eof()
            except Exception:
                pass


PolicyMonitorTap = WlaMonitorTap


# ---------------------------------------------------------------------------
# CLI 入口
# ---------------------------------------------------------------------------


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Embodied Hub 透明 WebSocket + MsgPack 策略旁路分发器（零干扰上游）"
    )
    p.add_argument("--listen-host", default="0.0.0.0", help="旁路监听地址（默认 0.0.0.0）")
    p.add_argument("--listen-port", type=int, default=DEFAULT_TAP_PORT, help=f"旁路监听端口（默认 {DEFAULT_TAP_PORT}）")
    p.add_argument(
        "--upstream-url",
        default=f"ws://127.0.0.1:{DEFAULT_POLICY_UPSTREAM_PORT}",
        help=f"上游策略推理 WebSocket 地址（默认 ws://127.0.0.1:{DEFAULT_POLICY_UPSTREAM_PORT}）",
    )
    p.add_argument(
        "--monitor-url",
        default=f"http://127.0.0.1:{DEFAULT_HUB_PORT}",
        help=f"Embodied Hub 中控台地址（默认 http://127.0.0.1:{DEFAULT_HUB_PORT}，留空关闭抄送）",
    )
    p.add_argument(
        "--ingest-token",
        default=os.environ.get("HUB_INGEST_TOKEN", ""),
        help="可选推流鉴权令牌（默认读取环境变量 HUB_INGEST_TOKEN）",
    )
    p.add_argument("--jpeg-quality", type=int, default=78, help="旁路抄送 JPEG 质量（默认 78）")
    p.add_argument("--max-fps", type=float, default=10.0, help="旁路图像抄送帧率上限（默认 10 fps）")
    p.add_argument("--bgr", action="store_true", help="将上游观测图像按 BGR 顺序编码（默认按 RGB）")
    p.add_argument(
        "--allow-compression",
        action="store_true",
        help="保留 Sec-WebSocket-Extensions 压缩协商头（默认禁用压缩以便旁路零开销解包）",
    )
    p.add_argument("--session-id", default="", help="可选固定中控台 session_id")
    return p


async def _run_cli(args: argparse.Namespace) -> int:
    tap = WlaMonitorTap(
        listen_host=args.listen_host,
        listen_port=args.listen_port,
        upstream_url=args.upstream_url,
        monitor_url=args.monitor_url or None,
        ingest_token=args.ingest_token or None,
        jpeg_quality=args.jpeg_quality,
        max_fps=args.max_fps,
        images_are_bgr=bool(args.bgr),
        strip_extensions=not bool(args.allow_compression),
        session_id=args.session_id or None,
    )
    await tap.start()
    print(
        f"[embodied-hub tap] 已启动透明旁路 ws://{args.listen_host}:{tap.bound_port} "
        f"-> {args.upstream_url} | 抄送目标: {args.monitor_url or '已关闭'}",
        flush=True,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except (NotImplementedError, RuntimeError):
                pass

    try:
        await stop_event.wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        print("[embodied-hub tap] 正在安全停止旁路服务...", flush=True)
        await tap.stop()
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        return asyncio.run(_run_cli(args))
    except KeyboardInterrupt:
        return 0


__all__ = [
    "MsgpackDecodeError",
    "MsgpackExt",
    "PureNdarray",
    "pure_msgpack_unpack",
    "pure_msgpack_pack",
    "extract_wla_telemetry",
    "WlaMonitorTap",
]

if __name__ == "__main__":
    raise SystemExit(main())
