#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
HDWing pieces-hash 辅种脚本

功能：
1. 扫描指定文件夹下的 .torrent 文件；
2. 按 NexusPHP 通用口径计算 pieces_hash = SHA1(info['pieces'])；
3. 先按 pieces_hash 去重：不同站点/不同文件名但同一资源的种子只请求一次；
   CSV 报告中的 source_count / source_names 会记录被合并的来源数量与名称；
4. 批量调用 HDWing pieces-hash API 查询匹配；
5. 对命中的种子下载到输出目录，并再次校验 pieces_hash，防止错下；
6. pieces-hash 查询与种子下载使用两条完全独立的自适应限速队列。

限速设计：
- 查询队列：默认 0.5 req/s，min 0.1 / max 4，恢复很慢；遇到 429/限速文案会乘性降速并按 Retry-After 暂停；
- HTTP 429 走独立重试通道：默认额外重试 8 次，退避 15s 起步、最长 300s；
- 下载队列：默认 1 req/s，min 0.1 / max 4，降速更激进、恢复更慢，避免触发站内下载限速；
- 两者各自维护令牌桶、并发数、退避与统计，互不影响。
- 可用 --resume-report 从上次 CSV 续跑：跳过已成功/已确认无匹配的 hash，只重试失败项。
- 站内下载另加滑动窗口配额（默认 20 次/60 秒）；下载出错等待 30s，连续 5 次出错即取消后续下载，
  所有未自动下载的链接写入 <output-dir>/manual_downloads.txt 供手动下载。
- 注意：接口实际响应结构与论坛示例不同。示例写 `data.DATA`，实测为 `data: {pieces_hash: {...}}`。
  脚本已兼容两者；早期版本只读 `data.DATA`，会把命中误判为 no_match。

用法：
    export HDWING_PASSKEY='你的passkey'
    python hdwing_crossseed.py -i /path/to/torrents -o /path/to/output

只查询不下载：
    python hdwing_crossseed.py -i /path/to/torrents -o /path/to/output --dry-run

如站点不支持批量查询，可把 --batch-size 设为 1：
    python hdwing_crossseed.py -i /path/to/torrents -o /path/to/output --batch-size 1

429 较多时只重试失败项（不重复查询已成功/已确认无匹配的种子）：
    python hdwing_crossseed.py -i /path/to/torrents -o /path/to/output \
        --resume-report /path/to/output/hdwing_report.csv

诊断 pieces_hash 口径是否正确：
    # 只打印候选 hash，不联网
    python hdwing_crossseed.py --show-hash /path/to/one.torrent
    # 逐个候选 hash 查询 API，看哪一种命中（建议用 HDWing 站内下载的种子测试）
    python hdwing_crossseed.py --probe /path/to/hdwing.torrent

注意：请自行控制调用频率，遵守站点规则。脚本不会打印 passkey。
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import itertools
import json
import logging
import os
import queue
import random
import re
import socket
import sys
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib import error, parse, request

API_URL = "https://api.hdwing.org/v1/comp/pieces-hash"
USER_AGENT = "hdwing-crossseed/1.0"

_RATE_WORDS = (
    "rate limit",
    "too many request",
    "请求过快",
    "操作过于频繁",
    "访问过于频繁",
    "频率限制",
    "限速",
    "429",
)

log = logging.getLogger("hdwing-crossseed")


# ---------------------------------------------------------------------------
# 轻量 bencode 实现：只依赖标准库
# ---------------------------------------------------------------------------

class BencodeError(ValueError):
    pass


def bencode(value: Any) -> bytes:
    if isinstance(value, bool):
        raise BencodeError("bool 不能 bencode")
    if isinstance(value, int):
        return b"i%de" % value
    if isinstance(value, bytes):
        return str(len(value)).encode("ascii") + b":" + value
    if isinstance(value, str):
        return bencode(value.encode("utf-8"))
    if isinstance(value, (list, tuple)):
        return b"l" + b"".join(bencode(v) for v in value) + b"e"
    if isinstance(value, dict):
        items = []
        for k, v in value.items():
            kb = k if isinstance(k, bytes) else str(k).encode("utf-8")
            items.append((kb, v))
        items.sort(key=lambda kv: kv[0])
        return b"d" + b"".join(bencode(k) + bencode(v) for k, v in items) + b"e"
    raise BencodeError(f"不支持的 bencode 类型: {type(value)!r}")


def bdecode(data: bytes, idx: int = 0) -> Tuple[Any, int]:
    if idx >= len(data):
        raise BencodeError("数据提前结束")
    c = data[idx:idx + 1]
    try:
        if c == b"i":
            end = data.index(b"e", idx + 1)
            return int(data[idx + 1:end]), end + 1
        if c == b"l":
            idx += 1
            out: List[Any] = []
            while idx < len(data) and data[idx:idx + 1] != b"e":
                v, idx = bdecode(data, idx)
                out.append(v)
            if idx >= len(data):
                raise BencodeError("list 缺少结尾 e")
            return out, idx + 1
        if c == b"d":
            idx += 1
            out_d: Dict[bytes, Any] = {}
            while idx < len(data) and data[idx:idx + 1] != b"e":
                k, idx = bdecode(data, idx)
                if not isinstance(k, bytes):
                    raise BencodeError("字典 key 不是 bytes")
                v, idx = bdecode(data, idx)
                out_d[k] = v
            if idx >= len(data):
                raise BencodeError("dict 缺少结尾 e")
            return out_d, idx + 1
        if c.isdigit():
            colon = data.index(b":", idx)
            length = int(data[idx:colon])
            start = colon + 1
            end = start + length
            if end > len(data):
                raise BencodeError("字符串长度越界")
            return data[start:end], end
    except (ValueError, IndexError) as exc:
        raise BencodeError(str(exc)) from exc
    raise BencodeError(f"未知 bencode 前缀: {c!r} at {idx}")


def sha1_hex(data: bytes) -> str:
    return hashlib.sha1(data).hexdigest()


def torrent_identities(data: bytes) -> Dict[str, str]:
    torrent, consumed = bdecode(data)
    if not isinstance(torrent, dict):
        raise BencodeError("种子顶层不是字典")
    info = torrent.get(b"info")
    if not isinstance(info, dict):
        raise BencodeError("缺少 info 字典")
    pieces = info.get(b"pieces")
    if not isinstance(pieces, bytes) or len(pieces) < 20 or len(pieces) % 20 != 0:
        raise BencodeError("info.pieces 不是有效的 20 字节倍数")

    name = info.get(b"name")
    if isinstance(name, bytes):
        name_s = name.decode("utf-8", errors="replace")
    elif isinstance(name, str):
        name_s = name
    else:
        name_s = ""

    return {
        "pieces_hash": sha1_hex(pieces),  # NexusPHP 通用口径
        "info_hash": sha1_hex(bencode(info)),
        "torrent_name": name_s,
        "torrent_bytes": str(consumed),
    }


def candidate_hashes(data: bytes) -> Dict[str, str]:
    """诊断用：列出常见的 pieces_hash 口径，便于确认站点到底认哪一种。"""
    ident = torrent_identities(data)
    torrent, _ = bdecode(data)
    info = torrent[b"info"]
    pieces = info[b"pieces"]
    name = info.get(b"name") if isinstance(info.get(b"name"), bytes) else b""

    return {
        "sha1_pieces(标准/当前)": sha1_hex(pieces),
        "sha1_pieces_UPPER": sha1_hex(pieces).upper(),
        "sha1_hextext": hashlib.sha1(pieces.hex().encode("ascii")).hexdigest(),
        "sha1_bencoded_pieces": hashlib.sha1(bencode(pieces)).hexdigest(),
        "md5_pieces": hashlib.md5(pieces).hexdigest(),
        "info_hash": ident["info_hash"],
        "sha1_infohash_hex": hashlib.sha1(ident["info_hash"].encode("ascii")).hexdigest(),
        "sha1_whole_torrent": hashlib.sha1(data).hexdigest(),
        "sha1_name_plus_pieces": hashlib.sha1(name + pieces).hexdigest(),
    }


# ---------------------------------------------------------------------------
# 自适应限速器：令牌桶 + AIMD 动态调整
# ---------------------------------------------------------------------------

class AdaptiveLimiter:
    """线程安全的自适应令牌桶。

    kind:
      - ok      : 正常，按 increase_interval 缓慢加性提速
      - slow    : 响应慢，轻度降速
      - error   : 5xx/网络错误，乘性降速
      - limited : 429/站点限速文案，乘性降速 + 可选惩罚暂停
    """

    def __init__(
        self,
        name: str,
        initial_rate: float,
        min_rate: float,
        max_rate: float,
        *,
        increase: float,
        increase_interval: float,
        decrease: float,
        slow_threshold: float,
        penalty: float,
    ) -> None:
        self.name = name
        self.rate = max(min_rate, min(max_rate, initial_rate))
        self.min_rate = min_rate
        self.max_rate = max_rate
        self.increase = increase
        self.increase_interval = increase_interval
        self.decrease = decrease
        self.slow_threshold = slow_threshold
        self.penalty = penalty

        self._cond = threading.Condition()
        self._next_time = time.monotonic()
        self._last_increase = time.monotonic()
        self.counts: Counter = Counter()

    def acquire(self) -> None:
        with self._cond:
            while True:
                now = time.monotonic()
                if now >= self._next_time:
                    interval = 1.0 / self.rate
                    self._next_time = max(self._next_time, now) + interval
                    return
                self._cond.wait(max(0.0, self._next_time - now))

    def report(
        self,
        kind: str,
        *,
        latency: Optional[float] = None,
        retry_after: Optional[float] = None,
    ) -> None:
        with self._cond:
            now = time.monotonic()
            old = self.rate
            self.counts[kind] += 1

            if kind == "limited":
                self.rate = max(self.min_rate, self.rate * self.decrease)
                pause = retry_after if retry_after is not None else self.penalty
                self._next_time = max(self._next_time, now + max(0.0, pause))
            elif kind == "error":
                self.rate = max(self.min_rate, self.rate * self.decrease)
            elif kind == "slow":
                self.rate = max(self.min_rate, self.rate * 0.9)
            elif kind == "ok":
                slow = latency is not None and latency > self.slow_threshold
                if slow:
                    self.rate = max(self.min_rate, self.rate * 0.9)
                    self.counts["slow"] += 1
                elif now - self._last_increase >= self.increase_interval:
                    self.rate = min(self.max_rate, self.rate + self.increase)
                    self._last_increase = now

            if abs(self.rate - old) > 1e-9:
                log.debug(
                    "[%s] 限速调整 %.3f -> %.3f req/s (%s)",
                    self.name, old, self.rate, kind,
                )
            self._cond.notify_all()

    def snapshot(self) -> str:
        with self._cond:
            c = dict(self.counts)
        return (
            f"{self.rate:.2f} req/s "
            f"(ok={c.get('ok', 0)} slow={c.get('slow', 0)} "
            f"err={c.get('error', 0)} limited={c.get('limited', 0)})"
        )


class QuotaLimiter:
    """滑动窗口配额限制器：用于站内种子下载这类“每窗口 N 次”的限制。"""

    def __init__(self, quota: int, window_seconds: float) -> None:
        self.quota = max(1, int(quota))
        self.window = max(1.0, float(window_seconds))
        self._cond = threading.Condition()
        self._events: List[float] = []

    def acquire(self) -> None:
        with self._cond:
            while True:
                now = time.monotonic()
                cutoff = now - self.window
                self._events = [t for t in self._events if t > cutoff]
                if len(self._events) < self.quota:
                    self._events.append(now)
                    return
                wait = self.window - (now - self._events[0]) + 0.5
                log.info(
                    "下载配额已满（%d/%d per %.0fs），等待 %.1fs",
                    len(self._events), self.quota, self.window, wait,
                )
                self._cond.wait(max(0.5, wait))


# ---------------------------------------------------------------------------
# HTTP 层
# ---------------------------------------------------------------------------

class TransientError(Exception):
    def __init__(
        self,
        message: str,
        *,
        retry_after: Optional[float] = None,
        limited: bool = False,
    ) -> None:
        super().__init__(message)
        self.retry_after = retry_after
        self.limited = limited


class PermanentError(Exception):
    pass


def looks_rate_limited(text: str) -> bool:
    t = (text or "").lower()
    return any(w in t for w in _RATE_WORDS)


def parse_retry_after(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        pass
    try:
        dt = parsedate_to_datetime(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0.0, (dt - datetime.now(timezone.utc)).total_seconds())
    except Exception:
        return None


def sleep_backoff(
    attempt: int,
    base: float,
    retry_after: Optional[float] = None,
    max_wait: float = 60.0,
) -> None:
    delay = min(max_wait, base * (2 ** attempt))
    delay += random.uniform(0, delay * 0.25)
    if retry_after is not None:
        delay = max(delay, min(max_wait, retry_after))
    if delay > 0:
        log.warning("退避 %.1fs 后重试", delay)
        time.sleep(delay)


def http_request(
    url: str,
    limiter: AdaptiveLimiter,
    *,
    method: str,
    headers: Dict[str, str],
    body: Optional[bytes],
    timeout: float,
    retries: int,
    backoff: float,
    max_wait: float = 60.0,
) -> Tuple[bytes, Dict[str, str], int]:
    """带自适应限速与退避的 HTTP 请求。"""
    last_exc: Optional[TransientError] = None

    for attempt in range(retries + 1):
        limiter.acquire()
        started = time.monotonic()
        try:
            req = request.Request(url, data=body, headers=headers, method=method)
            with request.urlopen(req, timeout=timeout) as resp:
                payload = resp.read()
                status = int(getattr(resp, "status", resp.getcode()))
                resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            latency = time.monotonic() - started

            if status >= 400:
                limited = status in (429, 503)
                limiter.report(
                    "limited" if limited else "error",
                    retry_after=parse_retry_after(resp_headers.get("retry-after")),
                )
                raise TransientError(
                    f"HTTP {status}",
                    limited=limited,
                    retry_after=parse_retry_after(resp_headers.get("retry-after")),
                )

            limiter.report("ok", latency=latency)
            return payload, resp_headers, status

        except error.HTTPError as exc:
            latency = time.monotonic() - started
            raw = exc.read()[:500]
            text = raw.decode("utf-8", errors="replace")
            retry_after = parse_retry_after(exc.headers.get("Retry-After"))
            limited = exc.code in (429, 503) or looks_rate_limited(text)

            if exc.code >= 500 or limited:
                limiter.report("limited" if limited else "error", retry_after=retry_after)
                last_exc = TransientError(
                    f"HTTP {exc.code}: {text[:200]}",
                    limited=limited,
                    retry_after=retry_after,
                )
            else:
                limiter.report("error")
                raise PermanentError(f"HTTP {exc.code}: {text[:200]}") from exc

        except (error.URLError, socket.timeout, TimeoutError, OSError) as exc:
            limiter.report("error")
            last_exc = TransientError(f"网络错误: {exc}")

        if attempt < retries:
            sleep_backoff(
                attempt,
                backoff,
                last_exc.retry_after if last_exc else None,
                max_wait=max_wait,
            )
        else:
            raise last_exc or TransientError("请求失败")

    raise TransientError("请求失败")


# ---------------------------------------------------------------------------
# API 结果归一化
# ---------------------------------------------------------------------------

def _is_match_obj(value: Any) -> bool:
    return isinstance(value, dict) and ("download_url" in value or "torrent_id" in value)


def _unwrap_match(value: Any) -> Any:
    if isinstance(value, dict) and isinstance(value.get("DATA"), dict) and _is_match_obj(value["DATA"]):
        return value["DATA"]
    return value


def normalize_matches(raw: Any, requested: List[str]) -> Dict[str, Dict[str, Any]]:
    """兼容单条 / 批量 / list / dict 多种 DATA 结构。"""
    out: Dict[str, Dict[str, Any]] = {}
    if raw is None:
        return out

    raw = _unwrap_match(raw)
    if _is_match_obj(raw):
        if requested:
            out[requested[0].lower()] = raw
        return out

    if isinstance(raw, list):
        for i, item in enumerate(raw):
            item = _unwrap_match(item)
            if not isinstance(item, dict):
                continue
            h = item.get("pieces_hash") or item.get("hash") or item.get("hash_key")
            if isinstance(h, str) and h.strip():
                out[h.strip().lower()] = item
            elif i < len(requested):
                out[requested[i].lower()] = item
        return out

    if isinstance(raw, dict):
        # 先尝试 key -> match 对象
        for k, v in raw.items():
            v2 = _unwrap_match(v)
            hk = str(k).strip().lower()
            if _is_match_obj(v2):
                out[hk] = v2
        # 再尝试数字序号 key -> 按请求顺序映射
        if not out:
            for i, k in enumerate(raw):
                if i >= len(requested):
                    break
                v2 = _unwrap_match(raw[k])
                if _is_match_obj(v2):
                    out[requested[i].lower()] = v2
    return out


# ---------------------------------------------------------------------------
# 核心流程
# ---------------------------------------------------------------------------

@dataclass
class Context:
    passkey: str
    api_url: str
    output_dir: Path
    query_limiter: AdaptiveLimiter
    download_limiter: AdaptiveLimiter
    timeout: float
    retries: int
    backoff: float
    rate_retries: int
    rate_backoff: float
    rate_max_wait: float
    download_rate_retries: int
    download_rate_backoff: float
    download_rate_max_wait: float
    download_quota: Optional[QuotaLimiter]
    overwrite: bool
    dry_run: bool


@dataclass
class Result:
    source: str
    source_name: str
    info_hash: str
    pieces_hash: str
    status: str = ""
    torrent_id: str = ""
    download_url: str = ""
    output: str = ""
    downloaded_info_hash: str = ""
    error: str = ""
    source_count: int = 1
    source_names: str = ""

    def as_row(self) -> Dict[str, str]:
        return {
            "source": self.source,
            "source_name": self.source_name,
            "info_hash": self.info_hash,
            "pieces_hash": self.pieces_hash,
            "status": self.status,
            "torrent_id": self.torrent_id,
            "download_url": self.download_url,
            "output": self.output,
            "downloaded_info_hash": self.downloaded_info_hash,
            "error": self.error,
            "source_count": str(self.source_count),
            "source_names": self.source_names,
        }


def api_headers(passkey: str) -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {passkey}",
        "Content-Type": "application/json",
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
    }


def download_headers(passkey: str) -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {passkey}",
        "User-Agent": USER_AGENT,
        "Accept": "application/x-bittorrent, */*",
    }


def query_batch(
    hashes: List[str],
    ctx: Context,
    raw_sink: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Dict[str, Any]]:
    payload = json.dumps(
        {"pieces_hash": hashes, "return_download_url": True},
        ensure_ascii=False,
    ).encode("utf-8")

    last_limited: Optional[TransientError] = None
    for attempt in range(ctx.rate_retries + 1):
        try:
            body, _headers, _status = http_request(
                ctx.api_url,
                ctx.query_limiter,
                method="POST",
                body=payload,
                headers=api_headers(ctx.passkey),
                timeout=ctx.timeout,
                retries=0,
                backoff=ctx.backoff,
                max_wait=ctx.rate_max_wait,
            )
        except TransientError as exc:
            # 429/503 及站点限速文案：走专门的限速重试通道，退避更长。
            if exc.limited and attempt < ctx.rate_retries:
                last_limited = exc
                log.warning(
                    "查询被限速（%d/%d），等待后重试: %s",
                    attempt + 1, ctx.rate_retries, exc,
                )
                sleep_backoff(
                    attempt,
                    ctx.rate_backoff,
                    exc.retry_after,
                    max_wait=ctx.rate_max_wait,
                )
                continue
            raise

        try:
            obj = json.loads(body.decode("utf-8"))
        except Exception as exc:
            raise PermanentError(f"API 返回的不是合法 JSON: {exc}") from exc

        if raw_sink is not None:
            raw_sink.append(obj)

        ret = obj.get("ret")
        msg = str(obj.get("msg", ""))
        if ret != 0:
            if looks_rate_limited(msg) and attempt < ctx.rate_retries:
                ctx.query_limiter.report("limited")
                sleep_backoff(
                    attempt,
                    ctx.rate_backoff,
                    max_wait=ctx.rate_max_wait,
                )
                continue
            raise PermanentError(f"API ret={ret} msg={msg}")

        # 实际接口返回 `data: {hash: match}`；论坛示例写的是 `data: {"DATA": {...}}`。
        # 两种结构都兼容。
        data = obj.get("data") or {}
        if isinstance(data, dict) and "DATA" in data:
            raw = data.get("DATA")
        else:
            raw = data
        return normalize_matches(raw, hashes)

    if last_limited is not None:
        raise last_limited
    raise PermanentError("API 重试次数用尽")


def safe_filename(text: str, max_len: int = 90) -> str:
    text = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', "_", text)
    text = text.strip().strip(".")
    return (text[:max_len] or "torrent")


def unique_path(path: Path) -> Path:
    if not path.exists():
        return path
    for i in itertools.count(1):
        candidate = path.with_name(f"{path.stem}_{i}{path.suffix}")
        if not candidate.exists():
            return candidate


def build_output_path(job: Dict[str, Any], ident: Dict[str, str], ctx: Context) -> Path:
    sources = job.get("sources") or []
    first = sources[0] if sources else {}
    stem = safe_filename(Path(first.get("source", "torrent")).stem)
    tid = safe_filename(str(job.get("torrent_id") or "na"), 40)
    name = f"{stem}.hdwing.{tid}.torrent"
    target = ctx.output_dir / name

    if not ctx.overwrite and target.exists():
        try:
            existing = torrent_identities(target.read_bytes())
            if existing["pieces_hash"].lower() == job["pieces_hash"].lower():
                return target  # 已存在且内容一致，交给调用方标记 skipped
        except Exception:
            pass
        target = unique_path(target)
    return target


def download_one(job: Dict[str, Any], ctx: Context) -> Dict[str, str]:
    url = job["download_url"]
    if ctx.download_quota is not None:
        ctx.download_quota.acquire()
    body, _headers, _status = http_request(
        url,
        ctx.download_limiter,
        method="GET",
        body=None,
        headers=download_headers(ctx.passkey),
        timeout=ctx.timeout,
        retries=ctx.download_rate_retries,
        backoff=ctx.download_rate_backoff,
        max_wait=ctx.download_rate_max_wait,
    )

    if not body:
        raise PermanentError("下载内容为空")

    try:
        ident = torrent_identities(body)
    except Exception as exc:
        raise PermanentError(f"下载内容不是有效 .torrent: {exc}") from exc

    expected = job["pieces_hash"].lower()
    actual = ident["pieces_hash"].lower()
    if actual != expected:
        raise PermanentError(f"pieces_hash 不一致: 期望 {expected}, 实际 {actual}")

    target = build_output_path(job, ident, ctx)
    if target.exists() and not ctx.overwrite:
        return {
            "status": "skipped_exists",
            "output": str(target),
            "downloaded_info_hash": ident["info_hash"],
        }

    tmp = target.with_name(target.name + ".part")
    tmp.write_bytes(body)
    os.replace(tmp, target)
    return {
        "status": "downloaded",
        "output": str(target),
        "downloaded_info_hash": ident["info_hash"],
    }


def write_report(path: Path, rows: List[Dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(Result("", "", "", "", "").as_row().keys())
    with path.open("w", encoding="utf-8-sig", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def load_results(path: Path) -> List[Result]:
    if not path.exists():
        return []
    out: List[Result] = []
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            try:
                count = int(row.get("source_count") or 1)
            except ValueError:
                count = 1
            out.append(Result(
                source=row.get("source", ""),
                source_name=row.get("source_name", ""),
                info_hash=row.get("info_hash", ""),
                pieces_hash=row.get("pieces_hash", ""),
                status=row.get("status", ""),
                torrent_id=row.get("torrent_id", ""),
                download_url=row.get("download_url", ""),
                output=row.get("output", ""),
                downloaded_info_hash=row.get("downloaded_info_hash", ""),
                error=row.get("error", ""),
                source_count=count,
                source_names=row.get("source_names", ""),
            ))
    return out


TERMINAL_STATUSES = {"downloaded", "skipped_exists", "no_match", "matched_dry_run"}


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="扫描 .torrent，按 pieces_hash 查询 HDWing 并下载匹配种子",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("-i", "--input-dir", help="源 .torrent 文件夹")
    p.add_argument("-o", "--output-dir", help="匹配种子输出文件夹")
    p.add_argument("--show-hash", metavar="FILE.torrent", help="只打印该种子的各种候选 pieces_hash，不联网")
    p.add_argument("--probe", metavar="FILE.torrent", help="诊断模式：逐个候选 hash 查询 API，看哪一种命中")
    p.add_argument("--passkey", default=os.getenv("HDWING_PASSKEY", ""), help="HDWing passkey；默认读取环境变量 HDWING_PASSKEY")
    p.add_argument("--api-url", default=API_URL, help="pieces-hash API 地址")
    p.add_argument("--report", default="", help="CSV 报告路径；默认 <output-dir>/hdwing_report.csv")
    p.add_argument("--resume-report", default="", help="从已有 CSV 续跑：跳过已成功/已确认无匹配的 hash，仅重试 query_error/download_failed")
    p.add_argument("--batch-size", type=int, default=50, help="每次查询携带的 pieces_hash 数量；站点不支持批量时设为 1")
    p.add_argument("--query-workers", type=int, default=1, help="查询队列并发数")
    p.add_argument("--download-workers", type=int, default=1, help="下载队列并发数")
    p.add_argument("--timeout", type=float, default=30.0, help="单次 HTTP 超时（秒）")
    p.add_argument("--retries", type=int, default=4, help="单请求非限速类错误的最大重试次数")
    p.add_argument("--backoff", type=float, default=1.0, help="非限速类错误的退避基数（秒）")
    p.add_argument("--rate-retries", type=int, default=8, help="HTTP 429/站点限速的额外重试次数")
    p.add_argument("--rate-backoff", type=float, default=15.0, help="HTTP 429 限速退避基数（秒）")
    p.add_argument("--rate-max-wait", type=float, default=300.0, help="HTTP 429 单次最长等待（秒）")
    p.add_argument("--dry-run", action="store_true", help="只查询并输出报告，不下载种子")
    p.add_argument("--overwrite", action="store_true", help="覆盖已存在的输出文件")
    p.add_argument("--recursive", action="store_true", help="递归扫描子目录")
    p.add_argument("--limit", type=int, default=0, help="最多处理多少个种子；0 表示不限")

    p.add_argument("--query-rate", type=float, default=0.5, help="查询队列初始速率 req/s（保守起步）")
    p.add_argument("--query-min-rate", type=float, default=0.1, help="查询队列最低速率 req/s")
    p.add_argument("--query-max-rate", type=float, default=4.0, help="查询队列最高速率 req/s")
    p.add_argument("--query-slow", type=float, default=5.0, help="查询响应超过该秒数视为慢响应")

    p.add_argument("--download-rate", type=float, default=1.0, help="下载队列初始速率 req/s")
    p.add_argument("--download-min-rate", type=float, default=0.1, help="下载队列最低速率 req/s")
    p.add_argument("--download-max-rate", type=float, default=4.0, help="下载队列最高速率 req/s")
    p.add_argument("--download-slow", type=float, default=20.0, help="下载响应超过该秒数视为慢响应")
    p.add_argument("--download-rate-retries", type=int, default=0, help="站内下载 HTTP 层重试次数；0 表示交给外层统一等待 30s")
    p.add_argument("--download-rate-backoff", type=float, default=30.0, help="站内下载 429 退避基数（秒）")
    p.add_argument("--download-rate-max-wait", type=float, default=30.0, help="站内下载 429 单次最长等待（秒）")
    p.add_argument("--download-quota", type=int, default=20, help="站内下载滑动窗口配额；0 表示不启用")
    p.add_argument("--download-quota-window", type=float, default=60.0, help="站内下载配额窗口（秒）")
    p.add_argument("--download-error-wait", type=float, default=30.0, help="下载出错后等待秒数")
    p.add_argument("--download-max-consecutive-errors", type=int, default=5, help="连续下载错误达到该数后取消后续下载")
    p.add_argument("-v", "--verbose", action="store_true", help="输出调试日志")
    return p


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )

    if args.batch_size < 1:
        parser.error("--batch-size 必须 >= 1")
    if args.query_workers < 1 or args.download_workers < 1:
        parser.error("并发数必须 >= 1")

    query_limiter = AdaptiveLimiter(
        "query",
        args.query_rate,
        args.query_min_rate,
        args.query_max_rate,
        increase=0.05,
        increase_interval=10.0,
        decrease=0.35,
        slow_threshold=args.query_slow,
        penalty=10.0,
    )
    download_limiter = AdaptiveLimiter(
        "download",
        args.download_rate,
        args.download_min_rate,
        args.download_max_rate,
        increase=0.10,
        increase_interval=6.0,
        decrease=0.40,
        slow_threshold=args.download_slow,
        penalty=3.0,
    )
    download_quota_limiter = (
        QuotaLimiter(args.download_quota, args.download_quota_window)
        if args.download_quota > 0 else None
    )

    # ---- 诊断模式：只看 hash，不联网 ----
    if args.show_hash:
        probe_path = Path(args.show_hash).expanduser().resolve()
        if not probe_path.is_file():
            parser.error(f"文件不存在: {probe_path}")
        data = probe_path.read_bytes()
        ident = torrent_identities(data)
        print(f"文件: {probe_path.name}")
        print(f"info_hash: {ident['info_hash']}")
        print("候选 pieces_hash 口径:")
        for name, value in candidate_hashes(data).items():
            print(f"  {name:26s} {value}")
        return 0

    # ---- 诊断模式：逐个候选 hash 查询 API，找出站点认哪一种 ----
    if args.probe:
        if not args.passkey:
            parser.error("probe 模式需要 --passkey 或环境变量 HDWING_PASSKEY")
        probe_path = Path(args.probe).expanduser().resolve()
        if not probe_path.is_file():
            parser.error(f"文件不存在: {probe_path}")
        probe_ctx = Context(
            passkey=args.passkey,
            api_url=args.api_url,
            output_dir=Path.cwd(),
            query_limiter=query_limiter,
            download_limiter=download_limiter,
            timeout=args.timeout,
            retries=args.retries,
            backoff=args.backoff,
            rate_retries=args.rate_retries,
            rate_backoff=args.rate_backoff,
            rate_max_wait=args.rate_max_wait,
            download_rate_retries=args.download_rate_retries,
            download_rate_backoff=args.download_rate_backoff,
            download_rate_max_wait=args.download_rate_max_wait,
            download_quota=download_quota_limiter,
            overwrite=False,
            dry_run=True,
        )
        print(f"诊断文件: {probe_path.name}")
        hits: List[str] = []
        for name, value in candidate_hashes(probe_path.read_bytes()).items():
            raw: List[Dict[str, Any]] = []
            try:
                found = query_batch([value], probe_ctx, raw_sink=raw)
            except Exception as exc:
                print(f"  {name:26s} {value}  -> 请求失败: {exc}")
                continue
            obj = raw[-1] if raw else {}
            data_obj = obj.get("data") or {}
            if isinstance(data_obj, dict) and "DATA" in data_obj:
                raw_data = data_obj.get("DATA")
            else:
                raw_data = data_obj
            hit = value.lower() in found
            if hit:
                hits.append(name)
            print(
                f"  {name:26s} {value}  -> ret={obj.get('ret')} "
                f"msg={obj.get('msg')!r} DATA={raw_data!r} 命中={'YES' if hit else 'NO'}"
            )
            print(f"      原始响应: {json.dumps(obj, ensure_ascii=False)}")
        if hits:
            print(f"命中口径: {hits}")
        else:
            print(
                "命中口径: 无。若连 HDWing 自己的种子都不命中，基本可判定该接口无可用数据"
                "（站点未开放/缓存为空），而不是本地 hash 算错。"
            )
        print(f"查询队列: {query_limiter.snapshot()}")
        return 0

    if not args.passkey:
        parser.error("请通过 --passkey 或环境变量 HDWING_PASSKEY 提供 passkey")
    if not args.input_dir or not args.output_dir:
        parser.error("正常模式需要 -i/--input-dir 和 -o/--output-dir")

    input_dir = Path(args.input_dir).expanduser().resolve()
    output_dir = Path(args.output_dir).expanduser().resolve()
    if not input_dir.is_dir():
        parser.error(f"输入目录不存在: {input_dir}")
    output_dir.mkdir(parents=True, exist_ok=True)

    report_path = Path(args.report).expanduser().resolve() if args.report else output_dir / "hdwing_report.csv"
    ctx = Context(
        passkey=args.passkey,
        api_url=args.api_url,
        output_dir=output_dir,
        query_limiter=query_limiter,
        download_limiter=download_limiter,
        timeout=args.timeout,
        retries=args.retries,
        backoff=args.backoff,
        rate_retries=args.rate_retries,
        rate_backoff=args.rate_backoff,
        rate_max_wait=args.rate_max_wait,
        download_rate_retries=args.download_rate_retries,
        download_rate_backoff=args.download_rate_backoff,
        download_rate_max_wait=args.download_rate_max_wait,
        download_quota=download_quota_limiter,
        overwrite=args.overwrite,
        dry_run=args.dry_run,
    )

    patterns = "**/*.torrent" if args.recursive else "*.torrent"
    files = sorted(p for p in input_dir.glob(patterns) if p.is_file())
    if args.limit > 0:
        files = files[:args.limit]
    log.info("发现 %d 个 .torrent 文件", len(files))

    records: List[Dict[str, str]] = []
    results: List[Result] = []
    results_lock = threading.Lock()

    skip_hashes: set = set()
    if args.resume_report:
        resume_path = Path(args.resume_report).expanduser().resolve()
        old_results = load_results(resume_path)
        for old in old_results:
            if old.status in TERMINAL_STATUSES and old.pieces_hash:
                skip_hashes.add(old.pieces_hash.lower())
                results.append(old)
        log.info(
            "续跑模式: 从 %s 载入 %d 条记录，跳过 %d 个已完成 hash",
            resume_path, len(old_results), len(skip_hashes),
        )

    new_results_start = len(results)
    for path in files:
        try:
            ident = torrent_identities(path.read_bytes())
            if ident["pieces_hash"].lower() in skip_hashes:
                continue
            records.append({
                "source": str(path),
                "source_name": path.name,
                "info_hash": ident["info_hash"],
                "pieces_hash": ident["pieces_hash"],
                "torrent_name": ident["torrent_name"],
            })
        except Exception as exc:
            results.append(Result(
                source=str(path),
                source_name=path.name,
                info_hash="",
                pieces_hash="",
                status="parse_error",
                error=str(exc),
                source_count=1,
                source_names=path.name,
            ))

    log.info("成功解析 %d 个，解析失败 %d 个", len(records), len(results) - new_results_start)

    # 去重：不同站点/不同文件名但内容相同的种子，pieces_hash 相同，只请求一次。
    by_hash: Dict[str, List[Dict[str, str]]] = defaultdict(list)
    for rec in records:
        by_hash[rec["pieces_hash"].lower()].append(rec)
    hashes = list(by_hash.keys())
    collapsed = len(records) - len(hashes)
    exact_dupes = len(records) - len({r["info_hash"] for r in records})
    log.info(
        "去重完成: %d 个种子 -> %d 次查询（按 pieces_hash 合并 %d 个；其中 info_hash 完全重复 %d 个）",
        len(records), len(hashes), collapsed, exact_dupes,
    )

    download_queue: queue.Queue = queue.Queue()
    download_workers: List[threading.Thread] = []

    def base_result(
        rec: Dict[str, str],
        pieces_hash: str = "",
        sources: Optional[List[Dict[str, str]]] = None,
    ) -> Result:
        grouped = sources or [rec]
        names = " | ".join(s.get("source_name", "") for s in grouped)
        return Result(
            source=rec["source"],
            source_name=rec["source_name"],
            info_hash=rec["info_hash"],
            pieces_hash=pieces_hash or rec["pieces_hash"],
            source_count=len(grouped),
            source_names=names,
        )

    dl_state: Dict[str, Any] = {"consecutive_errors": 0, "cancelled": False}
    manual_jobs: List[Dict[str, str]] = []

    def add_manual(job: Dict[str, Any], reason: str) -> None:
        with results_lock:
            manual_jobs.append({
                "source_names": " | ".join(s.get("source_name", "") for s in job["sources"]),
                "pieces_hash": str(job.get("pieces_hash") or ""),
                "torrent_id": str(job.get("torrent_id") or ""),
                "download_url": str(job.get("download_url") or ""),
                "reason": reason,
            })

    def download_worker() -> None:
        while True:
            job = download_queue.get()
            if job is None:
                download_queue.task_done()
                break

            with results_lock:
                cancelled = (
                    dl_state["cancelled"]
                    or dl_state["consecutive_errors"] >= args.download_max_consecutive_errors
                )

            if cancelled:
                with results_lock:
                    dl_state["cancelled"] = True
                    for rec in job["sources"]:
                        r = base_result(rec, job["pieces_hash"], job["sources"])
                        r.status = "cancelled_manual"
                        r.torrent_id = str(job.get("torrent_id") or "")
                        r.download_url = str(job.get("download_url") or "")
                        r.error = "连续下载错误达到上限，已取消自动下载"
                        results.append(r)
                add_manual(job, "连续下载错误达到上限，已取消自动下载")
                log.warning("已取消自动下载: %s", job["pieces_hash"][:12])
                download_queue.task_done()
                continue

            try:
                extra = download_one(job, ctx)
                with results_lock:
                    dl_state["consecutive_errors"] = 0
                    for rec in job["sources"]:
                        r = base_result(rec, job["pieces_hash"], job["sources"])
                        r.status = extra["status"]
                        r.torrent_id = str(job.get("torrent_id") or "")
                        r.download_url = str(job.get("download_url") or "")
                        r.output = extra.get("output", "")
                        r.downloaded_info_hash = extra.get("downloaded_info_hash", "")
                        results.append(r)
                log.info("下载完成: %s -> %s", job["pieces_hash"][:12], extra.get("output"))
            except Exception as exc:
                with results_lock:
                    dl_state["consecutive_errors"] += 1
                    err_count = dl_state["consecutive_errors"]
                    for rec in job["sources"]:
                        r = base_result(rec, job["pieces_hash"], job["sources"])
                        r.status = "download_failed"
                        r.torrent_id = str(job.get("torrent_id") or "")
                        r.download_url = str(job.get("download_url") or "")
                        r.error = str(exc)
                        results.append(r)
                add_manual(job, str(exc))
                log.warning(
                    "下载失败 %s（连续 %d/%d）: %s",
                    job["pieces_hash"][:12], err_count,
                    args.download_max_consecutive_errors, exc,
                )
                if err_count >= args.download_max_consecutive_errors:
                    with results_lock:
                        dl_state["cancelled"] = True
                    log.error(
                        "连续 %d 次下载错误，取消后续自动下载",
                        err_count,
                    )
                else:
                    time.sleep(args.download_error_wait)
            finally:
                download_queue.task_done()

    if not ctx.dry_run:
        for idx in range(args.download_workers):
            t = threading.Thread(target=download_worker, name=f"dl-{idx}", daemon=True)
            t.start()
            download_workers.append(t)

    matched: set = set()
    failed: set = set()
    queried_hashes = 0

    batches = [hashes[i:i + args.batch_size] for i in range(0, len(hashes), args.batch_size)]
    with ThreadPoolExecutor(max_workers=args.query_workers, thread_name_prefix="query") as pool:
        futures = {pool.submit(query_batch, batch, ctx): batch for batch in batches}
        for fut in as_completed(futures):
            batch = futures[fut]
            queried_hashes += len(batch)
            try:
                found = fut.result()
            except Exception as exc:
                failed.update(h.lower() for h in batch)
                with results_lock:
                    for h in batch:
                        for rec in by_hash.get(h.lower(), []):
                            r = base_result(rec, h, by_hash.get(h.lower(), []))
                            r.status = "query_error"
                            r.error = str(exc)
                            results.append(r)
                log.warning("查询失败（%d 个 hash）: %s", len(batch), exc)
                continue

            for h, match in found.items():
                h = str(h).strip().lower()
                if h not in by_hash:
                    continue
                matched.add(h)
                raw_url = str(match.get("download_url") or "").strip()
                if not raw_url:
                    failed.add(h)
                    with results_lock:
                        for rec in by_hash[h]:
                            r = base_result(rec, h, by_hash.get(h.lower(), []))
                            r.status = "query_error"
                            r.torrent_id = str(match.get("torrent_id") or "")
                            r.error = "API 命中但未返回 download_url"
                            results.append(r)
                    continue

                if raw_url.startswith("//"):
                    raw_url = "https:" + raw_url
                elif not parse.urlparse(raw_url).scheme:
                    raw_url = parse.urljoin("https://hdwing.org/", raw_url)

                job = {
                    "pieces_hash": h,
                    "torrent_id": str(match.get("torrent_id") or ""),
                    "download_url": raw_url,
                    "sources": by_hash[h],
                }
                if ctx.dry_run:
                    with results_lock:
                        for rec in by_hash[h]:
                            r = base_result(rec, h, by_hash.get(h.lower(), []))
                            r.status = "matched_dry_run"
                            r.torrent_id = job["torrent_id"]
                            r.download_url = raw_url
                            results.append(r)
                else:
                    download_queue.put(job)

            log.info(
                "批次查询完成: %d 个 hash，累计已查询 %d/%d，累计命中 %d",
                len(batch), queried_hashes, len(hashes), len(matched),
            )

    for h in hashes:
        if h not in matched and h not in failed:
            with results_lock:
                for rec in by_hash[h]:
                    r = base_result(rec, h)
                    r.status = "no_match"
                    results.append(r)

    if not ctx.dry_run:
        for _ in download_workers:
            download_queue.put(None)
        download_queue.join()
        for t in download_workers:
            t.join()

    manual_path = output_dir / "manual_downloads.txt"
    with manual_path.open("w", encoding="utf-8") as fh:
        fh.write("# 未自动下载的种子，请手动访问以下链接下载\n")
        fh.write("# 来源 | pieces_hash | torrent_id | 下载链接 | 原因\n")
        for item in manual_jobs:
            fh.write(
                "{source_names}\t{pieces_hash}\t{torrent_id}\t{download_url}\t{reason}\n".format(**item)
            )

    write_report(report_path, [r.as_row() for r in results])

    counts = Counter(r.status for r in results)
    api_calls = sum(
        query_limiter.counts.get(k, 0) for k in ("ok", "error", "limited")
    )
    log.info("=" * 56)
    log.info("处理完成: %s", dict(counts))
    log.info("已查询 hash: %d / %d（去重后）", queried_hashes, len(hashes))
    log.info("API 请求次数: %d", api_calls)
    log.info("查询队列: %s", query_limiter.snapshot())
    log.info("下载队列: %s", download_limiter.snapshot())
    if manual_jobs:
        log.info("未自动下载清单: %s（%d 条）", manual_path, len(manual_jobs))
    log.info("报告: %s", report_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
