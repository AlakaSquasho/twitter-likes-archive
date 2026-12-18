"""媒体下载：流式写盘 + 边下边算 SHA-256，带重试；按容量把文件分桶到 media/1、2、…。

HLS（.m3u8）另走 download_hls：把全部分片按顺序拼成一个文件（Bluesky 的视频
只有这种形式）。
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable, Optional
from urllib.parse import urljoin

import httpx

from .config import HTTP_TIMEOUT
from .progress import ProgressCallback, ProgressEvent

logger = logging.getLogger("tla.downloader")

CHUNK = 64 * 1024
MAX_ATTEMPTS = 3
# 单次下载尝试的硬性上限。httpx 的 read timeout 只限制“两次读到数据之间”的
# 间隔，服务器若持续慢速滴数据就会无限续期、永不超时；这里给整次尝试加硬
# 超时，避免一个卡住的连接把归档（以及 bot 的全局锁）永久占住。
ATTEMPT_TIMEOUT = 120.0
# 整条 HLS 视频（主列表 + 全部分片）的单次尝试上限。比单文件大，但仍要显著
# 小于 bot 的 ARCHIVE_TIMEOUT，否则一次卡死的下载会顶掉整条消息的处理预算。
HLS_TIMEOUT = 150.0


class DownloadFailed(Exception):
    pass


@dataclass
class DownloadResult:
    file_path: Path
    sha256: str
    size: int


def hash_local_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(CHUNK):
            h.update(chunk)
    return h.hexdigest()


def allocate_bucket(media_dir: Path, needed: int, max_files: int) -> Path:
    """返回能容纳 needed 个新文件的分桶目录 media_dir/1、media_dir/2、…

    一批文件（同一条帖子的媒体）总是放进同一个桶，放不下就整批顺延到下一个。
    """
    media_dir.mkdir(parents=True, exist_ok=True)
    n = 1
    while True:
        d = media_dir / str(n)
        if not d.exists():
            d.mkdir(parents=True)
            return d
        used = sum(1 for p in d.iterdir()
                   if p.is_file() and not p.name.endswith(".part"))
        if used + needed <= max_files:
            return d
        n += 1


async def _append_stream(client: httpx.AsyncClient, url: str, f, h, size: int) -> int:
    """把 url 的响应体边写边哈希，返回累计字节数。"""
    async with client.stream("GET", url, timeout=HTTP_TIMEOUT * 2) as resp:
        if resp.status_code == 429:
            raise DownloadFailed("rate-limited (429)")
        if resp.status_code >= 500:
            raise DownloadFailed(f"server error ({resp.status_code})")
        if resp.status_code == 404:
            raise DownloadFailed("media not found (404)")
        resp.raise_for_status()
        async for chunk in resp.aiter_bytes(CHUNK):
            f.write(chunk)
            h.update(chunk)
            size += len(chunk)
    return size


async def _attempt(client: httpx.AsyncClient, url: str, tmp_path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    with open(tmp_path, "wb") as f:
        size = await _append_stream(client, url, f, h, 0)
    return h.hexdigest(), size


def _pick_variant(playlist: str, base_url: str) -> str:
    """主播放列表里挑码率最高的一路；不是主列表则原样返回 base_url。"""
    lines = [ln.strip() for ln in playlist.splitlines()]
    best_url, best_bw = None, -1
    for i, line in enumerate(lines):
        if not line.startswith("#EXT-X-STREAM-INF"):
            continue
        m = re.search(r"BANDWIDTH=(\d+)", line)
        bw = int(m.group(1)) if m else -1
        uri = next((ln for ln in lines[i + 1:] if ln and not ln.startswith("#")), None)
        if uri and bw > best_bw:
            best_url, best_bw = urljoin(base_url, uri), bw
    return best_url or base_url


def _parse_media_playlist(playlist: str, base_url: str) -> tuple[str | None, list[str]]:
    """返回 (EXT-X-MAP 初始化分片, 分片 URL 列表)；fMP4 流要先拼初始化分片。"""
    init = None
    segments: list[str] = []
    for line in playlist.splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("#EXT-X-MAP"):
            m = re.search(r'URI="([^"]+)"', line)
            if m:
                init = urljoin(base_url, m.group(1))
        elif not line.startswith("#"):
            segments.append(urljoin(base_url, line))
    return init, segments


async def _get_playlist(client: httpx.AsyncClient, url: str) -> str:
    resp = await client.get(url, timeout=HTTP_TIMEOUT * 2)
    if resp.status_code == 429:
        raise DownloadFailed("rate-limited (429)")
    resp.raise_for_status()
    return resp.text


async def _hls_attempt(client: httpx.AsyncClient, url: str, tmp_path: Path) -> tuple[str, int]:
    master = await _get_playlist(client, url)
    media_url = _pick_variant(master, url)
    media = await _get_playlist(client, media_url) if media_url != url else master
    init, segments = _parse_media_playlist(media, media_url)
    if not segments:
        raise DownloadFailed("播放列表里没有分片")
    h = hashlib.sha256()
    size = 0
    with open(tmp_path, "wb") as f:
        for part in ([init] if init else []) + segments:
            size = await _append_stream(client, part, f, h, size)
    return h.hexdigest(), size


def _reuse(final: Path) -> DownloadResult | None:
    """目标文件已存在就直接复用，不重复下载。

    文件名含帖子 ID，同名即同一来源（多为上次中断前的残留），直接采信。
    """
    if not final.exists():
        return None
    return DownloadResult(file_path=final,
                          sha256=hash_local_file(final),
                          size=final.stat().st_size)


async def _retrying(
    final: Path,
    tmp_path: Path,
    run: Callable[[Path], Awaitable[tuple[str, int]]],
    timeout: float,
    on_progress: Optional[ProgressCallback] = None,
) -> DownloadResult:
    """重复跑 run(tmp_path) 直到成功；先写 .part 临时文件，成功后原子改名。"""
    delay = 2.0
    try:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                digest, size = await asyncio.wait_for(run(tmp_path), timeout=timeout)
                break
            except asyncio.TimeoutError:
                err = DownloadFailed(f"超过 {timeout:.0f}s 未下完（连接卡住）")
            except (httpx.TransportError, httpx.HTTPStatusError, DownloadFailed) as e:
                err = DownloadFailed(f"{type(e).__name__}: {e}")
            if attempt == MAX_ATTEMPTS:
                raise err
            logger.warning("下载 %s 失败（%s），%.1fs 后重试", final.name, err, delay)
            if on_progress is not None:
                try:
                    on_progress(ProgressEvent(
                        stage="download_retry", what=final.name, detail=str(err),
                        attempt=attempt, attempts=MAX_ATTEMPTS, delay=delay))
                except Exception:
                    logger.exception("上报下载进度失败（不影响下载）")
            await asyncio.sleep(delay)
            delay *= 2
        else:
            raise DownloadFailed("unreachable")
        os.replace(tmp_path, final)
        return DownloadResult(file_path=final, sha256=digest, size=size)
    finally:
        tmp_path.unlink(missing_ok=True)


async def download_media(
    client: httpx.AsyncClient,
    url: str,
    dest_dir: Path,
    filename: str,
    *,
    on_progress: Optional[ProgressCallback] = None,
) -> DownloadResult:
    """下载 url 为 dest_dir/filename。"""
    final = dest_dir / filename
    cached = _reuse(final)
    if cached:
        return cached
    dest_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = final.with_suffix(final.suffix + ".part")
    return await _retrying(final, tmp_path,
                           lambda tmp: _attempt(client, url, tmp),
                           timeout=ATTEMPT_TIMEOUT, on_progress=on_progress)


async def download_hls(
    client: httpx.AsyncClient,
    url: str,
    dest_dir: Path,
    stem: str,
    *,
    on_progress: Optional[ProgressCallback] = None,
) -> DownloadResult:
    """下载 HLS 播放列表，把全部分片按顺序拼成 dest_dir/<stem>.ts。"""
    final = dest_dir / f"{stem}.ts"
    cached = _reuse(final)
    if cached:
        return cached
    dest_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = final.parent / (final.name + ".part")
    return await _retrying(final, tmp_path,
                           lambda tmp: _hls_attempt(client, url, tmp),
                           timeout=HLS_TIMEOUT, on_progress=on_progress)
