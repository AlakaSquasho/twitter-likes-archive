"""媒体下载：流式写盘 + 边下边算 SHA-256，带重试；按容量把文件分桶到 media/1、2、…。"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
from dataclasses import dataclass
from pathlib import Path

import httpx

from .config import HTTP_TIMEOUT

logger = logging.getLogger("tla.downloader")

CHUNK = 64 * 1024
MAX_ATTEMPTS = 3
# 单次下载尝试的硬性上限。httpx 的 read timeout 只限制“两次读到数据之间”的
# 间隔，服务器若持续慢速滴数据就会无限续期、永不超时；这里给整次尝试加硬
# 超时，避免一个卡住的连接把归档（以及 bot 的全局锁）永久占住。
ATTEMPT_TIMEOUT = 120.0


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

    一批文件（同一条推文的媒体）总是放进同一个桶，放不下就整批顺延到下一个。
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


async def _attempt(client: httpx.AsyncClient, url: str, tmp_path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    async with client.stream("GET", url, timeout=HTTP_TIMEOUT * 2) as resp:
        if resp.status_code == 429:
            raise DownloadFailed("rate-limited (429)")
        if resp.status_code >= 500:
            raise DownloadFailed(f"server error ({resp.status_code})")
        if resp.status_code == 404:
            raise DownloadFailed("media not found (404)")
        resp.raise_for_status()
        with open(tmp_path, "wb") as f:
            async for chunk in resp.aiter_bytes(CHUNK):
                f.write(chunk)
                h.update(chunk)
                size += len(chunk)
    return h.hexdigest(), size


async def download_media(
    client: httpx.AsyncClient,
    url: str,
    dest_dir: Path,
    filename: str,
) -> DownloadResult:
    """下载 url 为 dest_dir/filename；目标文件已存在则直接复用，不重复下载。

    先写 .part 临时文件，成功后原子改名。
    """
    final = dest_dir / filename
    if final.exists():
        # 文件名含 tweetId，同名即同一来源（多为上次中断前的残留），直接采信
        return DownloadResult(file_path=final,
                              sha256=hash_local_file(final),
                              size=final.stat().st_size)

    dest_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = final.with_suffix(final.suffix + ".part")
    delay = 2.0
    try:
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                digest, size = await asyncio.wait_for(
                    _attempt(client, url, tmp_path), timeout=ATTEMPT_TIMEOUT)
                break
            except asyncio.TimeoutError:
                err = DownloadFailed(f"超过 {ATTEMPT_TIMEOUT:.0f}s 未下完（连接卡住）")
            except (httpx.TransportError, httpx.HTTPStatusError, DownloadFailed) as e:
                err = DownloadFailed(f"{type(e).__name__}: {e}")
            if attempt == MAX_ATTEMPTS:
                raise err
            logger.warning("下载 %s 失败（%s），%.1fs 后重试", filename, err, delay)
            await asyncio.sleep(delay)
            delay *= 2
        else:
            raise DownloadFailed("unreachable")
        os.replace(tmp_path, final)
        return DownloadResult(file_path=final, sha256=digest, size=size)
    finally:
        tmp_path.unlink(missing_ok=True)
