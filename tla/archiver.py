"""归档编排：来源链接/引用 → API → 下载 → 入库。backfill 与 bot 共用此入口。"""

from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import httpx

from . import db, phash, sources
from .config import MEDIA_DIR, MEDIA_FILES_PER_DIR
from .downloader import (
    DownloadFailed,
    allocate_bucket,
    download_hls,
    download_media,
)
from .models import FetchFailed, MediaItem, PostDeleted, PostRef
from .progress import ProgressCallback, ProgressEvent

logger = logging.getLogger("tla.archiver")

# 这些状态视为"已完成"，重跑直接跳过（幂等）。deleted 不在其中：404 可能是上游
# 偶发问题，重发链接时应重新检查，不能把之前误判的帖子永久拒之门外。
_DONE_STATUSES = {"ok", "no_media"}


def _report(on_progress: Optional[ProgressCallback], event: ProgressEvent) -> None:
    if on_progress is not None:
        try:
            on_progress(event)
        except Exception:
            logger.exception("上报归档进度失败（不影响归档）")


def _error_detail(exc: Exception) -> str:
    detail = str(exc)
    summary = getattr(exc, "response_summary", "")
    return f"{detail}（{summary}）" if summary else detail


async def _index_photo_phashes(conn, items: list[dict], media_dir: Path) -> None:
    """给刚落库的图片补感知哈希索引（相似图片反查用）。

    刻意做成"尽力而为"：这一步失败绝不能影响归档本身，故整体吞掉异常只记日志。
    也顺带补上此前复用的 cached_items——旧归档的图片因此会随重跑逐步建好索引。
    """
    targets = [
        (it["sha256"], media_dir.parent / it["file_path"])
        for it in items
        if it["media_type"] == "photo" and phash.is_indexable(it["file_path"])
    ]
    if not targets:
        return
    done = db.indexed_phashes(conn, [sha for sha, _ in targets])
    pending = [(sha, p) for sha, p in targets if sha not in done]
    if not pending:
        return
    # 解码是 CPU 密集的，放工作线程；但 sqlite 连接默认 check_same_thread=True，
    # 不能跨线程用，所以只有计算进线程，写库仍回到事件循环线程
    pairs = await asyncio.to_thread(phash.compute_many, pending)
    if pairs:
        db.save_phashes(conn, pairs)


@dataclass
class DuplicateHit:
    sha256: str
    other_canonical_url: str | None
    other_key: str
    # 已经把这份新下载的文件换成指向上面的已有文件的硬链接，故磁盘上没有多出字节
    shared: bool = False


@dataclass
class ArchiveResult:
    key: str
    status: str  # ok | no_media | deleted | failed | already
    canonical_url: str | None = None
    photos: int = 0
    videos: int = 0
    new_files: int = 0
    duplicates: list[DuplicateHit] = field(default_factory=list)
    detail: str | None = None

    @property
    def done_before(self) -> bool:
        return self.status.startswith("already")


def _already_result(conn, key: str) -> ArchiveResult | None:
    """该键已处理完则返回对应结果，否则 None（deleted / failed 会重新抓取）。

    只有真正下完媒体并算过哈希的 ok 才回 already；no_media 原样回报，不能对
    用户说「已归档过」——它们没有落盘任何媒体。
    """
    prev = db.get_processed(conn, key)
    if not prev or prev["status"] not in _DONE_STATUSES:
        return None
    status = prev["status"]
    if status == "no_media":
        return ArchiveResult(
            key=key, status="no_media", canonical_url=prev["canonical_url"])
    return ArchiveResult(
        key=key, status="already", canonical_url=prev["canonical_url"],
        detail="已归档，跳过")


def _share_existing_file(rows, path: Path, media_root: Path) -> str | None:
    """把 path 换成指向「同内容、别处已有」那个文件的硬链接，返回复用的相对路径。

    返回 None 表示没换成（没有可用目标，或文件系统不支持/跨设备），此时 path 原封
    不动仍是独立的完整副本——绝不留下指向空气的路径。

    内容哈希只有把字节下下来才算得出来，所以「拦截重复」只能发生在这一步：下载
    省不掉（事前唯一能拦的是「整条帖子已归档」与「是转发帖」那两条短路），但可以
    不必再留一份字节。硬链接让两个帖子各自的名字都指向同一份数据，unarchive 按
    link_to_hashes 里的路径逐个删名字，删掉一个另一个照旧可读。
    """
    for row in rows:
        other = media_root / row["file_path"]
        try:
            if not other.exists() or other.samefile(path):
                continue
        except OSError:
            continue
        # 先建在临时名字上再原子换过去：中途失败也还是原来那份独立副本
        tmp = path.with_name(path.name + ".link")
        try:
            os.link(other, tmp)
            os.replace(tmp, path)
        except OSError as e:
            logger.warning("复用 %s 的同一份数据失败，保留独立副本: %s",
                           row["file_path"], e)
            try:
                tmp.unlink()
            except OSError:
                pass
            continue
        return str(row["file_path"])
    return None


async def archive_post(
    client: httpx.AsyncClient,
    conn,
    target: PostRef | str,
    *,
    media_dir: Path = MEDIA_DIR,
    on_progress: Optional[ProgressCallback] = None,
) -> ArchiveResult:
    """归档一条帖子。target 可以是 PostRef，也可以是一段含链接的文本。"""
    if isinstance(target, str):
        ref = sources.extract_one(target)
        if ref is None:
            return ArchiveResult(
                key="", status="failed",
                detail=f"无法从输入中解析出支持的帖子链接: {target!r}")
    else:
        ref = target

    hit = _already_result(conn, ref.key)
    if hit is not None:
        return hit

    try:
        info = await sources.fetch(client, ref, on_progress=on_progress)
    except PostDeleted as e:
        detail = _error_detail(e)
        db.mark_status(conn, key=ref.key, source_url=ref.url,
                       status="deleted", detail=detail)
        return ArchiveResult(key=ref.key, status="deleted", detail=detail)
    except FetchFailed as e:
        detail = _error_detail(e)
        db.mark_status(conn, key=ref.key, source_url=ref.url,
                       status="failed", detail=detail)
        return ArchiveResult(key=ref.key, status="failed", detail=detail)
    except httpx.HTTPError as e:
        detail = f"{type(e).__name__}: {e}"
        db.mark_status(conn, key=ref.key, source_url=ref.url,
                       status="failed", detail=detail)
        return ArchiveResult(key=ref.key, status="failed", detail=detail)
    _report(on_progress, ProgressEvent(stage="fetch_ok", what=f"抓取 {ref.key}"))

    # 转发帖：请求的 key 是「转发」的 id，内容却是被转发的原帖的。
    # 若照请求的 id 入库，同一份媒体会以两个 key 各落一份、库里多一条重复记录、
    # 磁盘上多一份文件——故改按内容真正的归属归档。
    # info 本来就是原帖的数据，直接复用，不再多抓一次。
    # 只在来源明确报告「这是转发」时才动（info.is_repost），免得把别处的
    # canonical_url 差异（如 Bluesky 用 DID 请求时返回 handle）也当成重定向。
    redirect = (sources.extract_one(info.canonical_url)
                if info.is_repost and info.canonical_url else None)
    if redirect is not None and redirect.key != ref.key:
        logger.info("%s 是转发帖，改按被转发的原帖 %s 归档", ref.key, redirect.key)
        ref = redirect
        hit = _already_result(conn, ref.key)
        if hit is not None:
            return hit

    if not info.media:
        db.mark_status(conn, key=ref.key, source_url=ref.url, status="no_media")
        return ArchiveResult(key=ref.key, status="no_media",
                             canonical_url=info.canonical_url)

    # 上次可能因部分媒体下载失败而中断，已落盘的条目直接复用，避免重复文件
    cached_items = {
        row["media_index"]: row
        for row in conn.execute(
            "SELECT * FROM link_to_hashes WHERE tweet_id = ?", (ref.key,)
        )
    }

    total = len(info.media)
    entries: list[tuple[MediaItem, object | None]] = []
    for m in info.media:
        cached = cached_items.get(m.index)
        if cached and (media_dir.parent / cached["file_path"]).exists():
            entries.append((m, cached))
        else:
            entries.append((m, None))

    pending_count = sum(1 for _, c in entries if c is None)
    dest_dir = allocate_bucket(media_dir, pending_count, MEDIA_FILES_PER_DIR)

    items: list[dict] = []
    duplicates: list[DuplicateHit] = []
    photos = videos = new_files = 0

    for m, cached in entries:
        fresh = None
        if cached is not None:
            digest, rel_path = cached["sha256"], cached["file_path"]
        else:
            stem = ref.stem if total == 1 else f"{ref.stem}_{m.index + 1}"
            _report(on_progress, ProgressEvent(
                stage="download_start", what=f"媒体 {m.index + 1}/{total}"))
            try:
                if m.hls:
                    dl = await download_hls(
                        client, m.url, dest_dir, stem, on_progress=on_progress)
                else:
                    dl = await download_media(
                        client, m.url, dest_dir, stem + m.ext,
                        on_progress=on_progress)
            except DownloadFailed as e:
                # 单个媒体失败：已下载的不浪费，但状态必须与已下条目同事务落成
                # failed——绝不能先写 ok 再补改，否则中途退出会留下虚假归档
                detail = f"media[{m.index}] {e}"
                if items:
                    db.save_archive(conn, key=ref.key, source_url=ref.url,
                                    canonical_url=info.canonical_url,
                                    items=items, status="failed", detail=detail)
                else:
                    db.mark_status(conn, key=ref.key, source_url=ref.url,
                                   status="failed", detail=detail)
                return ArchiveResult(
                    key=ref.key, status="failed",
                    canonical_url=info.canonical_url,
                    photos=photos, videos=videos, new_files=new_files,
                    detail=f"媒体 {m.index} 下载失败: {e}",
                )
            digest = dl.sha256
            rel_path = str(dl.file_path.relative_to(media_dir.parent))
            new_files += 1
            fresh = dl.file_path

        # 同内容此前是否已在别的帖子（别的来源也算）落过盘，查一次给两处用
        others = db.lookup_hash_sources(conn, digest, ref.key)
        shared = False
        if fresh is not None and others:
            reused = _share_existing_file(others, fresh, media_dir.parent)
            if reused is not None:
                shared = True
                logger.info("%s 的媒体 %d 与 %s 内容相同，改为共用同一份文件",
                            ref.key, m.index, reused)

        items.append({
            "media_index": m.index,
            "file_path": rel_path,
            "sha256": digest,
            "media_type": m.media_type,
        })
        if m.media_type == "photo":
            photos += 1
        else:
            videos += 1
        for row in others:
            duplicates.append(DuplicateHit(
                sha256=digest,
                other_canonical_url=row["canonical_url"],
                other_key=row["tweet_id"],
                shared=shared,
            ))

    db.save_archive(conn, key=ref.key, source_url=ref.url,
                    canonical_url=info.canonical_url, items=items)
    # 索引建在归档之后，且失败不影响归档结果
    try:
        await _index_photo_phashes(conn, items, media_dir)
    except Exception:
        logger.exception("为 %s 建感知哈希索引失败（不影响本次归档）", ref.key)
    return ArchiveResult(
        key=ref.key, status="ok", canonical_url=info.canonical_url,
        photos=photos, videos=videos, new_files=new_files,
        duplicates=duplicates,
    )


@dataclass
class UnarchiveResult:
    key: str
    status: str  # ok | not_found | failed
    media_files: int = 0
    missing_files: int = 0
    detail: str | None = None


def unarchive_post(
    conn,
    key: str,
    *,
    media_dir: Path = MEDIA_DIR,
) -> UnarchiveResult:
    """移除一条帖子的数据库记录并删除其媒体文件。

    媒体文件名按帖子键生成且带来源前缀，不会与其他帖子共享，故可按 link_to_hashes
    里的路径逐个删除；无论文件是否删除成功，DB 记录都移除，失败只记入 detail。
    """
    rows = db.get_post_media(conn, key)
    if not rows and db.get_processed(conn, key) is None:
        return UnarchiveResult(key=key, status="not_found")

    removed = missing = 0
    failures: list[str] = []
    for row in rows:
        path = media_dir.parent / row["file_path"]
        if not path.exists():
            missing += 1
            continue
        try:
            path.unlink()
            removed += 1
        except OSError as e:
            failures.append(f"{path.name}: {e}")

    db.delete_post(conn, key)
    return UnarchiveResult(
        key=key, status="ok",
        media_files=removed, missing_files=missing,
        detail="; ".join(failures) if failures else None,
    )


__all__ = [
    "ArchiveResult", "DuplicateHit", "UnarchiveResult", "archive_post",
    "unarchive_post",
]
