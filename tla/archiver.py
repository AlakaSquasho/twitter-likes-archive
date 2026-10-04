"""归档编排：来源链接/引用 → API → 下载 → 入库。backfill 与 bot 共用此入口。"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from pathlib import Path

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

logger = logging.getLogger("tla.archiver")

# 这些状态视为"已完成"，重跑直接跳过（幂等）
_DONE_STATUSES = {"ok", "no_media", "deleted"}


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


@dataclass
class ArchiveResult:
    key: str
    status: str  # ok | no_media | deleted | failed | already | already_deleted
    canonical_url: str | None = None
    photos: int = 0
    videos: int = 0
    new_files: int = 0
    duplicates: list[DuplicateHit] = field(default_factory=list)
    detail: str | None = None

    @property
    def done_before(self) -> bool:
        return self.status.startswith("already")


async def archive_post(
    client: httpx.AsyncClient,
    conn,
    target: PostRef | str,
    *,
    media_dir: Path = MEDIA_DIR,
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

    prev = db.get_processed(conn, ref.key)
    if prev and prev["status"] in _DONE_STATUSES:
        st = ("already_deleted" if prev["status"] == "deleted"
              else "already")
        return ArchiveResult(
            key=ref.key, status=st, canonical_url=prev["canonical_url"],
            detail="已归档，跳过",
        )

    try:
        info = await sources.fetch(client, ref)
    except PostDeleted as e:
        db.mark_status(conn, key=ref.key, source_url=ref.url,
                       status="deleted", detail=str(e))
        return ArchiveResult(key=ref.key, status="deleted", detail=str(e))
    except FetchFailed as e:
        db.mark_status(conn, key=ref.key, source_url=ref.url,
                       status="failed", detail=str(e))
        return ArchiveResult(key=ref.key, status="failed", detail=str(e))
    except httpx.HTTPError as e:
        detail = f"{type(e).__name__}: {e}"
        db.mark_status(conn, key=ref.key, source_url=ref.url,
                       status="failed", detail=detail)
        return ArchiveResult(key=ref.key, status="failed", detail=detail)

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
        if cached is not None:
            digest, rel_path = cached["sha256"], cached["file_path"]
        else:
            stem = ref.stem if total == 1 else f"{ref.stem}_{m.index + 1}"
            try:
                if m.hls:
                    dl = await download_hls(client, m.url, dest_dir, stem)
                else:
                    dl = await download_media(client, m.url, dest_dir, stem + m.ext)
            except DownloadFailed as e:
                # 单个媒体失败：已下载的不浪费，记录 failed 以便重跑补齐
                if items:
                    db.save_archive(conn, key=ref.key, source_url=ref.url,
                                    canonical_url=info.canonical_url,
                                    items=items)
                db.mark_status(conn, key=ref.key, source_url=ref.url,
                               status="failed", detail=f"media[{m.index}] {e}")
                return ArchiveResult(
                    key=ref.key, status="failed",
                    canonical_url=info.canonical_url,
                    photos=photos, videos=videos, new_files=new_files,
                    detail=f"媒体 {m.index} 下载失败: {e}",
                )
            digest = dl.sha256
            rel_path = str(dl.file_path.relative_to(media_dir.parent))
            new_files += 1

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
        for row in db.lookup_hash_sources(conn, digest, ref.key):
            duplicates.append(DuplicateHit(
                sha256=digest,
                other_canonical_url=row["canonical_url"],
                other_key=row["tweet_id"],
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
