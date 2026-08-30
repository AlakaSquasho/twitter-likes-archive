"""归档编排：链接 → API → 下载 → 入库。backfill 与 bot 共用此入口。"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from . import db
from .config import MEDIA_DIR, MEDIA_FILES_PER_DIR
from .downloader import DownloadFailed, allocate_bucket, download_media
from .fxtwitter import FetchFailed, MediaItem, TweetDeleted, extract_tweet_id, fetch_tweet

# 这些状态视为"已完成"，重跑直接跳过（幂等）
_DONE_STATUSES = {"ok", "no_media", "deleted"}

_STATUS_RE = re.compile(r"(?:twitter|x)\.com/(?:[^\s/?#]+/)*status/(\d{1,25})")


@dataclass
class DuplicateHit:
    sha256: str
    other_canonical_url: str | None
    other_tweet_id: str


@dataclass
class ArchiveResult:
    tweet_id: str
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


async def archive_tweet(
    client: httpx.AsyncClient,
    conn,
    raw_input: str,
    *,
    media_dir: Path = MEDIA_DIR,
) -> ArchiveResult:
    tweet_id = extract_tweet_id(raw_input)
    if not tweet_id:
        return ArchiveResult(tweet_id="", status="failed",
                             detail=f"无法从输入中解析推文 ID: {raw_input!r}")

    source_url = f"https://x.com/i/web/status/{tweet_id}"

    prev = db.get_processed(conn, tweet_id)
    if prev and prev["status"] in _DONE_STATUSES:
        st = ("already_deleted" if prev["status"] == "deleted"
              else "already")
        return ArchiveResult(
            tweet_id=tweet_id, status=st, canonical_url=prev["canonical_url"],
            detail="已归档，跳过",
        )

    try:
        info = await fetch_tweet(client, tweet_id)
    except TweetDeleted as e:
        db.mark_status(conn, tweet_id=tweet_id, source_url=source_url,
                       status="deleted", detail=str(e))
        return ArchiveResult(tweet_id=tweet_id, status="deleted", detail=str(e))
    except FetchFailed as e:
        db.mark_status(conn, tweet_id=tweet_id, source_url=source_url,
                       status="failed", detail=str(e))
        return ArchiveResult(tweet_id=tweet_id, status="failed", detail=str(e))
    except httpx.HTTPError as e:
        detail = f"{type(e).__name__}: {e}"
        db.mark_status(conn, tweet_id=tweet_id, source_url=source_url,
                       status="failed", detail=detail)
        return ArchiveResult(tweet_id=tweet_id, status="failed", detail=detail)

    if not info.media:
        db.mark_status(conn, tweet_id=tweet_id, source_url=source_url,
                       status="no_media")
        return ArchiveResult(tweet_id=tweet_id, status="no_media",
                             canonical_url=info.canonical_url)

    # 上次可能因部分媒体下载失败而中断，已落盘的条目直接复用，避免重复文件
    cached_items = {
        row["media_index"]: row
        for row in conn.execute(
            "SELECT * FROM link_to_hashes WHERE tweet_id = ?", (tweet_id,)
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
            stem = tweet_id if total == 1 else f"{tweet_id}_{m.index + 1}"
            try:
                dl = await download_media(client, m.url, dest_dir, stem + m.ext)
            except DownloadFailed as e:
                # 单个媒体失败：已下载的不浪费，记录 failed 以便重跑补齐
                if items:
                    db.save_archive(conn, tweet_id=tweet_id,
                                    source_url=source_url,
                                    canonical_url=info.canonical_url,
                                    items=items)
                db.mark_status(conn, tweet_id=tweet_id, source_url=source_url,
                               status="failed", detail=f"media[{m.index}] {e}")
                return ArchiveResult(
                    tweet_id=tweet_id, status="failed",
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
        for row in db.lookup_hash_sources(conn, digest, tweet_id):
            duplicates.append(DuplicateHit(
                sha256=digest,
                other_canonical_url=row["canonical_url"],
                other_tweet_id=row["tweet_id"],
            ))

    db.save_archive(conn, tweet_id=tweet_id, source_url=source_url,
                    canonical_url=info.canonical_url, items=items)
    return ArchiveResult(
        tweet_id=tweet_id, status="ok", canonical_url=info.canonical_url,
        photos=photos, videos=videos, new_files=new_files,
        duplicates=duplicates,
    )


def dedupe_ids(ids: list[str]) -> list[str]:
    seen: set[str] = set()
    out = []
    for tid in ids:
        if tid not in seen:
            seen.add(tid)
            out.append(tid)
    return out


@dataclass
class UnarchiveResult:
    tweet_id: str
    status: str  # ok | not_found | failed
    media_files: int = 0
    missing_files: int = 0
    detail: str | None = None


def unarchive_tweet(
    conn,
    tweet_id: str,
    *,
    media_dir: Path = MEDIA_DIR,
) -> UnarchiveResult:
    """移除一条推文的数据库记录并删除其媒体文件。

    媒体文件名按 tweet_id 生成，不会与其他推文共享，故可按 link_to_hashes
    里的路径逐个删除；无论文件是否删除成功，DB 记录都移除，失败只记入 detail。
    """
    rows = db.get_tweet_media(conn, tweet_id)
    if not rows and db.get_processed(conn, tweet_id) is None:
        return UnarchiveResult(tweet_id=tweet_id, status="not_found")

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

    db.delete_tweet(conn, tweet_id)
    return UnarchiveResult(
        tweet_id=tweet_id, status="ok",
        media_files=removed, missing_files=missing,
        detail="; ".join(failures) if failures else None,
    )


def extract_all_ids(text: str) -> list[str]:
    """提取文本中出现的全部状态 ID（bot 一条消息可能含多条链接）。"""
    return _STATUS_RE.findall(text)


__all__ = [
    "ArchiveResult", "DuplicateHit", "UnarchiveResult", "archive_tweet",
    "dedupe_ids", "extract_all_ids", "extract_tweet_id", "unarchive_tweet",
]
