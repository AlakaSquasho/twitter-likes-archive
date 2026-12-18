"""e621 客户端：帖子链接 -> 媒体元数据。

公开接口无需登录，但官方要求 User-Agent 能标识身份并留联系方式（见 .env 的
USER_AGENT），且限速约每秒 1 次——backfill 的 DELAY_SECONDS 已足够宽裕。
post.file.url 就是原图/原视频直链。

入库键与媒体文件名带前缀 e621（见 PostRef）。e926 是 e621 的安全内容镜像，
帖子 ID 是同一套，故一并识别、统一按 e621 抓取。
"""

from __future__ import annotations

import re
from typing import Optional

import httpx

from .http import fetch_json
from .models import FetchFailed, MediaItem, PostDeleted, PostInfo, PostRef

from .progress import ProgressCallback

SOURCE = "e621"

API_BASE = "https://e621.net/posts"

_RE = re.compile(r"(?:e621|e926)\.net/posts/(\d+)")
_VIDEO_EXTS = {"webm", "mp4", "swf"}


def _ref(post_id: str) -> PostRef:
    return PostRef(
        source=SOURCE,
        key=f"e621:{post_id}",
        stem=f"e621_{post_id}",
        arg=post_id,
        url=f"https://e621.net/posts/{post_id}",
    )


def find_all(text: str) -> list[tuple[int, PostRef]]:
    return [(m.start(), _ref(m.group(1))) for m in _RE.finditer(text)]


def _classify(resp: httpx.Response, data: dict) -> None:
    if isinstance(data.get("post"), dict):
        return
    reason = data.get("reason") or data.get("message") or "not found"
    if resp.status_code == 429:
        raise FetchFailed("rate-limited by e621 (429)")
    # 403 也可能是 User-Agent 被拦（那样每个请求都 403），当成 deleted 会把整批
    # 帖子永久标成已删除，故只认 404 / success=false 为永久失败
    if resp.status_code == 404 or data.get("success") is False:
        raise PostDeleted(f"e621 HTTP {resp.status_code}: {reason}")
    raise FetchFailed(f"e621 HTTP {resp.status_code}: {reason}")


async def fetch(
    client: httpx.AsyncClient,
    ref: PostRef,
    *,
    on_progress: Optional[ProgressCallback] = None,
) -> PostInfo:
    data = await fetch_json(
        client, f"{API_BASE}/{ref.arg}.json",
        classify=_classify, what=f"抓取 {ref.key}",
        on_progress=on_progress,
    )
    post = data["post"]
    if (post.get("flags") or {}).get("deleted"):
        raise PostDeleted("e621 帖子已删除")

    f = post.get("file") or {}
    url = f.get("url")
    items: list[MediaItem] = []
    if url:
        # ext 可能为 null（个别帖子没存扩展名），退回 jpg
        ext = "." + str(f.get("ext") or "jpg").lower()
        if ext == ".gif":
            mtype = "gif"
        elif ext.lstrip(".") in _VIDEO_EXTS:
            mtype = "video"
        else:
            mtype = "photo"
        items.append(MediaItem(index=0, media_type=mtype, url=url, ext=ext))

    return PostInfo(
        canonical_url=f"https://e621.net/posts/{post.get('id', ref.arg)}",
        media=items,
    )
