"""FxTwitter API 客户端：推文 id -> 媒体元数据。

Twitter 的库内键沿用裸数字 ID（与历史数据一致），故 PostRef.key/stem 就是 ID 本身。
"""

from __future__ import annotations

import re
from typing import Optional

import httpx

from .http import fetch_json
from .models import (FetchFailed, MediaItem, PostDeleted, PostInfo, PostRef,
                     TransientNotFound)
from .progress import ProgressCallback

SOURCE = "twitter"

API_BASE = "https://api.fxtwitter.com/status"

_ID_RE = re.compile(r"(?:twitter|x)\.com/(?:[^\s/?#]+/)*status/(\d{1,25})")
_BARE_ID_RE = re.compile(r"\s*(\d{1,25})\s*")


def _ref(tweet_id: str) -> PostRef:
    return PostRef(
        source=SOURCE,
        key=tweet_id,
        stem=tweet_id,
        arg=tweet_id,
        url=f"https://x.com/i/web/status/{tweet_id}",
    )


def find_all(text: str) -> list[tuple[int, PostRef]]:
    """找出文本中出现的所有推文链接（含起始位置，供多来源合并排序）。"""
    return [(m.start(), _ref(m.group(1))) for m in _ID_RE.finditer(text)]


def bare_ref(text: str) -> PostRef | None:
    """整段文本就是一个裸推文 ID 时返回引用（backfill 列表与 /unarchive 的兜底）。"""
    m = _BARE_ID_RE.fullmatch(text)
    return _ref(m.group(1)) if m else None


def _ext_from_url(url: str, media_type: str) -> str:
    path = url.split("?", 1)[0]
    name = path.rsplit("/", 1)[-1]
    if "." in name:
        return "." + name.rsplit(".", 1)[-1].lower()
    return ".mp4" if media_type in ("video", "gif") else ".jpg"


def _photo_url_original(url: str) -> str:
    # pbs.twimg.com 图片确保拿原图
    if "pbs.twimg.com" in url and "name=" not in url:
        sep = "&" if "?" in url else "?"
        return f"{url}{sep}name=orig"
    return url


def _classify(resp: httpx.Response, data: dict) -> None:
    """FxTwitter 无论成败都返回 HTTP 200，错误码在响应体的 code 字段里。"""
    if isinstance(data.get("tweet"), dict):
        return
    code = data.get("code")
    if code == 429:
        raise FetchFailed("rate-limited by FxTwitter (429)")
    if code == 404:
        # FxTwitter 上游偶发 404，帖子可能还在；交给 fetch_json 重试后再定性
        raise TransientNotFound(
            f"HTTP-ish code {code}: {data.get('message', 'not found')}")
    if isinstance(code, int) and 400 <= code < 500:
        raise PostDeleted(f"HTTP-ish code {code}: {data.get('message', 'not found')}")
    raise FetchFailed(f"unexpected response code={code} message={data.get('message')!r}")


def parse_response(data: dict, fallback_id: str) -> PostInfo:
    """解析 FxTwitter 响应。"""
    tweet = data["tweet"]
    author = tweet.get("author") or {}
    screen_name = author.get("screen_name") or "i/web"
    media_obj = tweet.get("media") or {}
    raw_items = media_obj.get("all") or []

    items: list[MediaItem] = []
    for i, it in enumerate(raw_items):
        url = it.get("url") or ""
        mtype = it.get("type") or "photo"
        if not url:
            continue
        if mtype == "photo":
            url = _photo_url_original(url)
        items.append(
            MediaItem(index=i, media_type=mtype, url=url,
                      ext=_ext_from_url(url, mtype))
        )

    canonical_url = f"https://x.com/{screen_name}/status/{tweet.get('id', fallback_id)}"
    # FxTwitter 命中转发时会把整个 status 换成被转发的原帖，只在 reposted_by 里
    # 留下「谁转的」；此时上面的 id 与 canonical_url 都是原帖的，与请求的键不符。
    return PostInfo(canonical_url=canonical_url, media=items,
                    is_repost=bool(tweet.get("reposted_by")))


async def fetch(
    client: httpx.AsyncClient,
    ref: PostRef,
    *,
    on_progress: Optional[ProgressCallback] = None,
) -> PostInfo:
    """获取帖子元数据。暂时性失败自动重试；已删除等永久失败立即抛出。"""
    data = await fetch_json(
        client, f"{API_BASE}/{ref.arg}",
        classify=_classify, what=f"抓取 {ref.key}",
        on_progress=on_progress,
    )
    return parse_response(data, ref.arg)
