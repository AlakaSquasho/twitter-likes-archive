"""FxTwitter API 客户端：tweet id -> 媒体元数据。"""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass

import httpx

from .config import HTTP_TIMEOUT, USER_AGENT

logger = logging.getLogger("tla.fxtwitter")

API_BASE = "https://api.fxtwitter.com/status"

_ID_RE = re.compile(r"(?:twitter|x)\.com/(?:[^\s/?#]+/)*status/(\d{1,25})")
_BARE_ID_RE = re.compile(r"\s*(\d{1,25})\s*")


class FetchFailed(Exception):
    """暂时性失败（网络 / 限流 / 未知响应），可重试。"""


class TweetDeleted(Exception):
    """帖子不存在、已删除、作者被冻结或受保护，重试无意义。"""


@dataclass
class MediaItem:
    index: int          # 在帖子内的位置，0 起
    media_type: str     # photo | video | gif
    url: str
    ext: str            # 含点，如 ".jpg" / ".mp4"


@dataclass
class TweetInfo:
    tweet_id: str
    screen_name: str
    canonical_url: str
    media: list[MediaItem]


def extract_tweet_id(text: str) -> str | None:
    """从任意文本中提取第一个状态 ID；支持完整链接或裸 ID。"""
    m = _ID_RE.search(text)
    if m:
        return m.group(1)
    m = _BARE_ID_RE.fullmatch(text)
    return m.group(1) if m else None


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


def parse_response(tweet_id: str, data: dict) -> TweetInfo:
    """解析 FxTwitter 响应。返回 None 表示帖子无媒体。"""
    code = data.get("code")
    tweet = data.get("tweet")
    if not isinstance(tweet, dict):
        if code == 429:
            raise FetchFailed("rate-limited by FxTwitter (429)")
        if code == 404 or (isinstance(code, int) and 400 <= code < 500):
            raise TweetDeleted(f"HTTP-ish code {code}: {data.get('message', 'not found')}")
        raise FetchFailed(f"unexpected response code={code} message={data.get('message')!r}")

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

    canonical_url = f"https://x.com/{screen_name}/status/{tweet.get('id', tweet_id)}"
    return TweetInfo(
        tweet_id=str(tweet.get("id", tweet_id)),
        screen_name=screen_name,
        canonical_url=canonical_url,
        media=items,
    )


RETRY_ATTEMPTS = 3
# 单次请求的硬性上限。httpx 的 timeout 只覆盖连接/读写各阶段，且是“两次收到
# 数据之间的间隔”——DNS 解析在独立线程里进行、完全不受其约束。解析卡住或
# 服务器持续慢速送数据时，await 可以永不返回且不抛异常，表现就是 bot 进程
# 与事件循环都正常、却对消息毫无反应。故对整个请求再加一层硬超时。
FETCH_TIMEOUT = 20.0


async def fetch_tweet(client: httpx.AsyncClient, tweet_id: str) -> TweetInfo:
    """获取帖子元数据。暂时性失败自动重试（指数退避）；已删除等永久失败立即抛出。"""
    delay = 2.0
    last_err: Exception = FetchFailed("unreachable")
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            try:
                resp = await asyncio.wait_for(
                    client.get(f"{API_BASE}/{tweet_id}"), timeout=FETCH_TIMEOUT)
            except asyncio.TimeoutError as e:
                raise FetchFailed(
                    f"请求超过 {FETCH_TIMEOUT:.0f}s 未返回（DNS 未解析或连接无响应）"
                ) from e
            try:
                data = resp.json()
            except ValueError as e:
                raise FetchFailed(
                    f"non-JSON response (HTTP {resp.status_code})") from e
            return parse_response(tweet_id, data)
        except TweetDeleted:
            raise
        except FetchFailed as e:
            last_err = e
        except httpx.HTTPError as e:
            last_err = FetchFailed(f"{type(e).__name__}: {e}")
        if attempt < RETRY_ATTEMPTS:
            logger.warning("抓取 %s 失败（%s），%.1fs 后重试", tweet_id, last_err, delay)
            await asyncio.sleep(delay)
            delay *= 2
    raise last_err


def make_client() -> httpx.AsyncClient:
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    return httpx.AsyncClient(timeout=HTTP_TIMEOUT, headers=headers, follow_redirects=True)
