"""Bluesky（AT Protocol）客户端：帖子链接 -> 媒体元数据。

图片取作者 PDS 上的原始 blob（com.atproto.sync.getBlob）：cdn.bsky.app 的
feed_fullsize 虽然保持分辨率，但会把图片重新编码（默认 WebP），拿不到原图；
PDS 地址从 DID 文档里查，按 DID 缓存，故每条帖子至多多一次请求。

视频只有 HLS（playlist.m3u8），交给 downloader.download_hls 拉全部分片再拼接。

入库键与媒体文件名带短前缀 bsky（见 PostRef）。
"""

from __future__ import annotations

import re
from typing import Optional
from urllib.parse import quote

import httpx

from .http import fetch_json
from .models import FetchFailed, MediaItem, PostDeleted, PostInfo, PostRef
from .progress import ProgressCallback

SOURCE = "bluesky"

API_BASE = "https://public.api.bsky.app/xrpc"
PLC_DIRECTORY = "https://plc.directory"
CDN_BASE = "https://cdn.bsky.app/img/feed_fullsize/plain"
POST_TYPE = "app.bsky.feed.post"

_WEB_RE = re.compile(r"bsky\.app/profile/([^\s/?#]+)/post/([A-Za-z0-9]+)")
_AT_RE = re.compile(r"at://([^\s/?#]+)/app\.bsky\.feed\.post/([A-Za-z0-9]+)")

_EXT_BY_MIME = {
    "image/jpeg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
    "image/avif": ".avif",
}
# cdn.bsky.app 不带后缀时由服务端挑编码；显式指定才与记录里的 mimeType 对得上
_CDN_SUFFIX = {"image/jpeg": "@jpeg", "image/png": "@png"}

# DID -> PDS 地址：DID 文档基本不变，缓存以免每条帖子都查一次 plc.directory
_PDS_CACHE: dict[str, str] = {}


def _ref(authority: str, rkey: str) -> PostRef:
    """authority 是 handle 或 DID（bsky.app 链接给 handle，at:// 链接可能给 DID）。"""
    safe = re.sub(r"[^A-Za-z0-9._-]", "_", authority)[:40]
    return PostRef(
        source=SOURCE,
        key=f"bsky:{authority}/{rkey}",
        stem=f"bsky_{safe}_{rkey}",
        arg=f"at://{authority}/{POST_TYPE}/{rkey}",
        url=f"https://bsky.app/profile/{authority}/post/{rkey}",
    )


def find_all(text: str) -> list[tuple[int, PostRef]]:
    out = [(m.start(), _ref(m.group(1), m.group(2))) for m in _WEB_RE.finditer(text)]
    out += [(m.start(), _ref(m.group(1), m.group(2))) for m in _AT_RE.finditer(text)]
    return out


async def _resolve_pds(
    client: httpx.AsyncClient, did: str,
    on_progress: Optional[ProgressCallback] = None,
) -> str:
    """查 DID 文档，取出该账号 PDS 的地址。"""

    def _classify(resp: httpx.Response, data: dict) -> None:
        if isinstance(data, dict) and isinstance(data.get("service"), list):
            return
        raise FetchFailed(f"DID 文档异常（HTTP {resp.status_code}）")

    if did.startswith("did:web:"):
        doc_url = f"https://{did[len('did:web:'):]}/.well-known/did.json"
    else:
        doc_url = f"{PLC_DIRECTORY}/{quote(did, safe='')}"

    data = await fetch_json(client, doc_url, classify=_classify,
                            what=f"解析 {did} 的 PDS",
                            on_progress=on_progress)
    for svc in data.get("service") or []:
        if svc.get("id") == "#atproto_pds" and svc.get("serviceEndpoint"):
            endpoint = str(svc["serviceEndpoint"]).rstrip("/")
            _PDS_CACHE[did] = endpoint
            return endpoint
    raise FetchFailed(f"DID 文档中没有 atproto_pds 服务: {did}")


def _unwrap_view(view: dict) -> dict:
    """recordWithMedia 把真正的媒体视图放在 media 字段里。"""
    if str(view.get("$type", "")).endswith("recordWithMedia#view"):
        return view.get("media") or {}
    return view


def _unwrap_record(record: dict) -> dict:
    if str(record.get("$type", "")).endswith("recordWithMedia"):
        return record.get("media") or {}
    return record


def _expects_media(record_embed: dict) -> bool:
    """记录里声明了图片/视频（说明这条帖子本该有媒体）。"""
    t = str(record_embed.get("$type", ""))
    if t.endswith("recordWithMedia"):
        return _expects_media(record_embed.get("media") or {})
    return t.endswith(".embed.images") or t.endswith(".embed.video")


def _image_specs(view: dict, record: dict) -> list[tuple[str | None, str | None, str]]:
    """[(blob cid, mimeType, cdn 链接)]；记录与视图对不上时 cid/mime 可能为空。"""
    vimgs = view.get("images") or []
    rmedia = record.get("images") or []
    specs = []
    for i, vi in enumerate(vimgs):
        cid = mime = None
        if i < len(rmedia):
            blob = rmedia[i].get("image") or {}
            cid = (blob.get("ref") or {}).get("$link")
            mime = blob.get("mimeType")
        specs.append((cid, mime, vi.get("fullsize") or vi.get("thumb") or ""))
    return specs


def _classify_thread(resp: httpx.Response, data: dict) -> None:
    thread = data.get("thread")
    if isinstance(thread, dict):
        if isinstance(thread.get("post"), dict):
            return
        t = str(thread.get("$type", ""))
        if t.endswith("#blockedPost") or t.endswith("#notFoundPost"):
            raise PostDeleted(f"bluesky 帖子不可见（{t.rsplit('#', 1)[-1]}）")
    if resp.status_code == 429:
        raise FetchFailed("rate-limited by Bluesky (429)")
    if 400 <= resp.status_code < 500:
        raise PostDeleted(
            f"bluesky {data.get('error') or resp.status_code}: {data.get('message', '')}")
    raise FetchFailed(f"unexpected response HTTP {resp.status_code}: {data}")


async def fetch(
    client: httpx.AsyncClient,
    ref: PostRef,
    *,
    on_progress: Optional[ProgressCallback] = None,
) -> PostInfo:
    data = await fetch_json(
        client, f"{API_BASE}/app.bsky.feed.getPostThread",
        params={"uri": ref.arg, "depth": "0"},
        classify=_classify_thread, what=f"抓取 {ref.key}",
        on_progress=on_progress,
    )
    post = data["thread"]["post"]
    author = post.get("author") or {}
    did = author.get("did") or ""
    authority = ref.arg[len("at://"):].split("/", 1)[0]
    handle = author.get("handle") or authority
    rkey = ref.arg.rsplit("/", 1)[-1]

    raw_embed = (post.get("record") or {}).get("embed") or {}
    view = _unwrap_view(post.get("embed") or {})
    record = _unwrap_record(raw_embed)

    items: list[MediaItem] = []
    vtype = str(view.get("$type", ""))
    if vtype.endswith("images#view"):
        specs = _image_specs(view, record)
        pds = (await _resolve_pds(client, did, on_progress=on_progress)
               if did and any(s[0] for s in specs) else None)
        for cid, mime, fallback in specs:
            mime = mime or ""
            if cid and pds:
                url = (f"{pds}/xrpc/com.atproto.sync.getBlob"
                       f"?did={quote(did, safe='')}&cid={cid}")
            elif fallback:
                url = fallback + _CDN_SUFFIX.get(mime, "")
            else:
                continue
            items.append(MediaItem(index=len(items), media_type="photo", url=url,
                                   ext=_EXT_BY_MIME.get(mime, ".jpg")))
    elif vtype.endswith("video#view") and view.get("playlist"):
        items.append(MediaItem(index=0, media_type="video", url=view["playlist"],
                               ext=".ts", hls=True))

    if not items and _expects_media(raw_embed):
        # 视图还没水合（视频刚发出来还在转码时常见）。若当作 no_media 入库，
        # 这条会被永久跳过，故按可重试失败处理，稍后重跑还能补上。
        raise FetchFailed("bluesky 帖子声明了媒体但视图里没有，可能仍在转码")

    return PostInfo(
        canonical_url=f"https://bsky.app/profile/{handle}/post/{rkey}",
        media=items,
    )
