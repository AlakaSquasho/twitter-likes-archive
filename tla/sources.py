"""来源分发：文本 -> PostRef，以及按来源抓取帖子媒体。

新增一个来源只需写一个模块（提供 SOURCE / find_all / fetch），在这里登记即可，
archiver、bot、backfill 都不用改。
"""

from __future__ import annotations

from typing import Optional

import httpx

from . import bluesky, e621, fxtwitter
from .models import PostInfo, PostRef
from .progress import ProgressCallback

_SOURCES = (fxtwitter, bluesky, e621)
_FETCHERS = {mod.SOURCE: mod.fetch for mod in _SOURCES}


def dedupe_refs(refs: list[PostRef]) -> list[PostRef]:
    seen: set[str] = set()
    out: list[PostRef] = []
    for r in refs:
        if r.key not in seen:
            seen.add(r.key)
            out.append(r)
    return out


def extract_refs(text: str) -> list[PostRef]:
    """提取文本中出现的全部帖子引用，按出现顺序排列并去重。

    bot 一条消息可能含多条链接，故按位置排序而非按来源分组。位置相同的
    保持来源登记顺序（sort 稳定）。
    """
    found: list[tuple[int, PostRef]] = []
    for mod in _SOURCES:
        found.extend(mod.find_all(text))
    found.sort(key=lambda pair: pair[0])
    return dedupe_refs([ref for _, ref in found])


def extract_one(text: str) -> PostRef | None:
    """提取单个引用；整段就是一个裸推文 ID 时也认（/unarchive 与 backfill 的兜底）。"""
    refs = extract_refs(text)
    if refs:
        return refs[0]
    return fxtwitter.bare_ref(text)


async def fetch(
    client: httpx.AsyncClient,
    ref: PostRef,
    *,
    on_progress: Optional[ProgressCallback] = None,
) -> PostInfo:
    return await _FETCHERS[ref.source](client, ref, on_progress=on_progress)


__all__ = [
    "PostRef", "dedupe_refs", "extract_one", "extract_refs", "fetch",
]
