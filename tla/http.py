"""共享 HTTP 设施：客户端工厂，以及带硬超时 / 退避重试的 JSON 请求。

三个来源的抓取除了「怎么判定失败」以外完全一样，故重试与超时在这里统一实现，
各来源只提供 classify 回调做错误分类。
"""

from __future__ import annotations

import asyncio
import logging
from typing import Callable

import httpx

from .config import HTTP_TIMEOUT, USER_AGENT
from .models import FetchFailed, PostDeleted, TransientNotFound

logger = logging.getLogger("tla.http")

RETRY_ATTEMPTS = 3
# 上游偶发 404 的额外重试：默认重试 2 次，退避 2s、4s。重试耗尽仍 404 才按
# PostDeleted 定性，避免一次上游抖动就把帖子永久标成已删除（deleted 不再重试）。
NOT_FOUND_RETRIES = 2
NOT_FOUND_RETRY_DELAY = 2.0
# 单次请求的硬性上限。httpx 的 timeout 只覆盖连接/读写各阶段，且是“两次收到
# 数据之间的间隔”——DNS 解析在独立线程里进行、完全不受其约束。解析卡住或
# 服务器持续慢速送数据时，await 可以永不返回且不抛异常，表现就是 bot 进程
# 与事件循环都正常、却对消息毫无反应。故对整个请求再加一层硬超时。
API_TIMEOUT = 20.0

# classify(resp, data)：数据正常返回 None；永久失败抛 PostDeleted；可重试抛 FetchFailed
Classifier = Callable[[httpx.Response, dict], None]


def make_client() -> httpx.AsyncClient:
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    return httpx.AsyncClient(timeout=HTTP_TIMEOUT, headers=headers, follow_redirects=True)


async def _fetch_json_with_retry(
    client: httpx.AsyncClient,
    url: str,
    *,
    classify: Classifier,
    what: str,
    params: dict | None = None,
) -> dict:
    """常规请求重试：暂时性失败按指数退避重试，永久失败立即抛出。"""
    delay = 2.0
    last_err: Exception = FetchFailed("unreachable")
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            try:
                resp = await asyncio.wait_for(
                    client.get(url, params=params), timeout=API_TIMEOUT)
            except asyncio.TimeoutError as e:
                raise FetchFailed(
                    f"请求超过 {API_TIMEOUT:.0f}s 未返回（DNS 未解析或连接无响应）"
                ) from e
            try:
                data = resp.json()
            except ValueError as e:
                raise FetchFailed(
                    f"non-JSON response (HTTP {resp.status_code})") from e
            classify(resp, data)
            return data
        except PostDeleted:
            raise
        except FetchFailed as e:
            last_err = e
        except httpx.HTTPError as e:
            last_err = FetchFailed(f"{type(e).__name__}: {e}")
        if attempt < RETRY_ATTEMPTS:
            logger.warning("%s 失败（%s），%.1fs 后重试", what, last_err, delay)
            await asyncio.sleep(delay)
            delay *= 2
    raise last_err


async def fetch_json(
    client: httpx.AsyncClient,
    url: str,
    *,
    classify: Classifier,
    what: str,
    params: dict | None = None,
) -> dict:
    """GET url 并解析 JSON；暂时性失败自动重试，404 偶发误报额外重试。"""
    for attempt in range(NOT_FOUND_RETRIES + 1):
        try:
            return await _fetch_json_with_retry(
                client, url, classify=classify, what=what, params=params)
        except TransientNotFound as e:
            if attempt >= NOT_FOUND_RETRIES:
                raise PostDeleted(str(e)) from e
            delay = NOT_FOUND_RETRY_DELAY * (2 ** attempt)
            logger.warning("%s 返回 404（%s），%.1fs 后重试（第 %d/%d 次）",
                           what, e, delay, attempt + 1, NOT_FOUND_RETRIES)
            await asyncio.sleep(delay)
