"""共享 HTTP 设施：客户端工厂，以及带硬超时 / 退避重试的 JSON 请求。

三个来源的抓取除了「怎么判定失败」以外完全一样，故重试与超时在这里统一实现，
各来源只提供 classify 回调做错误分类。
"""

from __future__ import annotations

import asyncio
import logging
from typing import Callable, Optional

import httpx

from .config import HTTP_TIMEOUT, USER_AGENT
from .models import FetchFailed, PostDeleted, TransientNotFound
from .progress import ProgressCallback, ProgressEvent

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


def _report(on_progress: Optional[ProgressCallback], event: ProgressEvent) -> None:
    if on_progress is not None:
        try:
            on_progress(event)
        except Exception:
            logger.exception("上报抓取进度失败（不影响请求）")


def _response_summary(resp: httpx.Response, body_preview: str = "") -> str:
    """失败时留下可区分的上游信息，不把整份响应或请求头写进日志。"""
    parts = [f"HTTP {resp.status_code}"]
    ctype = resp.headers.get("content-type")
    if ctype:
        parts.append(ctype.split(";", 1)[0][:60])
    for name in ("cf-cache-status", "age", "retry-after"):
        value = resp.headers.get(name)
        if value:
            parts.append(f"{name}={value[:30]}")
    if body_preview:
        parts.append("body=" + " ".join(body_preview.split())[:160])
    return "; ".join(parts)


def _attach_summary(exc: Exception, resp: httpx.Response) -> None:
    if hasattr(exc, "response_summary") and not exc.response_summary:
        exc.response_summary = _response_summary(resp)


async def _fetch_json_with_retry(
    client: httpx.AsyncClient,
    url: str,
    *,
    classify: Classifier,
    what: str,
    params: Optional[dict] = None,
    on_progress: Optional[ProgressCallback] = None,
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
                text = resp.text
                preview = text[:200] if text else ""
                raise FetchFailed(
                    f"non-JSON response (HTTP {resp.status_code})",
                    response_summary=_response_summary(resp, preview),
                ) from e
            try:
                classify(resp, data)
            except (FetchFailed, PostDeleted) as e:
                _attach_summary(e, resp)
                raise
            return data
        except PostDeleted:
            raise
        except FetchFailed as e:
            last_err = e
        except httpx.HTTPError as e:
            last_err = FetchFailed(f"{type(e).__name__}: {e}")
        if attempt < RETRY_ATTEMPTS:
            logger.warning("%s 失败（%s），%.1fs 后重试", what, last_err, delay)
            _report(on_progress, ProgressEvent(
                stage="fetch_retry", what=what, detail=str(last_err),
                attempt=attempt, attempts=RETRY_ATTEMPTS, delay=delay))
            await asyncio.sleep(delay)
            delay *= 2
    raise last_err


async def fetch_json(
    client: httpx.AsyncClient,
    url: str,
    *,
    classify: Classifier,
    what: str,
    params: Optional[dict] = None,
    on_progress: Optional[ProgressCallback] = None,
) -> dict:
    """GET url 并解析 JSON；暂时性失败自动重试，404 偶发误报额外重试。"""
    for attempt in range(NOT_FOUND_RETRIES + 1):
        try:
            return await _fetch_json_with_retry(
                client, url, classify=classify, what=what, params=params,
                on_progress=on_progress)
        except TransientNotFound as e:
            if attempt >= NOT_FOUND_RETRIES:
                raise PostDeleted(
                    str(e), response_summary=e.response_summary) from e
            delay = NOT_FOUND_RETRY_DELAY * (2 ** attempt)
            logger.warning("%s 返回 404（%s），%.1fs 后重试（第 %d/%d 次）",
                           what, e, delay, attempt + 1, NOT_FOUND_RETRIES)
            _report(on_progress, ProgressEvent(
                stage="fetch_404_retry", what=what, detail=str(e),
                attempt=attempt + 1, attempts=NOT_FOUND_RETRIES, delay=delay))
            await asyncio.sleep(delay)
