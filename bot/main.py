"""Telegram bot：收到含帖子链接的消息即自动归档媒体。

支持的来源：twitter/x、bsky.app、e621.net（见 tla/sources.py）。
仅响应 .env 中 ALLOWED_USERS 列出的用户；其余消息静默忽略。
Telegram 轮询断线由框架自动重连；抓取请求与媒体下载均自带重试，
连续网络故障时重建 HTTP 连接池。

用法（项目根目录下）:
    python -m bot.main
"""

from __future__ import annotations

import asyncio
import faulthandler
import hashlib
import io
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional

from telegram import Update
from telegram.constants import MessageEntityType
from telegram.error import Conflict, InvalidToken, TelegramError
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
from telegram.request import HTTPXRequest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tla import db, ingest, phash  # noqa: E402
from bot.watchdog import HeartbeatHTTPXRequest, PollWatchdog  # noqa: E402
from tla.archiver import (  # noqa: E402
    ArchiveResult,
    UnarchiveResult,
    archive_post,
    unarchive_post,
)
from tla.config import (  # noqa: E402
    ALLOWED_USER_IDS,
    ALLOWED_USERNAMES,
    BOT_TOKEN,
    DB_PATH,
    INGEST_HOST,
    INGEST_NOTIFY_ALREADY,
    INGEST_NOTIFY_CHAT_ID,
    INGEST_PORT,
    INGEST_TOKEN,
    PHASH_MAX_DISTANCE,
    WATCHDOG_CHECK_INTERVAL,
    WATCHDOG_ENABLED,
    WATCHDOG_STALE_SECONDS,
    WATCHDOG_STARTUP_GRACE_SECONDS,
)
from tla.http import make_client  # noqa: E402
from tla.progress import (  # noqa: E402
    ProgressEvent,
    ProgressReporter,
    StatusPresenter,
    format_progress,
)
from tla.sources import extract_one, extract_refs  # noqa: E402

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("bot")

# 单条帖子的兜底上限：下层网络调用各自已有硬超时（见 tla/http.py /
# tla/downloader.py），这里再加一层整体上限，保证一条消息不会长时间占着锁
ARCHIVE_TIMEOUT = 600.0
# 等待归档锁的上限：上一条还在处理时不无限等，超时直接告诉用户稍后重发
LOCK_WAIT = 60.0
# 油猴脚本发起的归档，回执首行加这个标记，与手动转发链接的回执区分开
INGEST_REPLY_HEADER = "⚡ 来自 x.com 点赞"
# 单张图片反查时从 Telegram 取文件的硬上限（取文件同样是网络 await，必须兜底）
IMAGE_FETCH_TIMEOUT = 60.0
# 发消息/编辑/撤回等 Bot API 调用的硬上限。PTB 的 HTTP 超时管不到 DNS 卡死，
# 不兜底的话一次挂住的回复就能让整个更新消费者永久卡死。
TG_CALL_TIMEOUT = 30.0
# 算图片感知哈希的硬上限（纯本地计算，正常只有几十毫秒，留足余量）
PHASH_LOOKUP_TIMEOUT = 30.0

# polling 异常退出后的重启策略。没有这层包裹时，run_polling 一抛异常进程就结束，
# 而 nohup 启动的进程没有任何东西会把它拉起来——表现就是 bot 静默消失、日志无报错
MAX_RESTARTS = 10
BASE_RESTART_DELAY = 15.0
MAX_RESTART_DELAY = 300.0

# 归档失败 detail 中出现这些字样视为网络层故障（触发客户端重建 + 友好提示）
_NETWORK_MARKERS = (
    "TransportError", "ConnectError", "ConnectTimeout", "ReadTimeout",
    "WriteTimeout", "PoolTimeout", "ReadError", "WriteError",
    "RemoteProtocolError", "rate-limited",
)


def _looks_network_failure(detail: str | None) -> bool:
    return bool(detail) and any(m in detail for m in _NETWORK_MARKERS)


def _format_result(r: ArchiveResult) -> str:
    if r.status == "ok":
        parts = []
        if r.photos:
            parts.append(f"{r.photos} 张图")
        if r.videos:
            parts.append(f"{r.videos} 个视频")
        line = f"✅ 已归档 {' + '.join(parts)}\n{r.canonical_url}"
        for d in r.duplicates[:3]:
            src = d.other_canonical_url or f"帖子 {d.other_key}"
            if d.shared:
                line += f"\n♻️ 内容与已有帖子重复，已共用同一份文件: {src}"
            else:
                line += f"\n⚠️ 内容与已有帖子重复: {src}"
        if len(r.duplicates) > 3:
            line += f"\n⚠️ 另有 {len(r.duplicates) - 3} 个重复项"
        return line
    if r.status == "already":
        return f"ℹ️ 此前已归档过：{r.canonical_url or r.key}"
    if r.status == "no_media":
        return f"➖ 该帖无媒体：{r.canonical_url or r.key}"
    if r.status == "deleted":
        line = f"🚫 帖子不可获取：{r.key}"
        return f"{line}\n{r.detail}" if r.detail else line
    if _looks_network_failure(r.detail):
        return f"🌐 网络错误：{r.key}\n{r.detail}\n稍后重发本链接即可续传"
    return f"❌ 抓取失败：{r.key}\n{r.detail or '未知错误'}"


def _format_unarchive(r: UnarchiveResult) -> str:
    if r.status == "not_found":
        return f"ℹ️ 未找到归档记录：{r.key}"
    if r.status == "failed":
        return f"❌ 移除失败：{r.key}\n{r.detail or '未知错误'}"
    line = f"🗑 已移除：{r.key}"
    if r.media_files:
        line += f"（{r.media_files} 个媒体文件）"
    if r.missing_files:
        line += f"\n⚠️ {r.missing_files} 个文件此前已不在磁盘"
    if r.detail:
        line += f"\n⚠️ {r.detail}"
    return line


async def _reset_client(app: Application) -> None:
    """网络故障后丢弃旧连接池，换新客户端。"""
    old = app.bot_data.get("client")
    app.bot_data["client"] = make_client()
    if old:
        try:
            # 关闭旧池可能因残留连接而阻塞；加超时，避免它在锁内把归档挂住
            await asyncio.wait_for(old.aclose(), timeout=10)
        except Exception:
            pass


async def _maybe_reset_client(app: Application, detail: str | None) -> None:
    """归档失败且原因是网络层时重建连接池。bot handler 与 ingest 接口共用。"""
    if _looks_network_failure(detail):
        logger.warning("检测到网络故障，重建 httpx 客户端: %s", detail)
        await _reset_client(app)


def _collect_link_sources(message) -> str:
    """拼接消息文本 + 隐藏的超链接实体。

    Telegram 里“转发/机器人发来的消息”中的超链接常是 text_link 实体：
    message.text 只含显示文字（如 AAA），真实 URL 在实体 url 里，
    客户端复制文本时才显示成 AAA(https://x.com/…) —— 这就是日志里
    链接“消失”的原因。故除文本外还要收集实体与预览里的 URL。
    """
    parts: list[str] = []
    for field in (message.text, message.caption):
        if field:
            parts.append(field)
    for ent in (message.entities or ()) + (message.caption_entities or ()):
        if ent.type == MessageEntityType.TEXT_LINK and ent.url:
            parts.append(ent.url)
    if message.link_preview_options and message.link_preview_options.url:
        parts.append(message.link_preview_options.url)
    return "\n".join(parts)


async def _tg_call(label: str, coro, timeout: float = TG_CALL_TIMEOUT):
    """给一次 Telegram Bot API 调用加硬超时；失败直接抛给 presenter 处理。"""
    try:
        return await asyncio.wait_for(coro, timeout=timeout)
    except asyncio.TimeoutError as e:
        logger.error("%s超过 %.0fs 未完成", label, timeout)
        raise TimeoutError(f"{label}超过 {timeout:.0f}s 未完成") from e


def _message_callbacks(message):
    async def send(text: str):
        return await _tg_call(
            "发送回复", message.reply_text(text, do_quote=True))

    async def edit(pending, text: str) -> None:
        await _tg_call("编辑回复", pending.edit_text(text))

    async def delete(pending) -> None:
        await _tg_call("撤回回复", pending.delete())

    return send, edit, delete


def _pick_single_image(message):
    """消息就是一张图片时返回代表它的文件对象，否则 None。

    photo 是一张图的多个尺寸（从小到大），取最后一个即最大尺寸；图片以「文件」
    方式发送时落在 document 里，此时才保留原始字节。
    """
    if message.photo:
        return message.photo[-1]
    doc = message.document
    if doc is not None and (doc.mime_type or "").startswith("image/"):
        return doc
    return None


def _row_url(row) -> str:
    return row["canonical_url"] or row["source_url"] or row["tweet_id"]


def _urls_for_hashes(conn, sha256s: list[str]) -> list[str]:
    """把内容哈希换成帖子链接（同一份内容可能被多个来源归档过）。"""
    urls: list[str] = []
    for sha256 in sha256s:
        for row in db.lookup_hash_matches(conn, sha256):
            url = _row_url(row)
            if url not in urls:
                urls.append(url)
    return urls


def _format_hash_lookup(rows) -> str:
    """精确匹配（SHA-256 完全一致）的回复。"""
    urls: list[str] = []
    for row in rows:
        url = _row_url(row)
        if url not in urls:
            urls.append(url)
    if len(urls) == 1:
        return f"🔍 完全匹配：{urls[0]}"
    line = f"🔍 完全匹配（{len(urls)} 个帖子）："
    for url in urls[:10]:
        line += f"\n{url}"
    if len(urls) > 10:
        line += f"\n…另有 {len(urls) - 10} 个"
    return line


def _format_phash_lookup(distance: int, urls: list[str]) -> str:
    """相似匹配的回复。始终带上差异值——只回一条时，这是判断可信度的唯一线索。"""
    if distance == 0:
        head = "🔍 完全匹配（字节不同，画面一致）"
    else:
        head = f"🔍 最相似（差异 {distance}/{phash.PHASH_BITS}）"
    line = f"{head}：{urls[0]}"
    for url in urls[1:5]:
        line += f"\n{url}"
    if len(urls) > 5:
        line += f"\n…另有 {len(urls) - 5} 个"
    return line


async def _fetch_image_bytes(bot, file_id: str) -> bytes:
    tg_file = await bot.get_file(file_id)
    return bytes(await tg_file.download_as_bytearray())


async def _lookup_image(app: Application, message, image,
                        reporter: ProgressReporter) -> str:
    """把消息里的图片按内容哈希反查归档库，返回回复文案。"""
    chat_id = message.chat.id if message.chat else None
    uid = message.from_user.id if message.from_user else None
    size = image.file_size or 0
    logger.info("收到图片，按哈希反查（chat=%s user=%s size=%d）", chat_id, uid, size)

    # Bot API 的 getFile 只能取 20MB 以内的文件，超了必然失败，先给明确提示
    if size > 20 * 1024 * 1024:
        logger.warning("图片 %d 字节超过 Bot API 下载上限（chat=%s）", size, chat_id)
        return (f"❌ 图片 {size / 1024 / 1024:.1f}MB，超过 Telegram "
                "允许 bot 下载的 20MB 上限")

    try:
        raw = await asyncio.wait_for(_fetch_image_bytes(app.bot, image.file_id),
                                     timeout=IMAGE_FETCH_TIMEOUT)
    except asyncio.TimeoutError:
        logger.error("取图片文件超过 %.0fs 未完成（chat=%s user=%s）",
                     IMAGE_FETCH_TIMEOUT, chat_id, uid)
        return f"❌ 取图片文件超过 {IMAGE_FETCH_TIMEOUT:.0f}s 未完成，稍后重发"
    except TelegramError as e:
        logger.error("取图片文件失败（chat=%s user=%s）: %s", chat_id, uid, e)
        return f"❌ 取图片文件失败：{e}"
    except Exception as e:
        logger.exception("取图片文件发生意外异常（chat=%s user=%s）", chat_id, uid)
        return f"❌ 取图片文件出错：{type(e).__name__}: {e}"

    digest = hashlib.sha256(raw).hexdigest()
    conn = app.bot_data["conn"]
    try:
        rows = db.lookup_hash_matches(conn, digest)
    except Exception as e:
        logger.exception("按哈希查询失败（chat=%s user=%s）", chat_id, uid)
        return f"❌ 查询出错：{type(e).__name__}: {e}"
    if rows:
        logger.info("图片 SHA-256 %s 精确命中 %d 条记录（chat=%s user=%s）",
                    digest[:16], len(rows), chat_id, uid)
        return _format_hash_lookup(rows)
    logger.info("图片 SHA-256 %s 未命中，改用感知哈希比对（chat=%s user=%s）",
                digest[:16], chat_id, uid)
    return await _phash_lookup(conn, raw, chat_id, uid)


async def _phash_lookup(conn, raw: bytes, chat_id, uid) -> str:
    """精确匹配落空后，按感知哈希找最相似的一张，返回回复文案。

    这条路径存在的理由：图片只要被重新编码（Telegram 转发必压缩）字节就变了，
    SHA-256 必然查不到，而 pHash 对这种改动不敏感。
    """
    try:
        # 解码是 CPU 密集的，放工作线程。to_thread 无法取消，超时只是把 handler
        # 放出来（进程不会因此卡死），后台线程算完自己结束。
        query = await asyncio.wait_for(
            asyncio.to_thread(phash.compute_phash_bytes, raw),
            timeout=PHASH_LOOKUP_TIMEOUT,
        )
    except asyncio.TimeoutError:
        logger.error("算感知哈希超过 %.0fs 未完成（chat=%s user=%s）",
                     PHASH_LOOKUP_TIMEOUT, chat_id, uid)
        return f"❌ 算图片感知哈希超过 {PHASH_LOOKUP_TIMEOUT:.0f}s 未完成，稍后重发"
    except Exception as e:
        logger.exception("算感知哈希出错（chat=%s user=%s）", chat_id, uid)
        return f"❌ 算感知哈希出错：{type(e).__name__}: {e}"
    if query is None:
        logger.warning("图片无法解码（chat=%s user=%s）", chat_id, uid)
        return "❌ 无法解析这张图片（格式不支持或文件已损坏）"
    if phash.is_degenerate(query):
        # 纯色/近空白的图交流系数全趋 0，大量无关图片会被压成同一个哈希，
        # 此时宁可说"不可靠"也不能回一条看似确定的错链接
        logger.info("图片内容过于单一，跳过相似匹配（chat=%s user=%s）", chat_id, uid)
        return "⚠️ 这张图内容过于单一（纯色或近乎空白），感知哈希不可靠，未做相似匹配"
    try:
        candidates = db.iter_phashes(conn)
        hit = phash.best_match(query, candidates, PHASH_MAX_DISTANCE)
    except Exception as e:
        logger.exception("相似度比对出错（chat=%s user=%s）", chat_id, uid)
        return f"❌ 相似度比对出错：{type(e).__name__}: {e}"
    if hit is None:
        logger.info("感知哈希也未命中（候选 %d 个，chat=%s user=%s）",
                    len(candidates), chat_id, uid)
        return "🔍 未找到匹配的归档记录（精确与相似都没有）"
    distance, sha256s = hit
    urls = _urls_for_hashes(conn, sha256s)
    logger.info("感知哈希命中：差异 %d/%d，帖子 %s（chat=%s user=%s）",
                distance, phash.PHASH_BITS, urls, chat_id, uid)
    return _format_phash_lookup(distance, urls)


@dataclass
class _Job:
    kind: str
    message: Any
    reporter: ProgressReporter
    presenter: StatusPresenter
    payload: dict = field(default_factory=dict)


class _JobRunner:
    """把消息处理和 Telegram 收发都移出 PTB 的更新消费者。

    handler 只解析、入队就返回；归档在唯一的 worker 里串行执行（仍用全局归档锁，
    与 ingest 互斥），每条任务的消息收发由自己的 presenter 负责。这样归档慢、
    甚至某次发消息卡住，都不会再让后续更新无人处理。
    """

    def __init__(self, app: Application) -> None:
        self.app = app
        self._queue: asyncio.Queue = asyncio.Queue()
        self._worker: Optional[asyncio.Task] = None
        self._presenters: set[StatusPresenter] = set()

    def start(self) -> None:
        self._worker = asyncio.create_task(self._worker_loop(), name="bot-job-worker")

    async def stop(self) -> None:
        if self._worker is not None:
            self._worker.cancel()
            try:
                await self._worker
            except asyncio.CancelledError:
                pass
        tasks = [p.task for p in list(self._presenters) if p.task is not None]
        for presenter in list(self._presenters):
            presenter.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._presenters.clear()

    def submit(
        self,
        kind: str,
        message,
        *,
        initial_text: Optional[str] = None,
        payload: Optional[dict] = None,
        placeholder_delay: float = 0.0,
    ) -> None:
        reporter = ProgressReporter()
        send, edit, delete = _message_callbacks(message)
        presenter = StatusPresenter(
            reporter, send=send, edit=edit, delete=delete,
            initial_text=initial_text, placeholder_delay=placeholder_delay,
            format_event=format_progress, label="bot 回执",
        )
        presenter.start()
        if presenter.task is not None:
            presenter.task.add_done_callback(
                lambda _task, p=presenter: self._presenters.discard(p))
        self._presenters.add(presenter)
        self._queue.put_nowait(_Job(
            kind=kind, message=message, reporter=reporter,
            presenter=presenter, payload=payload or {}))

    async def _worker_loop(self) -> None:
        while True:
            job = await self._queue.get()
            try:
                try:
                    text = await self._dispatch(job)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.exception("任务处理发生意外异常 kind=%s", job.kind)
                    text = f"❌ 处理出错：{type(e).__name__}: {e}"
                job.presenter.finish(text)
            finally:
                self._queue.task_done()

    async def _dispatch(self, job: _Job) -> str:
        if job.kind == "reply":
            return str(job.payload.get("text", ""))
        if job.kind == "image":
            return await _lookup_image(
                self.app, job.message, job.payload["image"], job.reporter)
        if job.kind == "archive":
            return await self._run_archive(job)
        if job.kind == "unarchive":
            return await self._run_unarchive(job)
        return f"❌ 未知任务类型：{job.kind}"

    async def _run_archive(self, job: _Job) -> str:
        app = self.app
        refs = job.payload["refs"]
        chat_id = job.payload.get("chat_id")
        uid = job.payload.get("uid")
        conn = app.bot_data["conn"]
        lock = app.bot_data["lock"]
        results: list[ArchiveResult] = []
        t_start = time.monotonic()
        if lock.locked():
            logger.warning("已有归档在处理，本消息排队等待（chat=%s user=%s）",
                           chat_id, uid)
        try:
            await asyncio.wait_for(lock.acquire(), timeout=LOCK_WAIT)
        except asyncio.TimeoutError:
            logger.warning("等待归档锁超过 %.0fs 未获得，放弃本次（chat=%s user=%s）",
                           LOCK_WAIT, chat_id, uid)
            return "⏳ 上一条还在处理中，本条已放弃；稍后重发即可"
        try:
            for i, ref in enumerate(refs):
                t0 = time.monotonic()
                try:
                    r = await asyncio.wait_for(
                        archive_post(app.bot_data["client"], conn, ref,
                                     on_progress=job.reporter.report),
                        timeout=ARCHIVE_TIMEOUT,
                    )
                except asyncio.TimeoutError:
                    r = ArchiveResult(
                        key=ref.key, status="failed",
                        detail=f"归档超过 {ARCHIVE_TIMEOUT:.0f}s 未完成，已终止（疑似卡死）",
                    )
                    logger.error("归档 %s 超过 %.0fs 未完成，强制终止并释放锁"
                                 "（chat=%s user=%s）",
                                 ref.key, ARCHIVE_TIMEOUT, chat_id, uid)
                except Exception as e:
                    r = ArchiveResult(key=ref.key, status="failed",
                                      detail=f"{type(e).__name__}: {e}")
                    logger.exception("归档 %s 发生意外异常", ref.key)
                results.append(r)
                elapsed = time.monotonic() - t0
                if r.status == "failed":
                    await _maybe_reset_client(app, r.detail)
                if r.status in ("ok", "no_media", "already"):
                    logger.info("归档 %s -> %s 图=%d 视频=%d 重复=%d 新文件=%d 耗时%.1fs%s",
                                ref.key, r.status, r.photos, r.videos,
                                len(r.duplicates), r.new_files, elapsed,
                                f" {r.detail}" if r.detail else "")
                else:
                    logger.warning("归档 %s -> %s 耗时%.1fs%s", ref.key, r.status, elapsed,
                                   f" {r.detail}" if r.detail else "")
                if elapsed > 30:
                    logger.warning("归档 %s 耗时 %.0fs，明显偏慢（网络或磁盘？）", ref.key, elapsed)
                if not r.done_before and i < len(refs) - 1:
                    await asyncio.sleep(2)
        finally:
            lock.release()

        final = "\n———\n".join(_format_result(r) for r in results)
        logger.info("回复（chat=%s）整条耗时%.1fs: %r", chat_id,
                    time.monotonic() - t_start, final[:300])
        return final

    async def _run_unarchive(self, job: _Job) -> str:
        conn = self.app.bot_data["conn"]
        lock = self.app.bot_data["lock"]
        refs = job.payload["refs"]
        chat_id = job.payload.get("chat_id")
        uid = job.payload.get("uid")
        results: list[UnarchiveResult] = []
        if lock.locked():
            logger.warning("已有归档在处理，/unarchive 排队等待（chat=%s user=%s）",
                           chat_id, uid)
        try:
            await asyncio.wait_for(lock.acquire(), timeout=LOCK_WAIT)
        except asyncio.TimeoutError:
            logger.warning("等待归档锁超过 %.0fs 未获得，放弃本次 /unarchive（chat=%s）",
                           LOCK_WAIT, chat_id)
            return "⏳ 正在处理其他归档，本条已放弃；稍后重试"
        try:
            for ref in refs:
                try:
                    r = unarchive_post(conn, ref.key)
                except Exception as e:
                    r = UnarchiveResult(key=ref.key, status="failed",
                                        detail=f"{type(e).__name__}: {e}")
                    logger.exception("移除 %s 发生意外异常", ref.key)
                results.append(r)
                logger.info("移除 %s -> %s 文件=%d%s", ref.key, r.status, r.media_files,
                            f" {r.detail}" if r.detail else "")
        finally:
            lock.release()
        return "\n———\n".join(_format_unarchive(r) for r in results)


def _make_handler():
    def runner_of(context):
        return context.application.bot_data["jobs"]

    async def handle(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        message = update.effective_message
        if message is None:
            logger.info("收到无消息的更新 update_id=%s", update.update_id)
            return
        uid = message.from_user.id if message.from_user else None
        chat_id = message.chat.id if message.chat else None

        raw = _collect_link_sources(message)
        logger.info("收到消息（chat=%s user=%s）: %r", chat_id, uid, raw[:200])

        refs = extract_refs(raw)
        if not refs:
            if message.media_group_id:
                logger.info("相册 %s 成员无帖子链接，静默忽略（chat=%s user=%s）",
                            message.media_group_id, chat_id, uid)
                return
            image = _pick_single_image(message)
            if image is not None:
                runner_of(context).submit(
                    "image", message, initial_text="⏳ 计算图片哈希…",
                    payload={"image": image})
                return
            logger.info("未识别到支持的帖子链接，忽略（chat=%s user=%s）", chat_id, uid)
            runner_of(context).submit(
                "reply", message,
                payload={"text": "未识别到支持的链接（twitter/x、bsky.app、e621.net）"})
            return
        logger.info("识别到 %d 个帖子链接（chat=%s user=%s）: %s",
                    len(refs), chat_id, uid, [r.key for r in refs])
        runner_of(context).submit(
            "archive", message, initial_text="⏳ 处理中…",
            payload={"refs": refs, "chat_id": chat_id, "uid": uid})

    return handle


def _make_unarchive_handler():
    async def handle(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        message = update.effective_message
        if message is None:
            return
        chat_id = message.chat.id if message.chat else None
        uid = message.from_user.id if message.from_user else None

        raw = _collect_link_sources(message)
        logger.info("收到 /unarchive 命令（chat=%s user=%s）: %r", chat_id, uid, raw[:200])

        refs = extract_refs(raw)
        if not refs:
            one = extract_one(" ".join(context.args))
            if one:
                refs = [one]
        if not refs and message.reply_to_message:
            replied_raw = _collect_link_sources(message.reply_to_message)
            logger.info("命令未带链接，回退读取被回复消息（chat=%s）: %r",
                        chat_id, replied_raw[:200])
            refs = extract_refs(replied_raw)

        if not refs:
            logger.info("未识别到支持的帖子链接（chat=%s user=%s）", chat_id, uid)
            context.application.bot_data["jobs"].submit(
                "reply", message,
                payload={"text": "未识别到支持的链接（twitter/x、bsky.app、e621.net）"})
            return
        logger.info("识别到 %d 个帖子链接（chat=%s user=%s）: %s",
                    len(refs), chat_id, uid, [r.key for r in refs])
        context.application.bot_data["jobs"].submit(
            "unarchive", message, initial_text="⏳ 正在移除…",
            payload={"refs": refs, "chat_id": chat_id, "uid": uid})

    return handle


async def _on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error("处理更新时出错", exc_info=context.error)
    runner = context.application.bot_data.get("jobs")
    if runner is not None and isinstance(update, Update) and update.effective_message:
        try:
            runner.submit(
                "reply", update.effective_message,
                payload={"text": "⚠️ 处理时发生意外错误，请稍后重试"})
        except Exception:
            logger.exception("排队错误提示失败（不影响更新循环）")


def _dump_pending_tasks() -> None:
    """把当前所有未完成的 asyncio 任务的调用栈写进日志。

    由 SIGUSR1 触发：怀疑卡住时执行 kill -USR1 <pid>，日志里就能看到卡在
    哪一行。平时零开销、不产生任何日志——刻意不用周期性心跳，那既盖不住
    「循环正常但没人处理消息」这类故障，又会迅速膨胀日志。
    """
    tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    logger.warning("收到 SIGUSR1：当前有 %d 个未完成任务，栈如下", len(tasks))
    for t in tasks:
        buf = io.StringIO()
        t.print_stack(file=buf)
        logger.warning("任务 %s:\n%s", t.get_name(), buf.getvalue())


async def _start_ingest(app: Application) -> None:
    """起本地归档接口（油猴在 x.com 点赞时把链接发进来，见 tla/ingest.py）。

    刻意吞掉一切异常：post_init 抛异常会让整个 Application 启动失败并进入重启
    循环，端口被占用之类的破事绝不能把 bot 一起拖死——降级成「bot 照常跑，只是
    没有这个接口」即可。
    """
    conn = app.bot_data.get("conn")
    lock = app.bot_data.get("lock")
    if conn is None or lock is None:
        logger.error("ingest 未启动：bot_data 里缺 conn 或 lock")
        return

    chat_id = INGEST_NOTIFY_CHAT_ID
    kwargs: dict = {}
    if chat_id is None:
        logger.warning("ingest：没有可用的回执 chat（ALLOWED_USERS 里没有数字 ID，"
                       "INGEST_NOTIFY_CHAT_ID 也没配），归档结果只在日志里可见")
    else:
        async def notify_send(text: str):
            return await _tg_call(
                "ingest 发送回执", app.bot.send_message(chat_id=chat_id, text=text))

        async def notify_edit(pending, text: str) -> None:
            await _tg_call("ingest 编辑回执", pending.edit_text(text))

        async def notify_delete(pending) -> None:
            await _tg_call("ingest 撤回回执", pending.delete())

        kwargs["notify_send"] = notify_send
        kwargs["notify_edit"] = notify_edit
        kwargs["notify_delete"] = notify_delete

    try:
        server = await ingest.start_server(
            conn=conn,
            lock=lock,
            # 取值器而非客户端本身：网络故障时 _reset_client 会换掉它
            get_client=lambda: app.bot_data["client"],
            token=INGEST_TOKEN,
            host=INGEST_HOST,
            port=INGEST_PORT,
            format_result=_format_result,
            # 首行打个标记，好和手动转发链接的回执区分开
            header=INGEST_REPLY_HEADER,
            # 「已归档过」这种结果要不要也回一条（见下方启动日志）。
            # 只影响这个接口；人直接发给 bot 的链接走另一个 handler，永远照常回复。
            notify_already=INGEST_NOTIFY_ALREADY,
            on_network_failure=lambda detail: _maybe_reset_client(app, detail),
            **kwargs,
        )
    except Exception as e:
        logger.error("ingest 接口启动失败（bot 继续运行，只是没有该接口）: %s: %s",
                     type(e).__name__, e)
        return

    app.bot_data["ingest_server"] = server
    # 生效的策略写进日志：改 .env 要重启，写出来才好核对改没改到
    logger.info("ingest 接口已监听 %s，回执发往 chat=%s（已归档过的回执=%s）",
                ingest.bound_addresses(server),
                chat_id if chat_id is not None else "（无）",
                "开" if INGEST_NOTIFY_ALREADY else "关")
    if INGEST_HOST in ("127.0.0.1", "localhost", "::1"):
        logger.warning("ingest：INGEST_HOST=%s 只监听本机。浏览器在另一台机器上时，"
                       "要改成归档机的局域网 IP 才能连上", INGEST_HOST)


async def _post_init(app: Application) -> None:
    app.bot_data["client"] = make_client()
    root = asyncio.get_running_loop()
    try:
        root.add_signal_handler(signal.SIGUSR1, _dump_pending_tasks)
    except (NotImplementedError, RuntimeError) as e:
        logger.warning("无法注册 SIGUSR1 诊断信号（按需排查将不可用）: %s", e)
    runner = _JobRunner(app)
    runner.start()
    app.bot_data["jobs"] = runner
    if INGEST_TOKEN:
        await _start_ingest(app)
    me = await _tg_call("获取 bot 信息", app.bot.get_me())
    n = len(ALLOWED_USER_IDS) + len(ALLOWED_USERNAMES)
    print(f"bot 已启动: @{me.username}（允许 {n} 个用户）")


async def _post_shutdown(app: Application) -> None:
    runner = app.bot_data.get("jobs")
    if runner is not None:
        await runner.stop()
    server = app.bot_data.get("ingest_server")
    if server is not None:
        server.close()
        try:
            # 关闭后不再收新连接；等在途 handler 收尾，但给它一个上限
            await asyncio.wait_for(server.wait_closed(), timeout=5)
        except Exception:
            pass
    client = app.bot_data.get("client")
    if client:
        await client.aclose()
    conn = app.bot_data.get("conn")
    if conn:
        conn.close()


def _build_request() -> HTTPXRequest:
    """bot API 请求（发消息/编辑回复等）的 HTTP 客户端配置。

    PTB 默认连接/读写超时各 5s、取连接池超时 1s，网络抖动时过于激进，
    容易把可恢复的慢当成故障；这里参照长期稳定运行的同类 bot 放宽。
    """
    return HTTPXRequest(
        connection_pool_size=30,
        connect_timeout=45.0,
        read_timeout=45.0,
        write_timeout=45.0,
        pool_timeout=20.0,
        http_version="1.1",
    )


def _build_get_updates_request(watchdog: PollWatchdog) -> HTTPXRequest:
    """get_updates 是长轮询：单独一套连接池 + 更长的读超时。

    与普通请求共用一套池时，挂着的长轮询会占住连接、拖慢回复发送。
    只有它带看门狗心跳：轮询成功才同时说明事件循环和 Telegram 链路正常。
    """
    return HeartbeatHTTPXRequest(
        on_poll_success=watchdog.record_poll_success,
        connection_pool_size=20,
        connect_timeout=45.0,
        read_timeout=90.0,
        write_timeout=45.0,
        pool_timeout=20.0,
        http_version="1.1",
    )


def _build_application(watchdog: PollWatchdog) -> Application:
    """构造一个全新的 Application（含 DB 连接与 handler 绑定）。"""
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .request(_build_request())
        .get_updates_request(_build_get_updates_request(watchdog))
        .post_init(_post_init)
        .post_shutdown(_post_shutdown)
        # 刻意不开 concurrent_updates：PTB 的并发处理器按信号量限流，handler 一旦
        # 成批卡在归档锁上，信号量耗尽会让整条更新分发链路停摆——轮询照常、事件
        # 循环照常、零日志，但 bot 对消息完全无反应。串行处理没有这条路径，也与
        # 长期稳定运行的同类 bot 一致。
        .build()
    )
    app.bot_data["conn"] = db.connect(DB_PATH)
    app.add_error_handler(_on_error)
    # PTB 不允许单个 User 过滤器混用 id 与 username，分开构造再取或
    user_filter = None
    if ALLOWED_USER_IDS:
        user_filter = filters.User(user_id=list(ALLOWED_USER_IDS))
    if ALLOWED_USERNAMES:
        name_filter = filters.User(username=list(ALLOWED_USERNAMES))
        user_filter = name_filter if user_filter is None else user_filter | name_filter
    # filters.ALL：白名单用户的所有消息都会进入 handler 打日志（相册中无链接
    # 的成员静默忽略），便于区分「没收到」还是「没识别出链接」；命令除外
    lock = asyncio.Lock()
    # ingest 接口也要用同一把锁才能与 bot 的归档互斥（否则两个进程/两条路径会
    # 同时打开同一个 .part 临时文件，见 tla/ingest.py 顶部）
    app.bot_data["lock"] = lock
    app.add_handler(MessageHandler(
        filters.ALL & ~filters.COMMAND & user_filter,
        _make_handler(),
    ))
    # /unarchive（别名 /u）：归档与移除互斥，避免同一推文并发读写
    app.add_handler(CommandHandler(
        ["unarchive", "u"], _make_unarchive_handler(), filters=user_filter,
    ))
    return app


def _run_with_restart(watchdog: PollWatchdog) -> int:
    """跑 polling；异常退出就重建 Application 并退避重试。

    run_polling 正常返回 = 收到停止信号后的优雅退出，直接结束；抛异常则说明
    polling 崩了，此时若没有本层包裹，进程会直接结束，而 nohup 起的进程没人
    会拉起来——这正是「bot 静默消失、日志无报错」的成因。

    看门狗只在每轮 run_polling 期间生效：重启退避和退出时没有轮询是正常的。
    """
    restarts = 0
    while True:
        app = _build_application(watchdog)
        logger.info("bot 进程启动 pid=%d（python %s）%s", os.getpid(),
                    sys.version.split()[0],
                    f"，第 {restarts} 次重启" if restarts else "")
        try:
            watchdog.begin_session()
            app.run_polling(allowed_updates=["message"])
            logger.info("polling 已优雅停止，进程退出")
            return 0
        except InvalidToken:
            print("BOT_TOKEN 无效：请核对 .env 中的 token")
            return 1
        except (KeyboardInterrupt, SystemExit):
            logger.info("收到退出信号，进程退出")
            return 0
        except Conflict as e:
            restarts += 1
            logger.error("该 token 被另一个实例占用（Telegram 409），稍后重试: %s", e)
            if restarts >= MAX_RESTARTS:
                print("连续多次 409：请确认只有一个 bot 实例在运行")
                return 1
        except Exception as e:
            restarts += 1
            logger.error("polling 异常退出（已重启 %d 次）: %s: %s",
                         restarts, type(e).__name__, e, exc_info=True)
            if restarts >= MAX_RESTARTS:
                logger.error("已达最大重启次数 %d，放弃并退出", MAX_RESTARTS)
                return 1
        finally:
            watchdog.end_session()
        delay = min(BASE_RESTART_DELAY * 2 ** (restarts - 1), MAX_RESTART_DELAY)
        logger.info("%.0fs 后重建 Application 重试…", delay)
        time.sleep(delay)


def main() -> int:
    # print 走 stdout，重定向到文件/管道时是块缓冲，启动日志会攒到进程退出
    # 才输出，与 logging 的实时日志错序（看起来像“关闭后才启动”）；改为行缓冲。
    # stderr 同理：日志实际走 stderr，块缓冲会让「出错了却没日志」成为假象
    sys.stdout.reconfigure(line_buffering=True)
    sys.stderr.reconfigure(line_buffering=True)

    # 段错误/abort 这类致命信号会直接杀掉进程，Python 侧什么都不会留下；
    # faulthandler 把当时的 C/Python 栈写进 stderr，让这类崩溃也有痕迹
    faulthandler.enable()

    if not BOT_TOKEN:
        print("未配置 BOT_TOKEN：请复制 .env.example 为 .env 并填入 BotFather 给的 token")
        return 1
    if not ALLOWED_USER_IDS and not ALLOWED_USERNAMES:
        print("未配置 ALLOWED_USERS：请在 .env 填入允许使用 bot 的用户"
              "（向 @userinfobot 发消息可查自己的数字 ID），避免 bot 被陌生人滥用")
        return 1

    print("启动中…（Telegram 断线会自动重连；Ctrl+C 退出）")
    watchdog = PollWatchdog(
        check_interval=WATCHDOG_CHECK_INTERVAL,
        stale_seconds=WATCHDOG_STALE_SECONDS,
        startup_grace_seconds=WATCHDOG_STARTUP_GRACE_SECONDS,
    )
    if WATCHDOG_ENABLED:
        watchdog.start()
    return _run_with_restart(watchdog)


if __name__ == "__main__":
    sys.exit(main())
