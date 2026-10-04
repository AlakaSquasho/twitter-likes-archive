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
import io
import logging
import os
import signal
import sys
import time
from pathlib import Path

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

from tla import db  # noqa: E402
from tla.archiver import (  # noqa: E402
    ArchiveResult,
    UnarchiveResult,
    archive_post,
    unarchive_post,
)
from tla.config import ALLOWED_USER_IDS, ALLOWED_USERNAMES, BOT_TOKEN, DB_PATH  # noqa: E402
from tla.http import make_client  # noqa: E402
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
            line += f"\n⚠️ 内容与已有帖子重复: {src}"
        if len(r.duplicates) > 3:
            line += f"\n⚠️ 另有 {len(r.duplicates) - 3} 个重复项"
        return line
    if r.status in ("already", "already_deleted"):
        return f"ℹ️ 此前已归档过：{r.canonical_url or r.key}"
    if r.status == "no_media":
        return f"➖ 该帖无媒体：{r.canonical_url or r.key}"
    if r.status == "deleted":
        return f"🚫 帖子不存在、已删除或不可见：{r.key}"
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


def _make_handler(lock: asyncio.Lock):

    async def _send_or_edit(pending, message, text: str) -> None:
        """优先把占位回复编辑成最终结果；失败则改发新消息。"""
        if pending is not None:
            try:
                await pending.edit_text(text)
                return
            except TelegramError as e:
                logger.error("编辑结果失败，改为重发: %s", e)
        try:
            # PTB 在私聊里 reply_text 默认不生成回复引用，需显式 do_quote=True
            await message.reply_text(text, do_quote=True)
        except TelegramError as e:
            logger.error("回复发送失败（Telegram 侧网络问题，轮询会自动恢复）: %s", e)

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
            # 相册只有首条媒体带 caption（含帖子链接），其余成员没有链接；
            # 若每个成员都回一句会刷屏，故相册中无链接的成员静默忽略
            if message.media_group_id:
                logger.info("相册 %s 成员无帖子链接，静默忽略（chat=%s user=%s）",
                            message.media_group_id, chat_id, uid)
                return
            logger.info("未识别到支持的帖子链接，忽略（chat=%s user=%s）", chat_id, uid)
            try:
                await message.reply_text(
                    "未识别到支持的链接（twitter/x、bsky.app、e621.net）", do_quote=True)
            except TelegramError as e:
                logger.error("回复发送失败（Telegram 侧网络问题，轮询会自动恢复）: %s", e)
            return
        logger.info("识别到 %d 个帖子链接（chat=%s user=%s）: %s",
                    len(refs), chat_id, uid, [r.key for r in refs])

        # 收到即回复，确认已接收；处理完再编辑成最终结果
        try:
            pending = await message.reply_text("⏳ 处理中…", do_quote=True)
        except TelegramError as e:
            logger.error("占位回复发送失败: %s", e)
            pending = None

        app = context.application
        conn = app.bot_data["conn"]
        results: list[ArchiveResult] = []
        t_start = time.monotonic()
        try:
            if lock.locked():
                logger.warning("已有归档在处理，本消息排队等待（chat=%s user=%s）", chat_id, uid)
            # 全局串行：同一时刻只处理一条；等待有上限，避免互相无限期挂住
            try:
                await asyncio.wait_for(lock.acquire(), timeout=LOCK_WAIT)
            except asyncio.TimeoutError:
                logger.warning("等待归档锁超过 %.0fs 未获得，放弃本次（chat=%s user=%s）",
                               LOCK_WAIT, chat_id, uid)
                await _send_or_edit(pending, message,
                                    "⏳ 上一条还在处理中，本条已放弃；稍后重发即可")
                return
            try:
                for i, ref in enumerate(refs):
                    t0 = time.monotonic()
                    try:
                        r = await asyncio.wait_for(
                            archive_post(app.bot_data["client"], conn, ref),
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
                    if r.status == "failed" and _looks_network_failure(r.detail):
                        logger.warning("检测到网络故障，重建 httpx 客户端: %s", r.detail)
                        await _reset_client(app)
                    if r.status in ("ok", "no_media", "already", "already_deleted"):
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
            await _send_or_edit(pending, message, final)
        except Exception as e:
            logger.exception("处理消息流程出错（chat=%s user=%s）", chat_id, uid)
            await _send_or_edit(pending, message,
                                f"❌ 处理出错：{type(e).__name__}: {e}")

    return handle


def _make_unarchive_handler(lock: asyncio.Lock):
    """/unarchive（别名 /u）：移除帖子记录与媒体。

    支持两种用法：命令后跟链接，或回复一条含帖子链接的消息再发 /u。
    """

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
            try:
                await message.reply_text(
                    "未识别到支持的链接（twitter/x、bsky.app、e621.net）", do_quote=True)
            except TelegramError:
                pass
            return
        logger.info("识别到 %d 个帖子链接（chat=%s user=%s）: %s",
                    len(refs), chat_id, uid, [r.key for r in refs])

        conn = context.application.bot_data["conn"]
        results: list[UnarchiveResult] = []
        if lock.locked():
            logger.warning("已有归档在处理，/unarchive 排队等待（chat=%s user=%s）", chat_id, uid)
        try:
            await asyncio.wait_for(lock.acquire(), timeout=LOCK_WAIT)
        except asyncio.TimeoutError:
            logger.warning("等待归档锁超过 %.0fs 未获得，放弃本次 /unarchive（chat=%s）",
                           LOCK_WAIT, chat_id)
            try:
                await message.reply_text("⏳ 正在处理其他归档，本条已放弃；稍后重试",
                                         do_quote=True)
            except TelegramError:
                pass
            return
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

        final = "\n———\n".join(_format_unarchive(r) for r in results)
        try:
            await message.reply_text(final, do_quote=True)
        except TelegramError as e:
            logger.error("回复发送失败（Telegram 侧网络问题，轮询会自动恢复）: %s", e)

    return handle


async def _on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    logger.error("处理更新时出错", exc_info=context.error)
    if isinstance(update, Update) and update.effective_message:
        try:
            await update.effective_message.reply_text(
                "⚠️ 处理时发生意外错误，请稍后重试", do_quote=True)
        except TelegramError:
            pass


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


async def _post_init(app: Application) -> None:
    app.bot_data["client"] = make_client()
    try:
        asyncio.get_running_loop().add_signal_handler(
            signal.SIGUSR1, _dump_pending_tasks)
    except (NotImplementedError, RuntimeError) as e:
        logger.warning("无法注册 SIGUSR1 诊断信号（按需排查将不可用）: %s", e)
    me = await app.bot.get_me()
    n = len(ALLOWED_USER_IDS) + len(ALLOWED_USERNAMES)
    print(f"bot 已启动: @{me.username}（允许 {n} 个用户）")


async def _post_shutdown(app: Application) -> None:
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


def _build_get_updates_request() -> HTTPXRequest:
    """get_updates 是长轮询：单独一套连接池 + 更长的读超时。

    与普通请求共用一套池时，挂着的长轮询会占住连接、拖慢回复发送。
    """
    return HTTPXRequest(
        connection_pool_size=20,
        connect_timeout=45.0,
        read_timeout=90.0,
        write_timeout=45.0,
        pool_timeout=20.0,
        http_version="1.1",
    )


def _build_application() -> Application:
    """构造一个全新的 Application（含 DB 连接与 handler 绑定）。"""
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .request(_build_request())
        .get_updates_request(_build_get_updates_request())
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
    app.add_handler(MessageHandler(
        filters.ALL & ~filters.COMMAND & user_filter,
        _make_handler(lock),
    ))
    # /unarchive（别名 /u）：归档与移除互斥，避免同一推文并发读写
    app.add_handler(CommandHandler(
        ["unarchive", "u"], _make_unarchive_handler(lock), filters=user_filter,
    ))
    return app


def _run_with_restart() -> int:
    """跑 polling；异常退出就重建 Application 并退避重试。

    run_polling 正常返回 = 收到停止信号后的优雅退出，直接结束；抛异常则说明
    polling 崩了，此时若没有本层包裹，进程会直接结束，而 nohup 起的进程没人
    会拉起来——这正是「bot 静默消失、日志无报错」的成因。
    """
    restarts = 0
    while True:
        app = _build_application()
        logger.info("bot 进程启动 pid=%d（python %s）%s", os.getpid(),
                    sys.version.split()[0],
                    f"，第 {restarts} 次重启" if restarts else "")
        try:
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
    return _run_with_restart()


if __name__ == "__main__":
    sys.exit(main())
