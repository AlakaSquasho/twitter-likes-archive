"""Telegram bot：收到含推文链接的消息即自动归档媒体。

仅响应 .env 中 ALLOWED_USERS 列出的用户；其余消息静默忽略。
Telegram 轮询断线由框架自动重连；FxTwitter 请求与媒体下载均自带重试，
连续网络故障时重建 HTTP 连接池。

用法（项目根目录下）:
    python -m bot.main
"""

from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path

from telegram import Update
from telegram.constants import MessageEntityType
from telegram.error import InvalidToken, TelegramError
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tla import db  # noqa: E402
from tla.archiver import (  # noqa: E402
    ArchiveResult,
    UnarchiveResult,
    archive_tweet,
    dedupe_ids,
    extract_all_ids,
    unarchive_tweet,
)
from tla.config import ALLOWED_USER_IDS, ALLOWED_USERNAMES, BOT_TOKEN, DB_PATH  # noqa: E402
from tla.fxtwitter import extract_tweet_id, make_client  # noqa: E402

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("bot")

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
            src = d.other_canonical_url or f"tweet {d.other_tweet_id}"
            line += f"\n⚠️ 内容与已有推文重复: {src}"
        if len(r.duplicates) > 3:
            line += f"\n⚠️ 另有 {len(r.duplicates) - 3} 个重复项"
        return line
    if r.status in ("already", "already_deleted"):
        return f"ℹ️ 此前已归档过：{r.canonical_url or r.tweet_id}"
    if r.status == "no_media":
        return f"➖ 该帖无媒体：{r.canonical_url or r.tweet_id}"
    if r.status == "deleted":
        return f"🚫 帖子不存在、已删除或不可见：{r.tweet_id}"
    if _looks_network_failure(r.detail):
        return f"🌐 网络错误：{r.tweet_id}\n{r.detail}\n稍后重发本链接即可续传"
    return f"❌ 抓取失败：{r.tweet_id}\n{r.detail or '未知错误'}"


def _format_unarchive(r: UnarchiveResult) -> str:
    if r.status == "not_found":
        return f"ℹ️ 未找到归档记录：{r.tweet_id}"
    if r.status == "failed":
        return f"❌ 移除失败：{r.tweet_id}\n{r.detail or '未知错误'}"
    line = f"🗑 已移除：{r.tweet_id}"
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
            await old.aclose()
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

        ids = dedupe_ids(extract_all_ids(raw))
        if not ids:
            # 相册只有首条媒体带 caption（含推文链接），其余成员没有链接；
            # 若每个成员都回一句会刷屏，故相册中无链接的成员静默忽略
            if message.media_group_id:
                logger.info("相册 %s 成员无推文链接，静默忽略（chat=%s user=%s）",
                            message.media_group_id, chat_id, uid)
                return
            logger.info("未识别到推文链接，忽略（chat=%s user=%s）", chat_id, uid)
            try:
                await message.reply_text("未识别到推文链接", do_quote=True)
            except TelegramError as e:
                logger.error("回复发送失败（Telegram 侧网络问题，轮询会自动恢复）: %s", e)
            return
        logger.info("识别到 %d 个推文 ID（chat=%s user=%s）: %s",
                    len(ids), chat_id, uid, ids)

        # 收到即回复，确认已接收；处理完再编辑成最终结果
        try:
            pending = await message.reply_text("⏳ 处理中…", do_quote=True)
        except TelegramError as e:
            logger.error("占位回复发送失败: %s", e)
            pending = None

        conn = context.application.bot_data["conn"]
        results: list[ArchiveResult] = []
        try:
            async with lock:  # 全局限速：同一时刻只处理一条
                for i, tid in enumerate(ids):
                    try:
                        r = await archive_tweet(context.application.bot_data["client"],
                                                conn, tid)
                    except Exception as e:
                        r = ArchiveResult(tweet_id=tid, status="failed",
                                          detail=f"{type(e).__name__}: {e}")
                        logger.exception("归档 %s 发生意外异常", tid)
                    results.append(r)
                    if r.status == "failed" and _looks_network_failure(r.detail):
                        logger.warning("检测到网络故障，重建 httpx 客户端: %s", r.detail)
                        await _reset_client(context.application)
                    if r.status in ("ok", "no_media", "already", "already_deleted"):
                        logger.info("归档 %s -> %s 图=%d 视频=%d 重复=%d 新文件=%d%s",
                                    tid, r.status, r.photos, r.videos,
                                    len(r.duplicates), r.new_files,
                                    f" {r.detail}" if r.detail else "")
                    else:
                        logger.warning("归档 %s -> %s%s", tid, r.status,
                                       f" {r.detail}" if r.detail else "")
                    if not r.done_before and i < len(ids) - 1:
                        await asyncio.sleep(2)

            final = "\n———\n".join(_format_result(r) for r in results)
            logger.info("回复（chat=%s）: %r", chat_id, final[:300])
            await _send_or_edit(pending, message, final)
        except Exception as e:
            logger.exception("处理消息流程出错（chat=%s user=%s）", chat_id, uid)
            await _send_or_edit(pending, message,
                                f"❌ 处理出错：{type(e).__name__}: {e}")

    return handle


def _make_unarchive_handler(lock: asyncio.Lock):
    """/unarchive（别名 /u）：移除推文记录与媒体。

    支持两种用法：命令后跟链接，或回复一条含推文链接的消息再发 /u。
    """

    async def handle(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        message = update.effective_message
        if message is None:
            return
        chat_id = message.chat.id if message.chat else None
        uid = message.from_user.id if message.from_user else None

        raw = _collect_link_sources(message)
        logger.info("收到 /unarchive 命令（chat=%s user=%s）: %r", chat_id, uid, raw[:200])

        ids = dedupe_ids(extract_all_ids(raw))
        if not ids:
            bare = extract_tweet_id(" ".join(context.args))
            if bare:
                ids = [bare]
        if not ids and message.reply_to_message:
            replied_raw = _collect_link_sources(message.reply_to_message)
            logger.info("命令未带链接，回退读取被回复消息（chat=%s）: %r",
                        chat_id, replied_raw[:200])
            ids = dedupe_ids(extract_all_ids(replied_raw))

        if not ids:
            logger.info("未识别到推文链接（chat=%s user=%s）", chat_id, uid)
            try:
                await message.reply_text("未识别到推文链接", do_quote=True)
            except TelegramError:
                pass
            return
        logger.info("识别到 %d 个推文 ID（chat=%s user=%s）: %s",
                    len(ids), chat_id, uid, ids)

        conn = context.application.bot_data["conn"]
        results: list[UnarchiveResult] = []
        async with lock:
            for tid in ids:
                try:
                    r = unarchive_tweet(conn, tid)
                except Exception as e:
                    r = UnarchiveResult(tweet_id=tid, status="failed",
                                        detail=f"{type(e).__name__}: {e}")
                    logger.exception("移除 %s 发生意外异常", tid)
                results.append(r)
                logger.info("移除 %s -> %s 文件=%d%s", tid, r.status, r.media_files,
                            f" {r.detail}" if r.detail else "")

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


async def _post_init(app: Application) -> None:
    app.bot_data["client"] = make_client()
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


def main() -> int:
    # print 走 stdout，重定向到文件/管道时是块缓冲，启动日志会攒到进程退出
    # 才输出，与 logging 的实时日志错序（看起来像“关闭后才启动”）；改为行缓冲
    sys.stdout.reconfigure(line_buffering=True)

    if not BOT_TOKEN:
        print("未配置 BOT_TOKEN：请复制 .env.example 为 .env 并填入 BotFather 给的 token")
        return 1
    if not ALLOWED_USER_IDS and not ALLOWED_USERNAMES:
        print("未配置 ALLOWED_USERS：请在 .env 填入允许使用 bot 的用户"
              "（向 @userinfobot 发消息可查自己的数字 ID），避免 bot 被陌生人滥用")
        return 1

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(_post_init)
        .post_shutdown(_post_shutdown)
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
    print("启动中…（Telegram 断线会自动重连；Ctrl+C 退出）")
    try:
        app.run_polling(allowed_updates=["message"])
    except InvalidToken:
        print("BOT_TOKEN 无效：请核对 .env 中的 token")
        return 1
    except TelegramError as e:
        print(f"启动失败（无法访问 Telegram？检查网络后重启即可）: {e}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
