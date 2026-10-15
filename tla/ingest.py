"""本地归档 HTTP 接口：油猴脚本在 x.com 点赞时把帖子链接发进来触发归档。

刻意不走 Telegram——Bot API 无法以「用户」身份向 bot 投递消息，想让 bot「收到」
就得再跑一个 MTProto 用户客户端。回执是反方向（bot 主动发消息），没这个问题。

本模块跑在 bot 进程的事件循环里，与 bot 共用同一把归档锁、同一个 DB 连接和同一个
httpx 客户端，从而维持「单进程串行化归档」这条不变量：独立进程会同时打开同一个
`.part` 临时文件（见 tla/downloader.py），写入交错后落盘的字节与库里记的 SHA-256
对不上，去重与图片反查会全错。

只用标准库（asyncio / json / hmac），不引入新依赖，也不 import PTB：消息回执由
调用方传入的回调完成，故没配 Telegram 时本模块同样可用。
"""

from __future__ import annotations

import asyncio
import hmac
import json
import logging
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

from .archiver import ArchiveResult, archive_post
from .config import INGEST_MAX_BODY
from .models import PostRef
from .sources import extract_one

logger = logging.getLogger("tla.ingest")

# 与 bot/main.py 的 ARCHIVE_TIMEOUT / LOCK_WAIT 保持一致。各自定义而非 import
# bot 包，避免库层反向依赖入口层。
ARCHIVE_TIMEOUT = 600.0
LOCK_WAIT = 60.0
# 读请求头/体与回写响应的硬上限。与项目里所有网络 await 一样，必须有兜底：
# 客户端连上却不发数据时，裸 await 会一直挂着，白白占住一个 handler。
READ_TIMEOUT = 10.0
WRITE_TIMEOUT = 10.0
# 响应里最多带几条重复内容提示，避免 payload 无谓膨胀
MAX_DUPLICATES = 5
# 归档若在这个时间内就完成，占位消息根本不发：先发「⏳ 归档中…」再立刻编辑成结果
# 只会白闪一下。超过它还在跑（视频下载多半如此）才值得先发一条让人安心。
PLACEHOLDER_DELAY = 3.0

# 发一条消息并返回一个句柄（供稍后原地编辑）
NotifySend = Callable[[str], Awaitable[Any]]
# 把上面的句柄编辑成最终文本
NotifyEdit = Callable[[Any, str], Awaitable[None]]
# 撤回句柄对应的消息。第二个参数是 **撤回失败时的退路文本**（不是要发出去的内容）——
# 撤不掉时改用它把那条消息编辑成结果，免得留下一条永远停在「⏳ 归档中…」的死消息。
NotifyDelete = Callable[[Any, str], Awaitable[None]]
# 归档失败时的回调，由调用方决定什么算网络故障、要不要重建连接池。
# 注意这些别名是**普通赋值**、会在导入时立即求值——`from __future__ import
# annotations` 只对注解生效，管不到这里。故不能用 `str | None` 那种写法
# （需要 Python 3.10+），一律用 typing.Optional。
NetworkFailureHook = Callable[[Optional[str]], Awaitable[None]]
Formatter = Callable[[ArchiveResult], str]

_REASONS = {
    200: "OK",
    400: "Bad Request",
    401: "Unauthorized",
    404: "Not Found",
    405: "Method Not Allowed",
    408: "Request Timeout",
    411: "Length Required",
    413: "Payload Too Large",
    500: "Internal Server Error",
    503: "Service Unavailable",
}


class _Reject(Exception):
    """带 HTTP 语义的拒绝，由 handler 顶层统一转成响应。"""

    def __init__(self, status: int, error: str, retry: bool, detail: str = "") -> None:
        super().__init__(detail or error)
        self.status = status
        self.error = error
        self.retry = retry
        self.detail = detail


@dataclass
class _Request:
    method: str
    path: str
    headers: dict[str, str]
    body: bytes

    def header(self, name: str, default: str = "") -> str:
        return self.headers.get(name, default)


def _peer_of(writer: asyncio.StreamWriter) -> str:
    try:
        peer = writer.get_extra_info("peername")
    except Exception:
        return "?"
    if isinstance(peer, tuple) and len(peer) >= 2:
        return f"{peer[0]}:{peer[1]}"
    return str(peer)


async def _read_request(reader: asyncio.StreamReader, max_body: int) -> _Request:
    """读一个完整的 HTTP 请求（头 + 按 Content-Length 读满体）。"""
    try:
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=READ_TIMEOUT)
    except asyncio.IncompleteReadError as e:
        raise _Reject(400, "bad_request", False,
                      f"连接在请求头读完前关闭（收到 {len(e.partial)} 字节）") from e
    except asyncio.LimitOverrunError as e:
        raise _Reject(413, "too_large", False, "请求头过长") from e

    lines = head.decode("latin-1").split("\r\n")
    parts = lines[0].split()
    if len(parts) < 3:
        raise _Reject(400, "bad_request", False, f"请求行格式不对: {lines[0][:100]!r}")
    method, path = parts[0].upper(), parts[1].split("?", 1)[0]

    headers: dict[str, str] = {}
    for line in lines[1:]:
        if not line or ":" not in line:
            continue
        key, _, value = line.partition(":")
        headers[key.strip().lower()] = value.strip()

    if headers.get("transfer-encoding"):
        raise _Reject(411, "length_required", False, "不支持分块传输，请带 Content-Length")
    try:
        length = int(headers.get("content-length") or "0")
    except ValueError as e:
        raise _Reject(400, "bad_request", False, "Content-Length 不是数字") from e
    if length < 0 or length > max_body:
        raise _Reject(413, "too_large", False, f"请求体 {length} 字节超过上限 {max_body}")

    body = b""
    if length:
        try:
            body = await asyncio.wait_for(reader.readexactly(length), timeout=READ_TIMEOUT)
        except asyncio.IncompleteReadError as e:
            raise _Reject(400, "bad_request", False,
                          f"请求体只收到 {len(e.partial)}/{length} 字节") from e
    return _Request(method=method, path=path, headers=headers, body=body)


def _check_token(req: _Request, token: str) -> None:
    provided = req.header("authorization")
    if provided.lower().startswith("bearer "):
        provided = provided[7:].strip()
    else:
        provided = req.header("x-ingest-token")
    # 定长比较，避免用 == 时按前缀提前返回而泄漏 token 长度信息
    if not provided or not hmac.compare_digest(
            provided.encode("utf-8"), token.encode("utf-8")):
        raise _Reject(401, "unauthorized", False, "token 不匹配")


def _extract_text(body: bytes) -> str:
    try:
        data = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as e:
        raise _Reject(400, "bad_request", False, f"请求体不是合法 JSON: {e}") from e
    if not isinstance(data, dict):
        raise _Reject(400, "bad_request", False, "请求体必须是 JSON 对象")
    # 接受 text / url / id 三种键：油猴发 text（链接或裸推文 ID），手敲 curl 时
    # 哪种顺手都行
    for key in ("text", "url", "id"):
        value = data.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    raise _Reject(400, "bad_request", False, "缺少 text / url / id 字段")


def _payload(r: ArchiveResult) -> dict:
    """把 ArchiveResult 折成给油猴的 JSON。

    retry 是给脚本的「傻瓜开关」：只有 failed 才值得重试；deleted / no_media /
    already 都是终态，反复重发没有意义（服务端本就幂等，重发只是白跑一趟）。
    ok 表示「这次请求被正常处理了」，故 deleted 也算 ok——帖子没了不是接口出错。
    """
    return {
        "ok": r.status != "failed",
        "key": r.key,
        "status": r.status,
        "canonical_url": r.canonical_url,
        "photos": r.photos,
        "videos": r.videos,
        "new_files": r.new_files,
        "duplicate_count": len(r.duplicates),
        "duplicates": [
            {"key": d.other_key, "url": d.other_canonical_url}
            for d in r.duplicates[:MAX_DUPLICATES]
        ],
        "detail": r.detail,
        "retry": r.status == "failed",
    }


async def _respond(writer: asyncio.StreamWriter, status: int, payload: dict) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    head = (
        f"HTTP/1.1 {status} {_REASONS.get(status, 'OK')}\r\n"
        "Content-Type: application/json; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        # 一问一答，不做 keep-alive：状态机简单，也免得客户端挂住半开连接
        "Connection: close\r\n"
        "\r\n"
    ).encode("latin-1")
    writer.write(head + body)
    try:
        await asyncio.wait_for(writer.drain(), timeout=WRITE_TIMEOUT)
    except (asyncio.TimeoutError, ConnectionError, OSError) as e:
        logger.warning("ingest：回写响应失败（客户端可能已断开）: %s", e)


async def _safe_close(writer: asyncio.StreamWriter) -> None:
    try:
        writer.close()
        await asyncio.wait_for(writer.wait_closed(), timeout=WRITE_TIMEOUT)
    except Exception:
        # 连接已断或关闭超时，都无需处理——这里再抛只会变成未处理异常
        pass


async def _notify(send: NotifySend | None, text: str) -> Any:
    if send is None:
        return None
    try:
        return await send(text)
    except Exception as e:
        # 回执是附带功能，发不出去绝不能影响归档本身
        logger.error("ingest：发送占位消息失败: %s", e)
        return None


async def _notify_edit(edit: NotifyEdit | None, pending: Any, text: str) -> None:
    if edit is None or pending is None:
        return
    try:
        await edit(pending, text)
    except Exception as e:
        logger.error("ingest：编辑回执失败: %s", e)


async def _notify_delete(
    delete: NotifyDelete | None, pending: Any, fallback_text: str,
) -> None:
    """撤回 pending 那条消息；撤不掉由调用方接的回调自己退路（见 NotifyDelete）。

    pending 为 None 表示压根没发过消息——这里什么都不做，那正是「一条都不发」。
    """
    if delete is None or pending is None:
        return
    try:
        await delete(pending, fallback_text)
    except Exception as e:
        logger.error("ingest：撤回占位消息失败: %s", e)


async def _placeholder_later(
    send: NotifySend | None,
    finished: asyncio.Event,
    text: str,
    delay: float,
) -> Any:
    """归档先完成就不发占位消息，到点还在跑才发一条（返回句柄供稍后编辑/撤回）。"""
    try:
        await asyncio.wait_for(finished.wait(), timeout=delay)
    except asyncio.TimeoutError:
        return await _notify(send, text)
    return None


def _log_result(key: str, r: ArchiveResult, elapsed: float) -> None:
    if r.status in ("ok", "no_media", "already", "already_deleted"):
        logger.info("ingest：归档 %s -> %s 图=%d 视频=%d 重复=%d 新文件=%d 耗时%.1fs%s",
                    key, r.status, r.photos, r.videos, len(r.duplicates), r.new_files,
                    elapsed, f" {r.detail}" if r.detail else "")
    else:
        logger.warning("ingest：归档 %s -> %s 耗时%.1fs%s", key, r.status, elapsed,
                       f" {r.detail}" if r.detail else "")
    if elapsed > 30:
        logger.warning("ingest：归档 %s 耗时 %.0fs，明显偏慢（网络或磁盘？）", key, elapsed)


async def _archive_locked(
    lock: asyncio.Lock,
    client,
    conn,
    ref: PostRef,
    *,
    archive_timeout: float,
    lock_wait: float,
) -> ArchiveResult | None:
    """抢到归档锁后归档一条。抢不到锁返回 None，由调用方回 503。

    与 bot handler 完全同构：全局串行、等锁有上限、归档整体有硬超时。
    """
    if lock.locked():
        logger.warning("ingest：已有归档在处理，%s 排队等待", ref.key)
    try:
        await asyncio.wait_for(lock.acquire(), timeout=lock_wait)
    except asyncio.TimeoutError:
        logger.warning("ingest：等待归档锁超过 %.0fs 未获得，放弃 %s", lock_wait, ref.key)
        return None
    try:
        t0 = time.monotonic()
        try:
            r = await asyncio.wait_for(
                archive_post(client, conn, ref), timeout=archive_timeout)
        except asyncio.TimeoutError:
            r = ArchiveResult(
                key=ref.key, status="failed",
                detail=f"归档超过 {archive_timeout:.0f}s 未完成，已终止（疑似卡死）")
            logger.error("ingest：归档 %s 超过 %.0fs 未完成，强制终止并释放锁",
                         ref.key, archive_timeout)
        except Exception as e:
            r = ArchiveResult(key=ref.key, status="failed",
                              detail=f"{type(e).__name__}: {e}")
            logger.exception("ingest：归档 %s 发生意外异常", ref.key)
        elapsed = time.monotonic() - t0
    finally:
        lock.release()
    _log_result(ref.key, r, elapsed)
    return r


def make_handler(
    *,
    conn,
    lock: asyncio.Lock,
    get_client,
    token: str,
    format_result: Formatter | None = None,
    header: str = "",
    notify_send: NotifySend | None = None,
    notify_edit: NotifyEdit | None = None,
    notify_delete: NotifyDelete | None = None,
    notify_already: bool = True,
    on_network_failure: NetworkFailureHook | None = None,
    archive_timeout: float = ARCHIVE_TIMEOUT,
    lock_wait: float = LOCK_WAIT,
    placeholder_delay: float = PLACEHOLDER_DELAY,
    max_body: int = INGEST_MAX_BODY,
):
    """造一个 asyncio.start_server 用的连接回调。

    get_client 是取值器而非客户端本身：bot 遇到网络故障会换掉 bot_data["client"]，
    取值器保证这里永远拿到当前那个，而不是启动时那个已经废弃的。

    header 会作为首行加在本接口发出的每条消息前，好让收件人一眼分出手动转发的
    链接与自动归档的来源。

    默认**每个请求回一条**，包括 already / already_deleted：回执条数对应的是调用方
   报了「几次归档请求」，不是「服务端归档了几条」。同一次点赞被客户端报来两次
   属于客户端的 bug，该在客户端修（见 userscript 里点击兜底那条），服务端分不清
   它和「用户确实又点了一次赞」，替它静音就会把真话也一起吞掉。

    notify_already=False 则给后者留一个正当出口：结果是 already / already_deleted
   时不回——「我确实又点了一次赞，但不想被它打扰」。只该由调用方按需打开，且只影响
   本接口。静音时若已经发过占位消息，要用 notify_delete 撤掉，故那个开关与它是一对
   （没接撤回回调时会退回照常回执：宁可多发一条，也不留下一条死转圈的消息）。
    """

    def titled(text: str) -> str:
        return f"{header}\n{text}" if header else text

    def render(r: ArchiveResult) -> str:
        return titled(format_result(r) if format_result else f"{r.status}: {r.key}")

    async def settle(pending: Any, text: str) -> None:
        """把结果送到收件人：发过占位就原地编辑，没发过（归档够快）就现在发。"""
        if pending is None:
            await _notify(notify_send, text)
        else:
            await _notify_edit(notify_edit, pending, text)

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = _peer_of(writer)
        try:
            req = await _read_request(reader, max_body)
            logger.info("ingest：请求 remote=%s method=%s path=%s",
                        peer, req.method, req.path)
            # 先鉴权再记内容：未授权的请求不该把它的 body 写进日志
            _check_token(req, token)

            if req.path == "/health":
                if req.method != "GET":
                    raise _Reject(405, "method_not_allowed", False, "只接受 GET")
                await _respond(writer, 200, {"ok": True, "service": "tla-ingest"})
                return

            if req.path != "/ingest":
                raise _Reject(404, "not_found", False, f"未知路径 {req.path!r}")
            if req.method != "POST":
                raise _Reject(405, "method_not_allowed", False, "只接受 POST")

            text = _extract_text(req.body)
            ref = extract_one(text)
            if ref is None:
                raise _Reject(400, "invalid_link", False,
                              f"无法解析出支持的帖子链接: {text[:200]!r}")
            logger.info("ingest：归档请求 remote=%s key=%s", peer, ref.key)

            # 占位消息不立刻发（见 PLACEHOLDER_DELAY）：短平快的归档直接出结果，
            # 只有长视频这类才先发一条「⏳」让人知道在跑。
            finished = asyncio.Event()
            placeholder = asyncio.create_task(_placeholder_later(
                notify_send, finished, titled("⏳ 归档中…"), placeholder_delay))
            try:
                result = await _archive_locked(
                    lock, get_client(), conn, ref,
                    archive_timeout=archive_timeout, lock_wait=lock_wait)
            finally:
                finished.set()
                # 必须 await 到它：它可能已经发出了一条占位消息，不拿到句柄就
                # 没人能把它编辑成结果，那条消息会永远停在「⏳ 归档中…」
                pending = await placeholder

            if result is None:
                await settle(pending, titled(
                    "⏳ 上一条还在处理中，本条已放弃；稍后重试即可"))
                raise _Reject(503, "busy", True, "等待归档锁超时")

            if not notify_already and result.done_before and notify_delete is not None:
                # 结果本来就是「已归档过」而不发回执（notify_already=False）。
                # 没发过占位消息时（pending is None）这里什么都不做，那正是
                # 「一条都不发」；发过就必须撤掉，否则它会永远停在「⏳ 归档中…」。
                await _notify_delete(notify_delete, pending, render(result))
            else:
                await settle(pending, render(result))
            if result.status == "failed" and on_network_failure is not None:
                await on_network_failure(result.detail)
            await _respond(writer, 200, _payload(result))
        except _Reject as e:
            logger.warning("ingest：拒绝 remote=%s code=%d error=%s%s", peer, e.status,
                           e.error, f"（{e.detail}）" if e.detail else "")
            await _respond(writer, e.status, {"ok": False, "error": e.error,
                                              "retry": e.retry, "detail": e.detail})
        except asyncio.TimeoutError:
            logger.warning("ingest：读取请求超时 remote=%s", peer)
            await _respond(writer, 408,
                           {"ok": False, "error": "read_timeout", "retry": True})
        except Exception:
            # 兜住一切：未捕获的异常会被 asyncio 记成「未处理任务异常」，刷屏且难查
            logger.exception("ingest：处理请求发生意外异常 remote=%s", peer)
            await _respond(writer, 500,
                           {"ok": False, "error": "internal", "retry": True})
        finally:
            await _safe_close(writer)

    return handle


async def start_server(
    *,
    conn,
    lock: asyncio.Lock,
    get_client,
    token: str,
    host: str,
    port: int,
    **kwargs,
) -> asyncio.Server:
    """起接口服务。kwargs 原样转给 make_handler。"""
    handler = make_handler(conn=conn, lock=lock, get_client=get_client,
                           token=token, **kwargs)
    # limit：StreamReader 缓冲上限，防超长请求行/请求头把内存撑爆
    return await asyncio.start_server(handler, host, port, limit=8192)


def bound_addresses(server: asyncio.Server) -> str:
    """监听地址的展示串，用于启动日志（填错了这里一眼能看出来）。"""
    addrs = [f"{s.getsockname()[0]}:{s.getsockname()[1]}" for s in (server.sockets or ())]
    return ", ".join(addrs) if addrs else "(未知)"
