"""归档进度：抓取/下载层上报事实，bot 与 ingest 各自决定怎么展示。

进度回调是同步的内存写入，绝不等待网络。展示方自己另起任务限速编辑消息，
这样「告诉用户正在重试」不会反过来把重试流程卡住。
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

logger = logging.getLogger("tla.progress")

# 两次进度编辑之间的最小间隔：Telegram 对同一消息的编辑有频率限制，
# 退避重试本身通常隔数秒，这个下限只用于合并极短时间内的连续事件。
MIN_EDIT_INTERVAL = 1.5


@dataclass(frozen=True)
class ProgressEvent:
    stage: str          # fetch_retry | fetch_404_retry | fetch_ok | download_start | download_retry
    what: str           # 正在处理的对象，如「抓取 123」或媒体文件名
    detail: str = ""    # 失败原因
    attempt: int = 0
    attempts: int = 0
    delay: float = 0.0


ProgressCallback = Callable[[ProgressEvent], None]


def format_progress(event: ProgressEvent) -> str:
    if event.stage == "fetch_retry":
        return (f"⏳ 抓取暂时失败（第 {event.attempt}/{event.attempts} 次）"
                f"：{event.detail}\n{event.delay:.0f}s 后重试…")
    if event.stage == "fetch_404_retry":
        return (f"⏳ 上游返回 404（复查 {event.attempt}/{event.attempts}）"
                f"：{event.detail}\n{event.delay:.0f}s 后再次请求…")
    if event.stage == "fetch_ok":
        return "⏳ 已取得帖子信息，准备下载…"
    if event.stage == "download_start":
        return f"⏳ 正在下载{event.what}…"
    if event.stage == "download_retry":
        return (f"⏳ 下载 {event.what} 暂时失败（第 {event.attempt}/{event.attempts} 次）"
                f"：{event.detail}\n{event.delay:.0f}s 后重试…")
    return f"⏳ 处理中…{event.detail}"


class ProgressReporter:
    """保存最新进度并唤醒展示方；只做内存操作。"""

    def __init__(self) -> None:
        self._version = 0
        self._latest: Optional[ProgressEvent] = None
        self._changed = asyncio.Event()

    @property
    def version(self) -> int:
        return self._version

    @property
    def latest(self) -> Optional[ProgressEvent]:
        return self._latest

    def report(self, event: ProgressEvent) -> None:
        self._latest = event
        self._version += 1
        self._changed.set()

    async def wait_change(self, seen: int) -> tuple[int, Optional[ProgressEvent]]:
        while self._version == seen:
            self._changed.clear()
            if self._version != seen:
                break
            await self._changed.wait()
        return self._version, self._latest


SendFn = Callable[[str], Awaitable[Any]]
EditFn = Callable[[Any, str], Awaitable[None]]
DeleteFn = Callable[[Any], Awaitable[None]]


class StatusPresenter:
    """把一条任务的状态持续写到同一条 Telegram 消息上。

    send/edit/delete 必须「失败就抛异常」；超时、回退重发与吞异常都在这里统一做。
    整个展示只有这一个循环，所以进度编辑和最终结果不会并发、旧进度不可能晚到
    覆盖结果。
    """

    def __init__(
        self,
        reporter: ProgressReporter,
        *,
        send: SendFn,
        edit: EditFn,
        delete: Optional[DeleteFn] = None,
        initial_text: Optional[str] = None,
        placeholder_delay: float = 0.0,
        format_event: Callable[[ProgressEvent], str] = format_progress,
        label: str = "回执",
    ) -> None:
        self.reporter = reporter
        self._send = send
        self._edit = edit
        self._delete = delete
        self._initial_text = initial_text
        self._placeholder_delay = placeholder_delay
        self._format_event = format_event
        self._label = label
        self._final_text: Optional[str] = None
        self._discard = False
        self._done = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="StatusPresenter")

    @property
    def task(self) -> Optional[asyncio.Task]:
        return self._task

    def finish(self, text: str, *, discard: bool = False) -> None:
        """由任务执行方调用；同步返回，发送最终消息不占用归档 worker。"""
        self._final_text = text
        self._discard = discard
        self._done.set()

    def cancel(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()

    async def join(self) -> None:
        if self._task is not None:
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run(self) -> None:
        try:
            await self._drive()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("%s展示任务异常退出", self._label)

    async def _drive(self) -> None:
        start = time.monotonic()
        deadline = start + self._placeholder_delay
        wants_placeholder = self._initial_text is not None
        attempted = False
        pending = None
        seen = self.reporter.version
        dirty = False
        last_edit: Optional[float] = None

        while not self._done.is_set():
            now = time.monotonic()
            if wants_placeholder and not attempted and now >= deadline:
                version_before = self.reporter.version
                event = self.reporter.latest
                text = self._format_event(event) if event else self._initial_text
                attempted = True
                try:
                    pending = await self._send(text or "")
                    seen = version_before
                    last_edit = time.monotonic()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error("%s占位消息发送失败（结果会改发新消息）: %s",
                                 self._label, e)
                continue

            if attempted and pending is not None and dirty:
                if last_edit is None or now - last_edit >= MIN_EDIT_INTERVAL:
                    event = self.reporter.latest
                    text = self._format_event(event) if event else None
                    dirty = False
                    if text:
                        try:
                            await self._edit(pending, text)
                        except asyncio.CancelledError:
                            raise
                        except Exception as e:
                            logger.error("%s编辑进度失败（继续重试最终结果）: %s",
                                         self._label, e)
                        last_edit = time.monotonic()
                    continue

            timeout: Optional[float] = None
            if wants_placeholder and not attempted:
                timeout = max(0.0, deadline - time.monotonic())
            elif attempted and pending is not None and dirty:
                base = last_edit if last_edit is not None else time.monotonic()
                timeout = max(0.0, base + MIN_EDIT_INTERVAL - time.monotonic())

            change_task = asyncio.create_task(self.reporter.wait_change(seen))
            done_task = asyncio.create_task(self._done.wait())
            waiters = {change_task, done_task}
            done, still = await asyncio.wait(
                waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
            for task in still:
                task.cancel()
            if still:
                await asyncio.gather(*still, return_exceptions=True)
            if done_task in done:
                break
            if change_task in done:
                seen, _ = change_task.result()
                dirty = True

        final = self._final_text or "处理结束"
        if self._discard:
            if attempted and pending is not None and self._delete is not None:
                try:
                    await self._delete(pending)
                    return
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error("%s撤回占位消息失败，改为写入结果: %s", self._label, e)
            elif not attempted or pending is None:
                return

        if attempted and pending is not None:
            try:
                await self._edit(pending, final)
                return
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("%s编辑最终结果失败，改为重发: %s", self._label, e)
        try:
            await self._send(final)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error("%s发送最终结果失败: %s", self._label, e)
