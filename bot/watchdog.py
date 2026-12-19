"""轮询看门狗：长时间收不到成功的 getUpdates 响应就直接结束进程。

下层硬超时只能处理事件循环还能调度的情况；事件循环被阻塞、长轮询卡死时
进程会一直活着却不再处理消息。看门狗放在独立线程里，不受事件循环影响，
超时后由外部 supervisor 重新拉起进程。
"""

from __future__ import annotations

import os
import threading
import time
from typing import Any, Callable, Optional

from telegram.request import HTTPXRequest


class HeartbeatHTTPXRequest(HTTPXRequest):
    """get_updates 专用请求类：HTTP 2xx 返回后刷新心跳。"""

    def __init__(self, on_poll_success: Callable[[], None], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._on_poll_success = on_poll_success

    async def do_request(self, *args: Any, **kwargs: Any):
        result = await super().do_request(*args, **kwargs)
        if 200 <= result[0] < 300:
            self._on_poll_success()
        return result


class PollWatchdog:
    """只在 run_polling 会话期间生效的轮询看门狗。

    重启退避和优雅退出时没有轮询是正常的，故由 begin_session / end_session
    划定检查范围；进程内重建 Application 时复用同一个实例。
    """

    def __init__(
        self,
        *,
        check_interval: float,
        stale_seconds: float,
        startup_grace_seconds: float,
    ) -> None:
        self._check_interval = check_interval
        self._stale_seconds = stale_seconds
        self._startup_grace_seconds = startup_grace_seconds
        self._lock = threading.Lock()
        self._active = False
        self._session_started_at = 0.0
        self._last_success: Optional[float] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        with self._lock:
            if self._thread is not None:
                return
            thread = threading.Thread(
                target=self._loop, name="poll-watchdog", daemon=True)
            self._thread = thread
        thread.start()

    def begin_session(self) -> None:
        with self._lock:
            self._active = True
            self._session_started_at = time.monotonic()
            self._last_success = None

    def end_session(self) -> None:
        with self._lock:
            self._active = False

    def record_poll_success(self) -> None:
        with self._lock:
            if self._active:
                self._last_success = time.monotonic()

    def _loop(self) -> None:
        while True:
            time.sleep(self._check_interval)
            reason = self._check(time.monotonic())
            if reason is not None:
                _hard_exit(reason)

    def _check(self, now: float) -> Optional[str]:
        with self._lock:
            if not self._active:
                return None
            if self._last_success is None:
                elapsed = now - self._session_started_at
                if elapsed > self._startup_grace_seconds:
                    return (
                        f"看门狗：启动后 {elapsed:.0f}s 内没有成功的 getUpdates"
                        f"（宽限 {self._startup_grace_seconds:g}s），强制退出")
                return None
            elapsed = now - self._last_success
            if elapsed > self._stale_seconds:
                return (
                    f"看门狗：已有 {elapsed:.0f}s 没有成功的 getUpdates"
                    f"（阈值 {self._stale_seconds:g}s），强制退出")
            return None


def _hard_exit(reason: str) -> None:
    """不碰 logging / asyncio：卡住的线程可能持着它们的锁。

    直接写 stderr（fd 2）后 os._exit，跳过本进程的重启逻辑和关闭流程，
    由外部 supervisor 拉起新进程。
    """
    try:
        os.write(2, f"{reason} pid={os.getpid()}\n".encode("utf-8", "replace"))
    except OSError:
        pass
    os._exit(1)
