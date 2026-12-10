"""单线程子进程 I/O 监督器。

原实现为每个轮次启动 3 个线程（stdout 读取、stderr 读取、进程回收），
32 轮暂停即占用 96 个服务线程。这里改为**一个**后台线程 + epoll
（``selectors``）同时监督所有检具子进程：

* 每轮只注册 3 个可读 fd：stdout、stderr 以及 Linux ``pidfd``；
* 子进程退出由 pidfd 可读事件感知（内核 < 5.3 或 Python 未提供
  ``os.pidfd_open`` 时退化为每 0.2s ``Popen.poll()`` 轮询）；
* 事件按 fd 就绪顺序解析，进程退出前先把 stdout 管道中剩余事件
  排干，保证 ``received`` / ``drained`` 先于终态收口被处理。

线程占用因此与轮次数无关：主线程 + HTTP 服务线程 + 本监督线程。
"""

from __future__ import annotations

import os
import selectors
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional

READ_SIZE = 65536
# 没有 pidfd 时的兜底轮询间隔；同时给 select 一个上限，避免永久阻塞。
SELECT_TIMEOUT = 0.2


@dataclass(eq=False)
class _ChildPipes:
    round: Any
    stdout_fd: int
    stderr_fd: int
    pidfd: Optional[int] = None
    stdout_open: bool = True
    stderr_open: bool = True
    stdout_buf: bytearray = field(default_factory=bytearray)
    stderr_buf: bytearray = field(default_factory=bytearray)
    finished: bool = False


class GaugeSupervisor:
    """用单个线程多路复用全部检具子进程的管道与退出事件。"""

    def __init__(self,
                 on_event: Callable[[Any, str], None],
                 on_exit: Callable[[Any, Optional[int]], None],
                 on_stderr: Optional[Callable[[Any, str], None]] = None):
        self._on_event = on_event
        self._on_exit = on_exit
        self._on_stderr = on_stderr

        self._selector = selectors.DefaultSelector()
        self._wake_r, self._wake_w = os.pipe()
        os.set_blocking(self._wake_r, False)
        os.set_blocking(self._wake_w, False)
        self._selector.register(self._wake_r, selectors.EVENT_READ,
                                ("wake", None))

        self._pending: List[_ChildPipes] = []
        self._pending_lock = threading.Lock()
        self._active: List[_ChildPipes] = []
        self._thread: Optional[threading.Thread] = None
        self._thread_lock = threading.Lock()
        self._stopping = False

    # ------------------------------------------------------------ public
    def register(self, round_obj: Any) -> None:
        """接管一个刚 Popen 出来的轮次（可从任意线程调用）。"""
        proc = round_obj.proc
        child = _ChildPipes(
            round=round_obj,
            stdout_fd=proc.stdout.fileno(),
            stderr_fd=proc.stderr.fileno(),
        )
        try:
            child.pidfd = os.pidfd_open(proc.pid)  # type: ignore[attr-defined]
        except (AttributeError, OSError):
            child.pidfd = None
        with self._pending_lock:
            self._pending.append(child)
        self._ensure_thread()
        self._wake()

    def stop(self) -> None:
        self._stopping = True
        self._wake()

    # ------------------------------------------------------------ internals
    def _ensure_thread(self) -> None:
        with self._thread_lock:
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(
                    target=self._run, name="gauge-supervisor", daemon=True)
                self._thread.start()

    def _wake(self) -> None:
        try:
            os.write(self._wake_w, b"\x00")
        except (BlockingIOError, OSError):
            pass

    def _drain_wake(self) -> None:
        while True:
            try:
                if not os.read(self._wake_r, 4096):
                    return
            except BlockingIOError:
                return
            except OSError:
                return

    def _register_pending(self) -> None:
        with self._pending_lock:
            pending, self._pending = self._pending, []
        for child in pending:
            self._active.append(child)
            for kind, fd in (("stdout", child.stdout_fd),
                             ("stderr", child.stderr_fd)):
                try:
                    os.set_blocking(fd, False)
                    self._selector.register(fd, selectors.EVENT_READ,
                                            (kind, child))
                except (OSError, ValueError):
                    self._close_stream(child, kind)
            if child.pidfd is not None:
                try:
                    self._selector.register(child.pidfd, selectors.EVENT_READ,
                                            ("exit", child))
                except (OSError, ValueError):
                    try:
                        os.close(child.pidfd)
                    except OSError:
                        pass
                    child.pidfd = None

    def _run(self) -> None:
        while not self._stopping:
            self._register_pending()
            try:
                events = self._selector.select(SELECT_TIMEOUT)
            except OSError:
                events = []
            if self._stopping:
                break
            if any(key.data[0] == "wake" for key, _ in events):
                self._drain_wake()
                self._register_pending()
            exits: List[_ChildPipes] = []
            for key, _mask in events:
                kind, child = key.data
                if kind == "stdout":
                    self._read_stream(child, "stdout")
                elif kind == "stderr":
                    self._read_stream(child, "stderr")
                elif kind == "exit":
                    exits.append(child)
            for child in exits:
                self._finish(child)
            self._poll_without_pidfd()
        self._close_selector()

    def _poll_without_pidfd(self) -> None:
        for child in list(self._active):
            if child.finished or child.pidfd is not None:
                continue
            try:
                rc = child.round.proc.poll()
            except OSError:
                rc = None
            if rc is not None:
                self._finish(child)

    def _finish(self, child: _ChildPipes) -> None:
        if child.finished:
            return
        # 先排干管道里剩余的事件（received / drained / exit_before_drain），
        # 再做终态收口，消除“进程退出”与“事件读取”的竞态。
        self._read_stream(child, "stdout")
        self._read_stream(child, "stderr")
        self._close_stream(child, "stdout")
        self._close_stream(child, "stderr")
        if child.pidfd is not None:
            try:
                self._selector.unregister(child.pidfd)
            except (KeyError, ValueError):
                pass
            try:
                os.close(child.pidfd)
            except OSError:
                pass
            child.pidfd = None
        child.finished = True
        if child in self._active:
            self._active.remove(child)

        proc = child.round.proc
        try:
            if getattr(proc, "stdin", None) is not None:
                proc.stdin.close()
        except (OSError, ValueError):
            pass
        rc: Optional[int] = None
        try:
            rc = proc.poll()
            if rc is None:
                rc = proc.wait(timeout=1.0)
        except Exception:  # noqa: BLE001 - 回收失败不应拖垮监督线程
            rc = proc.returncode
        self._on_exit(child.round, rc)

    # ------------------------------------------------------------ streams
    def _read_stream(self, child: _ChildPipes, which: str) -> None:
        if which == "stdout":
            if not child.stdout_open:
                return
            fd, buf = child.stdout_fd, child.stdout_buf
        else:
            if not child.stderr_open:
                return
            fd, buf = child.stderr_fd, child.stderr_buf

        while True:
            try:
                chunk = os.read(fd, READ_SIZE)
            except BlockingIOError:
                return
            except OSError:
                chunk = b""
            if not chunk:
                self._flush_partial(child, which, buf)
                self._close_stream(child, which)
                return
            buf.extend(chunk)
            self._extract_lines(child, which, buf)

    def _extract_lines(self, child: _ChildPipes, which: str,
                       buf: bytearray) -> None:
        while True:
            idx = buf.find(b"\n")
            if idx < 0:
                return
            line = bytes(buf[:idx])
            del buf[:idx + 1]
            self._emit(child.round, which, line)

    def _flush_partial(self, child: _ChildPipes, which: str,
                       buf: bytearray) -> None:
        if buf:
            line = bytes(buf)
            buf.clear()
            self._emit(child.round, which, line)

    def _emit(self, round_obj: Any, which: str, raw: bytes) -> None:
        text = raw.decode("utf-8", "replace").strip()
        if not text:
            return
        if which == "stdout":
            self._on_event(round_obj, text)
        elif self._on_stderr is not None:
            self._on_stderr(round_obj, text)

    def _close_stream(self, child: _ChildPipes, which: str) -> None:
        if which == "stdout":
            if not child.stdout_open:
                return
            child.stdout_open = False
            fd = child.stdout_fd
            stream = getattr(child.round.proc, "stdout", None)
        else:
            if not child.stderr_open:
                return
            child.stderr_open = False
            fd = child.stderr_fd
            stream = getattr(child.round.proc, "stderr", None)
        try:
            self._selector.unregister(fd)
        except (KeyError, ValueError, OSError):
            pass
        try:
            if stream is not None:
                stream.close()
            else:
                os.close(fd)
        except (OSError, ValueError):
            pass

    def _close_selector(self) -> None:
        for fd in (self._wake_r, self._wake_w):
            try:
                self._selector.unregister(fd)
            except (KeyError, ValueError):
                pass
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            self._selector.close()
        except OSError:
            pass
