"""信号发送层：排查服务自身充当“触发程序”。

每个编号触发通过 libc ``sigqueue(2)`` 发送，编号放在
``union sigval.sival_int`` 中随信号投递；也保留 ``kill(2)`` 裸信号
模式用于对照。

关键事实（已在 Linux 6.8 / x86_64 实测）：
* ``sigqueue`` 返回 0 只表示内核接受了信号；
* 对普通信号（SIGUSR1=10），接收端阻塞期间的多个实例会被内核合并，
  只保留第一个待决实例的 siginfo（编号 11），后续编号的发送调用
  依然全部成功；
* 对实时信号（SIGRTMIN=34，glibc 取值），每个实例排队并按序投递。
"""

from __future__ import annotations

import ctypes
import os
import signal as _signal
from typing import Any, Dict

_libc = ctypes.CDLL("libc.so.6", use_errno=True)


class _Sigval(ctypes.Union):
    _fields_ = [
        ("sival_int", ctypes.c_int),
        ("sival_ptr", ctypes.c_void_p),
    ]


_libc.sigqueue.argtypes = [ctypes.c_int, ctypes.c_int, _Sigval]
_libc.sigqueue.restype = ctypes.c_int
_libc.kill.argtypes = [ctypes.c_int, ctypes.c_int]
_libc.kill.restype = ctypes.c_int

# Linux x86_64 + glibc：SIGUSR1=10；SIGRTMIN=34（内核实时段从 32 起，
# glibc 保留前两个用于 NPTL）。以 Python 运行时常量为准，并允许环境覆盖。
SIGNAL_NORMAL = int(_signal.SIGUSR1)
SIGNAL_REALTIME = int(getattr(_signal, "SIGRTMIN", 34))

MODE_NORMAL = "normal"
MODE_REALTIME = "realtime"
MODES = (MODE_NORMAL, MODE_REALTIME)

SIGNAL_BY_MODE = {
    MODE_NORMAL: SIGNAL_NORMAL,
    MODE_REALTIME: SIGNAL_REALTIME,
}

SIGNAL_NAME = {
    SIGNAL_NORMAL: "SIGUSR1",
    SIGNAL_REALTIME: "SIGRTMIN",
}


def signal_for_mode(mode: str) -> int:
    try:
        return SIGNAL_BY_MODE[mode]
    except KeyError:
        raise ValueError(f"unsupported mode {mode!r}, want one of {MODES}")


def send_trigger(pid: int, sig: int, trigger_id: int,
                 method: str = "sigqueue") -> Dict[str, Any]:
    """发送一个编号触发，返回可直接序列化的发送记录。

    与现场触发程序一致：只要系统调用返回 0 就记为发送成功，
    信号是否被内核合并/实际投递不在发送方可见范围内。
    """
    record: Dict[str, Any] = {
        "id": int(trigger_id),
        "pid": int(pid),
        "signal": int(sig),
        "signal_name": SIGNAL_NAME.get(int(sig), f"signal-{sig}"),
        "method": method,
        "ok": False,
        "rc": -1,
        "errno": 0,
        "error": None,
    }

    if method == "kill":
        rc = _libc.kill(int(pid), int(sig))
    elif method == "sigqueue":
        value = _Sigval()
        value.sival_int = int(trigger_id)
        rc = _libc.sigqueue(int(pid), int(sig), value)
    else:
        raise ValueError(f"unknown send method {method!r}")

    err = ctypes.get_errno()
    record["rc"] = int(rc)
    if rc == 0:
        record["ok"] = True
    else:
        record["errno"] = int(err)
        record["error"] = os.strerror(err) if err else "send failed"
    return record
