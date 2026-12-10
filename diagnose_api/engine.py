"""轮次引擎：管理检具 ELF 子进程、批次触发、实收事件与对账判定。

轮次状态机::

    starting -> paused -> resuming -> drained            （收到 drained 事件，确认排空）
                                    -> receiver_exited  （接收端在 drained 前退出）
                    \\-> cancelled / error / drain_timeout

对账规则（严格满足排查语义）：
* 发送失败的编号            -> send_failed
* 发送成功且出现在实收序列 -> received
* 发送成功、未收到、且已确认本轮排空 -> merged（普通信号被内核合并）
* 发送成功、未收到、但排空未确认（接收端先退出/超时/取消）
                          -> pending_verify（保留待核，下一轮可继续试跑）
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from .signals import MODES, send_trigger

MAX_IDS_PER_BATCH = 32

# 轮次状态
STATUS_STARTING = "starting"
STATUS_PAUSED = "paused"
STATUS_RESUMING = "resuming"
STATUS_DRAINED = "drained"
STATUS_RECEIVER_EXITED = "receiver_exited"
STATUS_DRAIN_TIMEOUT = "drain_timeout"
STATUS_CANCELLED = "cancelled"
STATUS_ERROR = "error"

TERMINAL_STATUSES = {
    STATUS_DRAINED,
    STATUS_RECEIVER_EXITED,
    STATUS_DRAIN_TIMEOUT,
    STATUS_CANCELLED,
    STATUS_ERROR,
}

# 逐条编号的判定
VERDICT_RECEIVED = "received"
VERDICT_MERGED = "merged"
VERDICT_PENDING = "pending_verify"
VERDICT_SEND_FAILED = "send_failed"


class RoundError(Exception):
    """带 HTTP 状态码的业务错误。"""

    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.message = message


def now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime()) + \
        f".{int((time.time() % 1) * 1000):03d}" + \
        time.strftime("%z")


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


@dataclass
class Round:
    round_id: str
    mode: str
    exit_before_drain: bool
    gauge_bin: str
    data_dir: Path
    drain_idle_ms: int = 400

    status: str = STATUS_STARTING
    created_at: str = field(default_factory=now_iso)
    paused_at: Optional[str] = None
    resumed_at: Optional[str] = None
    terminal_at: Optional[str] = None

    proc: Optional[subprocess.Popen] = None
    pid: Optional[int] = None
    signal_no: Optional[int] = None
    returncode: Optional[int] = None

    batches: List[Dict[str, Any]] = field(default_factory=list)
    receipts: List[Dict[str, Any]] = field(default_factory=list)
    events: List[Dict[str, Any]] = field(default_factory=list)

    sent_ids: set = field(default_factory=set)
    drained_confirmed: bool = False
    reconcile_reason: Optional[str] = None
    diagnosis: Optional[str] = None

    paused_ready: threading.Event = field(default_factory=threading.Event)
    terminal_event: threading.Event = field(default_factory=threading.Event)
    cancel_requested: bool = False
    stdout_thread: Optional[threading.Thread] = field(default=None, repr=False)

    state_dir: Path = field(init=False)
    report_path: Path = field(init=False)

    def __post_init__(self) -> None:
        self.state_dir = self.data_dir / "rounds" / self.round_id / "gauge"
        self.report_path = self.data_dir / "rounds" / self.round_id / "report.json"
        self.state_dir.mkdir(parents=True, exist_ok=True)


class RoundManager:
    def __init__(self, gauge_bin: str, data_dir: str | Path):
        self.gauge_bin = gauge_bin
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.audit_path = self.data_dir / "audit.jsonl"
        self._rounds: Dict[str, Round] = {}
        self._lock = threading.RLock()
        self._file_lock = threading.Lock()

        if not os.path.isfile(gauge_bin) or not os.access(gauge_bin, os.X_OK):
            # 不致命：健康检查会暴露，创建轮次时给出 503。
            pass

    # ------------------------------------------------------------------ audit
    def audit(self, round_id: Optional[str], action: str,
              payload: Optional[Dict[str, Any]] = None) -> None:
        entry = {"at": now_iso(), "round_id": round_id,
                 "action": action, "payload": payload or {}}
        line = json.dumps(entry, ensure_ascii=False) + "\n"
        try:
            with self._file_lock:
                with open(self.audit_path, "a", encoding="utf-8") as fh:
                    fh.write(line)
        except OSError:
            pass

    def _write_report(self, r: Round) -> None:
        try:
            with self._file_lock:
                r.report_path.parent.mkdir(parents=True, exist_ok=True)
                tmp = r.report_path.with_suffix(".json.tmp")
                tmp.write_text(json.dumps(self.snapshot(r), ensure_ascii=False,
                                          indent=2), encoding="utf-8")
                os.replace(tmp, r.report_path)
        except OSError:
            pass

    # ------------------------------------------------------------------ query
    def list_rounds(self) -> List[Dict[str, Any]]:
        with self._lock:
            rounds = sorted(self._rounds.values(), key=lambda x: x.created_at,
                            reverse=True)
            return [self._summary(r) for r in rounds]

    def get(self, round_id: str) -> Round:
        with self._lock:
            r = self._rounds.get(round_id)
        if r is None:
            raise RoundError(404, f"round {round_id} not found")
        return r

    def active_round_count(self) -> int:
        with self._lock:
            return sum(1 for r in self._rounds.values()
                       if r.status not in TERMINAL_STATUSES)

    def snapshot(self, r: Round) -> Dict[str, Any]:
        with self._lock:
            reconciliation: List[Dict[str, Any]] = []
            for b in r.batches:
                for res in b["results"]:
                    reconciliation.append({
                        "batch_index": b["batch_index"],
                        "batch_id": b["batch_id"],
                        "id": res["id"],
                        "send_ok": res["ok"],
                        "send": {k: v for k, v in res.items()
                                 if k not in ("id", "batch_index")},
                        "received": any(rc["id"] == res["id"]
                                        for rc in r.receipts),
                        "received_order": next(
                            (rc["order"] for rc in r.receipts
                             if rc["id"] == res["id"]), None),
                        "verdict": res.get("verdict"),
                    })

            counts = {
                "sent": sum(len(b["ids"]) for b in r.batches),
                "send_ok": sum(1 for b in r.batches for x in b["results"]
                               if x["ok"]),
                "send_failed": sum(1 for b in r.batches for x in b["results"]
                                   if not x["ok"]),
                "received": len(r.receipts),
                "merged": sum(1 for x in reconciliation
                              if x["verdict"] == VERDICT_MERGED),
                "pending_verify": sum(1 for x in reconciliation
                                       if x["verdict"] == VERDICT_PENDING),
            }

            return {
                "round_id": r.round_id,
                "mode": r.mode,
                "status": r.status,
                "exit_before_drain": r.exit_before_drain,
                "created_at": r.created_at,
                "paused_at": r.paused_at,
                "resumed_at": r.resumed_at,
                "terminal_at": r.terminal_at,
                "gauge_pid": r.pid,
                "signal_no": r.signal_no,
                "gauge_returncode": r.returncode,
                "drained_confirmed": r.drained_confirmed,
                "reconcile_reason": r.reconcile_reason,
                "drain_idle_ms": r.drain_idle_ms,
                "batches": [json.loads(json.dumps(b, ensure_ascii=False))
                            for b in r.batches],
                "receipts": [dict(rc) for rc in r.receipts],
                "received_order": [rc["id"] for rc in r.receipts],
                "reconciliation": reconciliation,
                "summary": counts,
                "diagnosis": self._diagnosis(r, counts),
                "events": list(r.events[-200:]),
            }

    def _summary(self, r: Round) -> Dict[str, Any]:
        snap = self.snapshot(r)
        return {
            "round_id": r.round_id,
            "mode": r.mode,
            "status": r.status,
            "exit_before_drain": r.exit_before_drain,
            "created_at": r.created_at,
            "gauge_pid": r.pid,
            "signal_no": r.signal_no,
            "summary": snap["summary"],
            "received_order": snap["received_order"],
            "diagnosis": snap["diagnosis"],
        }

    def _diagnosis(self, r: Round, c: Dict[str, int]) -> str:
        if r.status == STATUS_STARTING:
            return "检具样例启动中。"
        if r.status == STATUS_PAUSED:
            return ("检具已暂停接收（触发信号被阻塞），现在可分批发送编号触发；"
                    "发送结果只代表内核接受。")
        if r.status == STATUS_RESUMING:
            return "已下达恢复指令，正在等待检具排空确认。"
        if r.status == STATUS_CANCELLED:
            return "本轮已被人工取消；未确认的已发编号保留待核。"
        if r.status == STATUS_ERROR:
            return f"轮次异常：{r.events[-1].get('message', 'unknown error') if r.events else 'unknown'}"

        if r.status == STATUS_DRAINED:
            if r.mode == "normal" and c["merged"] > 0:
                return (f"排空已确认：{c['send_ok']} 次发送全部成功，"
                        f"实收 {c['received']} 个编号 {self._fmt_ids(r)}；"
                        f"发送成功却未收到的 {c['merged']} 个编号"
                        f"（{self._merged_ids(r)}）判定为【合并】——"
                        "普通信号 SIGUSR1 不排队，暂停期间重复实例被内核合并，"
                        "仅保留首个待决编号。")
            if r.mode == "realtime" and c["merged"] == 0 and c["send_ok"] > 0:
                return (f"排空已确认：{c['send_ok']} 次发送全部成功，"
                        f"实收 {c['received']} 个编号，顺序为 "
                        f"{self._fmt_ids(r)}；实时信号 SIGRTMIN 逐条排队，无合并。")
            if c["send_failed"] > 0:
                return (f"排空已确认：{c['send_failed']} 个编号发送失败"
                        "（见批次记录 errno），其余按实收/合并判定。")
            return (f"排空已确认：实收 {c['received']} 个编号；"
                    f"合并 {c['merged']} 个；待核 {c['pending_verify']} 个。")

        # receiver_exited / drain_timeout
        return (f"接收端在确认排空之前退出（returncode={r.returncode}）："
                f"实收 {c['received']} 个编号 {self._fmt_ids(r)}；"
                f"另有 {c['pending_verify']} 个已发送成功但未收到的编号"
                "保留为【待核】，不得判定合并；请发起下一轮试跑复核。")

    @staticmethod
    def _fmt_ids(r: Round) -> str:
        return "[" + ", ".join(str(rc["id"]) for rc in r.receipts) + "]"

    @staticmethod
    def _merged_ids(r: Round) -> str:
        ids = [res["id"] for b in r.batches for res in b["results"]
               if res.get("verdict") == VERDICT_MERGED]
        return "[" + ", ".join(str(i) for i in ids) + "]"

    # ------------------------------------------------------------------ create
    def create_round(self, mode: str, exit_before_drain: bool = False,
                     drain_idle_ms: int = 400,
                     start_timeout: float = 8.0) -> Round:
        if mode not in MODES:
            raise RoundError(400, f"mode must be one of {list(MODES)}, got {mode!r}")
        if not os.path.isfile(self.gauge_bin) or not os.access(self.gauge_bin, os.X_OK):
            raise RoundError(
                503,
                f"gauge ELF not found or not executable: {self.gauge_bin}；"
                "请先运行 scripts/build_elf.sh 或使用 Docker 镜像。")
        drain_idle_ms = max(10, min(int(drain_idle_ms), 10000))

        round_id = _new_id("r")
        r = Round(round_id=round_id, mode=mode,
                  exit_before_drain=bool(exit_before_drain),
                  gauge_bin=self.gauge_bin, data_dir=self.data_dir,
                  drain_idle_ms=drain_idle_ms)
        with self._lock:
            self._rounds[round_id] = r

        cmd = [self.gauge_bin, "--mode", mode,
               "--state-dir", str(r.state_dir),
               "--drain-idle-ms", str(drain_idle_ms)]
        if r.exit_before_drain:
            cmd.append("--exit-before-drain")

        try:
            r.proc = subprocess.Popen(
                cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, text=True, bufsize=1,
                cwd=str(self.data_dir),
                env={**os.environ, "GAUGE_ROUND_ID": round_id},
            )
        except OSError as exc:
            r.status = STATUS_ERROR
            r.events.append({"at": now_iso(), "event": "spawn_failed",
                             "message": str(exc)})
            r.terminal_event.set()
            self.audit(round_id, "create_failed", {"error": str(exc)})
            raise RoundError(503, f"无法启动检具 ELF：{exc}") from exc

        stdout_t = threading.Thread(target=self._read_stdout, args=(r,),
                                     name=f"gauge-stdout-{round_id}", daemon=True)
        stderr_t = threading.Thread(target=self._read_stderr, args=(r,),
                                    name=f"gauge-stderr-{round_id}", daemon=True)
        reap_t = threading.Thread(target=self._reap, args=(r,),
                                  name=f"gauge-reap-{round_id}", daemon=True)
        r.stdout_thread = stdout_t
        stdout_t.start()
        stderr_t.start()
        reap_t.start()

        self.audit(round_id, "create", {
            "mode": mode, "exit_before_drain": r.exit_before_drain,
            "cmd": cmd, "pid": r.proc.pid,
        })

        if not r.paused_ready.wait(start_timeout):
            with self._lock:
                r.status = STATUS_ERROR
                r.events.append({"at": now_iso(),
                                 "event": "start_timeout"})
                r.terminal_event.set()
            self._terminate_proc(r)
            self.audit(round_id, "start_timeout")
            raise RoundError(504, "检具样例在超时时间内未进入 paused 状态")

        with self._lock:
            r.status = STATUS_PAUSED
            r.paused_at = now_iso()
        self.audit(round_id, "paused", {"pid": r.pid, "signal": r.signal_no})
        return r

    # ------------------------------------------------------------------ io
    def _read_stdout(self, r: Round) -> None:
        assert r.proc is not None and r.proc.stdout is not None
        try:
            for line in r.proc.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    event = {"event": "raw_stdout", "text": line}
                self._on_gauge_event(r, event)
        except Exception as exc:  # 读取线程不能抛出
            self.audit(r.round_id, "stdout_reader_error", {"error": str(exc)})

    def _read_stderr(self, r: Round) -> None:
        assert r.proc is not None and r.proc.stderr is not None
        try:
            for line in r.proc.stderr:
                line = line.rstrip()
                if line:
                    with self._lock:
                        r.events.append({"at": now_iso(),
                                         "event": "gauge_stderr",
                                         "text": line})
        except Exception:
            pass

    def _on_gauge_event(self, r: Round, ev: Dict[str, Any]) -> None:
        etype = ev.get("event", "unknown")
        with self._lock:
            r.events.append({"at": now_iso(), **ev})
            if len(r.events) > 500:
                del r.events[:-500]

            if etype == "ready":
                r.pid = ev.get("pid")
                r.signal_no = ev.get("signal")
            elif etype == "paused":
                r.paused_ready.set()
            elif etype == "received":
                order = ev.get("order") or (len(r.receipts) + 1)
                r.receipts.append({
                    "order": int(order),
                    "id": ev.get("id"),
                    "signal": ev.get("signal"),
                    "si_code": ev.get("si_code"),
                    "sender_pid": ev.get("sender_pid"),
                    "gauge_ts_ms": ev.get("ts_ms"),
                    "received_at": now_iso(),
                })
            elif etype == "drained":
                r.drained_confirmed = True
                self._reconcile_locked(r, "drained_confirmed")
                r.status = STATUS_DRAINED
                r.terminal_at = now_iso()
                r.terminal_event.set()
                self._write_report(r)
            # exit_before_drain / signal_terminated 仅记录；
            # 终态由 _reap 在进程退出时统一收口。

        self.audit(r.round_id, f"gauge_{etype}", ev)

    def _reap(self, r: Round) -> None:
        assert r.proc is not None
        rc = r.proc.wait()
        r.returncode = rc
        # 先等 stdout 读取线程把管道中最后的事件（drained /
        # exit_before_drain）处理完，再做终态收口，消除退出与事件的竞态。
        if r.stdout_thread is not None and \
                r.stdout_thread is not threading.current_thread():
            r.stdout_thread.join(timeout=2.0)
        with self._lock:
            r.events.append({"at": now_iso(), "event": "process_exited",
                             "returncode": rc})
            if not r.terminal_event.is_set():
                # 进程已退出但从未收到 drained 确认 → 排空前退出
                # （人工取消则收口为 cancelled，判定同样保留待核）。
                if r.cancel_requested:
                    self._reconcile_locked(r, "cancelled")
                    r.status = STATUS_CANCELLED
                else:
                    self._reconcile_locked(r, "receiver_exited_before_drain")
                    r.status = STATUS_RECEIVER_EXITED
                r.terminal_at = now_iso()
                r.terminal_event.set()
                self._write_report(r)
        self.audit(r.round_id, "process_exited", {"returncode": rc})

    def _reconcile_locked(self, r: Round, reason: str) -> None:
        """根据实收序列给每个已发编号下判定。调用方持锁。"""
        received_ids = {rc["id"] for rc in r.receipts}
        r.reconcile_reason = reason
        for b in r.batches:
            for res in b["results"]:
                if not res.get("ok"):
                    res["verdict"] = VERDICT_SEND_FAILED
                elif res["id"] in received_ids:
                    res["verdict"] = VERDICT_RECEIVED
                elif reason == "drained_confirmed":
                    res["verdict"] = VERDICT_MERGED
                else:
                    res["verdict"] = VERDICT_PENDING

    # ------------------------------------------------------------------ batches
    def add_batch(self, r: Round, ids: List[Any]) -> Dict[str, Any]:
        with self._lock:
            if r.status != STATUS_PAUSED:
                raise RoundError(
                    409,
                    f"round status is {r.status}；仅在 paused（暂停接收）期间"
                    "允许发送批次")
            if not isinstance(ids, list) or len(ids) == 0:
                raise RoundError(400, "ids 必须是非空数组")
            if len(ids) > MAX_IDS_PER_BATCH:
                raise RoundError(
                    400,
                    f"每批最多 {MAX_IDS_PER_BATCH} 个编号，收到 {len(ids)} 个")

            normalized: List[int] = []
            for raw in ids:
                if isinstance(raw, bool) or not isinstance(raw, int):
                    raise RoundError(400, f"编号必须是整数：{raw!r}")
                if not (1 <= raw <= 2_000_000_000):
                    raise RoundError(400, f"编号超出允许范围：{raw}")
                normalized.append(raw)

            if len(set(normalized)) != len(normalized):
                raise RoundError(400, "同一批内编号不得重复")
            dup = [x for x in normalized if x in r.sent_ids]
            if dup:
                raise RoundError(409,
                                 f"编号在本轮已发送过，轮内不重复：{dup}")
            if r.pid is None or r.signal_no is None:
                raise RoundError(503, "检具尚未报告 pid/signal，无法发送")

            batch_index = len(r.batches) + 1
            batch = {
                "batch_index": batch_index,
                "batch_id": _new_id("b"),
                "created_at": now_iso(),
                "ids": normalized,
                "results": [],
            }
            for tid in normalized:
                # 与现场触发程序一致：只看系统调用返回值。
                rec = send_trigger(r.pid, r.signal_no, tid, method="sigqueue")
                rec["batch_index"] = batch_index
                rec["sent_at"] = now_iso()
                batch["results"].append(rec)
                r.sent_ids.add(tid)
            r.batches.append(batch)

            self.audit(r.round_id, "batch_sent", {
                "batch_index": batch_index,
                "ids": normalized,
                "results": [{"id": x["id"], "ok": x["ok"],
                             "errno": x["errno"]} for x in batch["results"]],
            })
            return batch

    # ------------------------------------------------------------------ resume
    def resume(self, r: Round, wait_timeout: float = 20.0) -> Round:
        with self._lock:
            if r.status != STATUS_PAUSED:
                raise RoundError(409,
                                 f"round status is {r.status}；只有 paused 轮次"
                                 "可以恢复接收")
            if r.proc is None or r.proc.stdin is None:
                raise RoundError(503, "检具进程不存在")
            r.status = STATUS_RESUMING
            r.resumed_at = now_iso()

        try:
            r.proc.stdin.write("RESUME\n")
            r.proc.stdin.flush()
        except (BrokenPipeError, OSError) as exc:
            self.audit(r.round_id, "resume_write_failed", {"error": str(exc)})
            # 进程可能已退出；等待 reaper 收口。

        if not r.terminal_event.wait(wait_timeout):
            with self._lock:
                if not r.terminal_event.is_set():
                    self._reconcile_locked(r, "drain_wait_timeout")
                    r.status = STATUS_DRAIN_TIMEOUT
                    r.terminal_at = now_iso()
                    r.terminal_event.set()
                    self._write_report(r)
            self.audit(r.round_id, "drain_timeout",
                       {"wait_timeout": wait_timeout})

        self.audit(r.round_id, "resumed", {"final_status": r.status})
        return r

    def cancel(self, r: Round) -> Round:
        with self._lock:
            if r.status in TERMINAL_STATUSES:
                return r
            r.cancel_requested = True
        self._terminate_proc(r)
        try:
            r.proc.wait(timeout=5)  # type: ignore[union-attr]
        except Exception:
            self._kill_proc(r)
        # reaper 通常已完成终态收口；若尚未（例如 wait 超时后 kill），
        # 这里兜底收口。
        with self._lock:
            if not r.terminal_event.is_set():
                self._reconcile_locked(r, "cancelled")
                r.status = STATUS_CANCELLED
                r.terminal_at = now_iso()
                r.terminal_event.set()
                self._write_report(r)
        self.audit(r.round_id, "cancelled", {"returncode": r.returncode})
        return r

    # ------------------------------------------------------------------ proc
    def _terminate_proc(self, r: Round) -> None:
        if r.proc is None:
            return
        try:
            r.proc.terminate()  # SIGTERM → 样例处理器留下事件后退出
        except OSError:
            pass

    def _kill_proc(self, r: Round) -> None:
        if r.proc is None:
            return
        try:
            r.proc.kill()
        except OSError:
            pass

    def shutdown_all(self) -> None:
        with self._lock:
            rounds = list(self._rounds.values())
        for r in rounds:
            if r.status not in TERMINAL_STATUSES:
                self._terminate_proc(r)
