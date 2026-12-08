# -*- coding: utf-8 -*-
"""探头热切换的确认状态机（与子进程/套接字无关，便于单测）。

修复前的问题
------------
``ProbeSupervisor.set_mode`` 把一行 JSON 写进探头 stdin 后**立即**把
``self.modes[pid]`` 改成目标模式并返回成功：

* 探头若被 ``SIGSTOP`` 暂停（或控制循环卡住），命令只停在管道里，
  接口却已经回了两次成功（closed、echo 各一次）；
* 探头恢复后，命令是否、按什么顺序、以什么 delay 生效，服务端无从核对；
* 页面 ``/api/status`` 展示的是“最近请求的期望值”，不是“探头已确认的
  实际生效值”；迟到的回执也没有归属匹配，可能把页面翻回旧设置。

本模块把每次切换建模为一个 ``SwitchRequest`` 生命周期：

    confirming --匹配到 mode+delay 完全一致的 mode_ack--> confirmed
              --1.5s 内无结论------------------------------> unconfirmed
              --探头回执 ok:false / 进程退出----------------> failed

要点
----
* 每条命令带全局唯一 ``req_id``，探头回执原样带回；只有回执的
  ``mode`` 与 ``delay_ms`` 都与本次请求一致才算“本次模式和延迟确已生效”。
* 每个探头维护 ``effective``（最后一条成功回执确认的实际设置）——
  页面 ``mode/delay_ms`` 永远取自这里，而不是最近请求值；
  超时后才到达的旧回执仍会更新 ``effective``（按回执顺序对账），
  因此“旧回执迟到时，页面仍显示最后实际生效的设置”。
* ``version`` 每受理一次切换请求 +1，轮次管理据此判断“本轮改过设置”。
* 线程安全：Flask 多线程请求与探头 stdout 读取线程共用。
"""
import threading
import time
import uuid
from collections import deque

from config import (
    DEFAULT_DELAY_MS,
    SWITCH_HISTORY_PER_PROBE,
    SWITCH_CONFIRM_TIMEOUT_S,
    PROBE_MODES,
)

STATE_CONFIRMING = "confirming"
STATE_CONFIRMED = "confirmed"
STATE_UNCONFIRMED = "unconfirmed"
STATE_FAILED = "failed"
STATE_REJECTED_BUSY = "rejected_busy"

# 冲突策略：后来的请求排队等候（默认），或立即报忙拒绝
CONFLICT_WAIT = "wait"
CONFLICT_BUSY = "busy"


class ProbeBusy(RuntimeError):
    """该探头已有切换请求在确认中，且调用方选择 busy 策略：拒绝本次切换。"""

    def __init__(self, probe_id, req_id=None, mode=None):
        self.probe_id = probe_id
        self.req_id = req_id
        self.mode = mode
        super().__init__("probe %s 有已受理的切换待确认（req=%s, mode=%s），本次请求报忙拒绝"
                         % (probe_id, req_id, mode))


class ProbeUnavailable(RuntimeError):
    """探头进程已退出或控制通道不可写。"""


class SwitchRequest:
    """单次切换请求的可观测记录（同时是等待回执的同步点）。"""

    def __init__(self, probe_id, mode, delay_ms, timeout_s):
        self.req_id = uuid.uuid4().hex
        self.probe_id = probe_id
        self.mode = mode
        self.delay_ms = int(delay_ms)
        self.timeout_s = timeout_s
        self.state = STATE_CONFIRMING
        # monotonic 时间：发出时刻 / 截止时刻 / 结论时刻
        self.sent_at = None
        self.deadline_at = None
        self.concluded_at = None
        # wall 时间戳（供页面/报告展示，与 /api/status 同机时钟）
        self.sent_wall = None
        self.concluded_wall = None
        self.ack = None            # 匹配到的探头回执
        self.late_ack = None      # 超时后才到达的回执
        self.error = None
        self.queue_wait_ms = 0.0   # 排队等 per-probe 调用锁的耗时
        self.event = threading.Event()

    def mark_sent(self):
        now = time.monotonic()
        self.sent_at = now
        self.deadline_at = now + self.timeout_s
        self.sent_wall = time.time()

    def elapsed_ms(self):
        if self.sent_at is None:
            return 0.0
        end = self.concluded_at or time.monotonic()
        return round((end - self.sent_at) * 1000.0, 1)

    def age_ms(self):
        if self.sent_at is None:
            return 0.0
        end = self.concluded_at or time.monotonic()
        return round((end - self.sent_at) * 1000.0, 1)

    def to_dict(self):
        return {
            "req_id": self.req_id,
            "state": self.state,
            "mode": self.mode,
            "delay_ms": self.delay_ms,
            "timeout_ms": int(self.timeout_s * 1000),
            "sent_at": self.sent_wall,
            "concluded_at": self.concluded_wall,
            "elapsed_ms": self.elapsed_ms(),
            "age_ms": self.age_ms(),
            "error": self.error,
            "matched": self.ack is not None,
            "late_ack": self.late_ack is not None,
            "ack_mode": (self.ack or {}).get("mode") if self.ack else None,
            "ack_delay_ms": (self.ack or {}).get("delay_ms") if self.ack else None,
            "generation": (self.ack or {}).get("generation") if self.ack else None,
        }


class SwitchRegistry:
    """所有探头的切换请求/有效设置登记表。"""

    def __init__(self, probe_ids, default_delay_ms=DEFAULT_DELAY_MS,
                 confirm_timeout_s=SWITCH_CONFIRM_TIMEOUT_S):
        self.probe_ids = list(probe_ids)
        self.confirm_timeout_s = confirm_timeout_s
        self._lock = threading.RLock()
        # 每个探头“最后一条已确认回执”对应的实际生效设置
        self.effective = {
            pid: {"mode": "echo", "delay_ms": int(default_delay_ms),
                  "generation": 0, "req_id": None, "confirmed_at": None}
            for pid in self.probe_ids
        }
        # 每受理一次切换请求 +1（轮次据此检测“本轮改过设置”）
        self.version = {pid: 0 for pid in self.probe_ids}
        self.latest = {pid: None for pid in self.probe_ids}
        self.history = {
            pid: deque(maxlen=SWITCH_HISTORY_PER_PROBE) for pid in self.probe_ids
        }
        self._by_id = {}          # req_id -> SwitchRequest（近期）
        self._waiting = {}        # req_id -> SwitchRequest（调用线程正在等）
        self._max_by_id = 256

    # ---------- 请求生命周期 ----------
    def begin(self, probe_id, mode, delay_ms):
        if probe_id not in self.effective:
            raise KeyError("unknown probe %s" % probe_id)
        if mode not in PROBE_MODES:
            raise ValueError("unknown mode %s" % mode)
        req = SwitchRequest(probe_id, mode, delay_ms, self.confirm_timeout_s)
        with self._lock:
            self.version[probe_id] += 1
            self.latest[probe_id] = req
            self.history[probe_id].append(req)
            self._by_id[req.req_id] = req
            self._waiting[req.req_id] = req
            if len(self._by_id) > self._max_by_id:
                for old_id in list(self._by_id)[:-self._max_by_id]:
                    self._by_id.pop(old_id, None)
        return req

    def finish_wait(self, req, state, error=None):
        """调用线程在拿到结论（或超时）后登记最终状态。"""
        with self._lock:
            req.state = state
            req.concluded_at = time.monotonic()
            req.concluded_wall = time.time()
            if error is not None:
                req.error = str(error)
            self._waiting.pop(req.req_id, None)
        req.event.set()

    def cancel_wait(self, req):
        """超时后调用方不再等待，但请求记录保留，迟到回执仍可对账。"""
        with self._lock:
            self._waiting.pop(req.req_id, None)

    def get(self, req_id):
        with self._lock:
            return self._by_id.get(req_id)

    # ---------- 探头回执（stdout 读取线程调用） ----------
    def on_ack(self, ack):
        """处理一条 mode_ack 事件。返回被匹配/更新的 SwitchRequest（若有）。"""
        pid = ack.get("id")
        req_id = ack.get("req_id")
        if pid not in self.effective:
            return None
        ok = ack.get("ok", True)
        mode = ack.get("mode")
        delay_ms = ack.get("delay_ms")
        with self._lock:
            # 无论请求是否还在等待，只要回执声明应用成功，就以它为准更新
            # “实际生效设置”。同一探头的回执经同一 stdout 管道、按命令顺序
            # 到达，最后一条成功回执即最后实际生效的设置。
            if ok and mode in PROBE_MODES:
                eff_delay = int(delay_ms) if delay_ms is not None \
                    else self.effective[pid]["delay_ms"]
                self.effective[pid] = {
                    "mode": mode,
                    "delay_ms": eff_delay,
                    "generation": ack.get("generation",
                                          self.effective[pid]["generation"]),
                    "req_id": req_id,
                    "confirmed_at": time.time(),
                }
            req = self._by_id.get(req_id) if req_id else None
            if req is not None:
                if req.req_id in self._waiting:
                    req.ack = ack
                    req.event.set()
                else:
                    # 调用方已按 1.5s 超时结论为 unconfirmed：回执迟到，
                    # 挂到记录上供页面/报告对账，不回改请求结论。
                    req.late_ack = ack
            return req

    def fail_probe(self, pid, error):
        """探头进程退出/通道失败：把所有仍在等待的请求判 failed。"""
        with self._lock:
            waiting = [r for r in self._waiting.values() if r.probe_id == pid]
            for req in waiting:
                req.state = STATE_FAILED
                req.error = "probe exited: %s" % error
                req.concluded_at = time.monotonic()
                req.concluded_wall = time.time()
                self._waiting.pop(req.req_id, None)
                req.event.set()
            latest = self.latest.get(pid)
            if latest is not None and latest.state == STATE_CONFIRMING:
                latest.state = STATE_FAILED
                latest.error = "probe exited: %s" % error
                latest.concluded_at = time.monotonic()
                latest.concluded_wall = time.time()
        return waiting

    # ---------- 查询 ----------
    def effective_mode(self, pid):
        with self._lock:
            return self.effective[pid]["mode"]

    def effective_delay(self, pid):
        with self._lock:
            return self.effective[pid]["delay_ms"]

    def version_of(self, pid):
        with self._lock:
            return self.version.get(pid, 0)

    def control_snapshot(self):
        """轮次发起时使用的原子快照：实际设置 + 版本 + 最近切换状态。"""
        out = {}
        with self._lock:
            for pid in self.probe_ids:
                latest = self.latest[pid]
                out[pid] = {
                    "mode": self.effective[pid]["mode"],
                    "delay_ms": self.effective[pid]["delay_ms"],
                    "version": self.version[pid],
                    "switch_state": latest.state if latest else "idle",
                    "latest_req": latest.to_dict() if latest else None,
                    "effective": dict(self.effective[pid]),
                }
        return out

    def status_entry(self, pid, pid_os=None, alive=None):
        """组装 /api/status 中单个探头的热切换字段。"""
        with self._lock:
            eff = dict(self.effective[pid])
            latest = self.latest[pid]
            sw = latest.to_dict() if latest else None
            state = latest.state if latest else "idle"
            requested_mode = latest.mode if latest else eff["mode"]
            requested_delay = latest.delay_ms if latest else eff["delay_ms"]
            pending = state == STATE_CONFIRMING
            unconfirmed = state == STATE_UNCONFIRMED
            entry = {
                "mode": eff["mode"],                 # 实际已确认生效
                "delay_ms": eff["delay_ms"],
                "effective": eff,
                "requested_mode": requested_mode,
                "requested_delay_ms": requested_delay,
                "switch_state": state,
                "pending": pending,
                "unconfirmed": unconfirmed,
                "switch": sw,
                "confirm_timeout_ms": int(self.confirm_timeout_s * 1000),
            }
            if pid_os is not None:
                entry["pid"] = pid_os
            if alive is not None:
                entry["alive"] = alive
            return entry

    def pending_count(self):
        with self._lock:
            return sum(1 for r in self._waiting.values())

    def unconfirmed_probes(self):
        with self._lock:
            return [pid for pid in self.probe_ids
                    if self.latest[pid] is not None
                    and self.latest[pid].state == STATE_UNCONFIRMED]
