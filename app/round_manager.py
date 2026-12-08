# -*- coding: utf-8 -*-
"""轮次管理：模式开关、单轮/双轮交错巡检、结果留存。

关键点：
  * 模式（legacy/fixed）在每轮 *发起时* 快照；切换/回退只影响之后发起的轮次，
    已经在跑的轮次沿用原引擎 —— 不重启服务、PID 不变。
  * 同时最多 2 轮并发，配合每轮 4 个套接字 => 探测端峰值 ≤ 8。
  * 结果按轮次不可变地保存，并附误报分析（不可达探头当时是否真的 closed）。
"""
import threading
import time
import uuid
from collections import deque

from config import (
    MAX_CONCURRENT_ROUNDS,
    MODE_FIXED,
    MODE_LEGACY,
    PROBE_IDS,
    PROBES,
)
from prober import ENGINES, STATUS_TIMEOUT, STATUS_UNREACHABLE
from socket_gauge import GAUGE


class RoundManager:
    def __init__(self, supervisor):
        self.supervisor = supervisor
        self._mode = MODE_LEGACY            # 默认旧模式，先复现误报
        self._mode_lock = threading.Lock()
        self._rounds_lock = threading.Lock()
        self._rounds = deque(maxlen=20)
        self._active = 0
        self._slots = threading.Condition()
        self._order = 0

    # ---------- 模式开关（不重启进程） ----------
    def get_mode(self):
        with self._mode_lock:
            return self._mode

    def set_mode(self, mode):
        if mode not in ENGINES:
            raise ValueError("unknown engine mode %s" % mode)
        with self._mode_lock:
            old = self._mode
            self._mode = mode
        return {"old": old, "new": mode, "pid": _pid()}

    def enable_fix(self):
        return self.set_mode(MODE_FIXED)

    def rollback(self):
        return self.set_mode(MODE_LEGACY)

    # ---------- 轮次发起 ----------
    def start_round(self, tag=None, start_barrier=None):
        round_id = uuid.uuid4().hex[:8]
        with self._mode_lock:
            engine = self._mode
        # 热切换对账快照：实际已确认模式 + 每探头切换版本 + 当时切换状态。
        # 快照只取注册表内存状态，不等待任何切换确认 -> 不拖慢发起。
        ctrl = self.supervisor.control_snapshot()
        probe_modes = {pid: ctrl[pid]["mode"] for pid in PROBE_IDS}
        record = {
            "round_id": round_id,
            "tag": tag,
            "engine": engine,
            "state": "running",
            "probe_modes_at_start": probe_modes,
            "switch_versions_at_start": {
                pid: ctrl[pid]["version"] for pid in PROBE_IDS},
            "switch_states_at_start": {
                pid: ctrl[pid]["switch_state"] for pid in PROBE_IDS},
            "started_at": time.time(),
            "finished_at": None,
            "elapsed_ms": None,
            "results": None,
            "analysis": [],
            "uncertain_probes": {},
            "budget_ok": None,
            "pid": _pid(),
        }
        with self._rounds_lock:
            self._rounds.append(record)
        thread = threading.Thread(
            target=self._run, args=(record, start_barrier),
            name="round-%s" % round_id,
            daemon=True)
        thread.start()
        return record

    def start_two_staggered(self, stagger_ms=80):
        """发起两轮交错巡检：第 1 轮先跑 stagger_ms，第 2 轮再发起。

        两轮共享一个 Barrier(2)：套接字全部建好后同步发包，
        保证探测端 4+4 个 UDP 套接字在同一时刻存活（实测峰值 8）。
        """
        barrier = threading.Barrier(2)
        r1 = self.start_round(tag="stagger-A", start_barrier=barrier)
        time.sleep(stagger_ms / 1000.0)
        r2 = self.start_round(tag="stagger-B", start_barrier=barrier)
        return [r1, r2]

    def _run(self, record, start_barrier=None):
        # 占并发槽位（最多 2 轮）
        with self._slots:
            while self._active >= MAX_CONCURRENT_ROUNDS:
                self._slots.wait(timeout=0.5)
            self._active += 1
            self._order += 1
            record["slot_order"] = self._order
        t0 = time.monotonic()
        try:
            if record["engine"] == MODE_FIXED:
                summary = ENGINES[record["engine"]](
                    round_id=record["round_id"], start_barrier=start_barrier)
            else:
                summary = ENGINES[record["engine"]](
                    round_id=record["round_id"])
            record["results"] = summary["results"]
            record["stats"] = summary["stats"]
            record["elapsed_ms"] = summary["elapsed_ms"]
            record["budget_ok"] = summary["elapsed_ms"] <= 500
            # 热切换不确定性：照常拿到实测结论，但相关探头本轮免判误报
            record["uncertain_probes"] = self._compute_uncertain(record)
            self._annotate_uncertain_results(record)
            record["analysis"] = self._analyze(record, summary)
        except Exception as exc:  # noqa: BLE001 - 页面需看到失败原因
            record["error"] = repr(exc)
        finally:
            record["finished_at"] = time.time()
            record["wall_ms"] = round((time.monotonic() - t0) * 1000, 1)
            record["state"] = "done"
            with self._slots:
                self._active -= 1
                self._slots.notify_all()

    def _compute_uncertain(self, record):
        """找出本轮“模式不确定”的探头。

        判定（满足其一）：
          * 轮次发起时该探头已有受理后待确认（confirming）或尚未对账
            （unconfirmed）的切换 —— 实测时刻的模式可能与快照不同；
          * 本轮运行期间该探头又受理了新的切换请求（切换版本增长）——
            命令可能在发包前后落到探头，快照模式不再代表实测模式。
        """
        uncertain = {}
        for pid in PROBE_IDS:
            reasons = []
            state0 = record["switch_states_at_start"].get(pid)
            if state0 == "confirming":
                reasons.append("switch_pending_at_start")
            elif state0 == "unconfirmed":
                reasons.append("switch_unconfirmed_at_start")
            if self.supervisor.registry.version_of(pid) > \
                    record["switch_versions_at_start"].get(pid, 0):
                reasons.append("changed_during_round")
            if reasons:
                uncertain[pid] = reasons
        return uncertain

    def _annotate_uncertain_results(self, record):
        for pid, reasons in record["uncertain_probes"].items():
            res = (record.get("results") or {}).get(pid)
            if isinstance(res, dict):
                res["mode_uncertain"] = True
                res["uncertain_reasons"] = reasons

    def _analyze(self, record, summary):
        notes = []
        modes = record["probe_modes_at_start"]
        uncertain = record.get("uncertain_probes", {})
        for probe in PROBES:
            pid = probe["id"]
            res = summary["results"].get(pid) or {}
            status = res.get("status")
            actual = modes.get(pid)
            # 模式不确定的探头：实测结论照常保留，但本轮免判误报/归属，
            # 只给出豁免说明，避免用过期快照下结论。
            if pid in uncertain:
                reason_text = {
                    "switch_pending_at_start": "发起时已有切换待确认",
                    "switch_unconfirmed_at_start": "发起时切换尚未确认对账",
                    "changed_during_round": "本轮运行期间该探头改过设置",
                }.get(uncertain[pid][0], "热切换进行中")
                notes.append({
                    "probe_id": pid,
                    "kind": "uncertain_exempt",
                    "message": "模式不确定（%s）：%s 本轮仍给出实测结论 %s，"
                               "但本轮免判该探头误报"
                               % (reason_text, pid, status),
                })
                continue
            if status == STATUS_UNREACHABLE and actual != "closed":
                notes.append({
                    "probe_id": pid,
                    "kind": "false_positive",
                    "message": "误报：%s 当时模式为 %s（端口正常），却被报不可达"
                               % (pid, actual),
                })
            if status == STATUS_UNREACHABLE and actual == "closed":
                notes.append({
                    "probe_id": pid,
                    "kind": "correct_unreachable",
                    "message": "%s 端口已关闭，不可达判定正确" % pid,
                })
            if status == STATUS_TIMEOUT and actual == "closed":
                notes.append({
                    "probe_id": pid,
                    "kind": "missed_error",
                    "message": "%s 端口已关闭却只报超时，ICMP 错误未被正确归属"
                               % pid,
                })
        return notes

    # ---------- 查询（持续可用，不受模式切换影响） ----------
    def list_rounds(self):
        with self._rounds_lock:
            return list(self._rounds)

    def get_round(self, round_id):
        with self._rounds_lock:
            for r in self._rounds:
                if r["round_id"] == round_id:
                    return r
        return None

    def active_count(self):
        with self._slots:
            return self._active

    def socket_peak(self):
        return GAUGE.get_peak()

    def reset_peak(self):
        GAUGE.reset_peak()
        return GAUGE.get_peak()


def _pid():
    import os
    return os.getpid()
