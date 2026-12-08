# -*- coding: utf-8 -*-
"""4 个 UDP 探头子进程的监管器（热切换确认版）。

探头各为独立子进程（python -m app.probe），stdin 下发带 req_id 的模式
切换 JSON 行，stdout 读取 ``mode_ack`` 事件。切换/回退巡检模式时本进程与
探头 PID 完全不受影响。

热切换语义（见 app/switching.py）：
  * ``set_mode`` 写入命令后**等待探头回执**，只有回执中的 mode/delay_ms
    与本次请求完全一致才返回 ``confirmed`` 成功；
  * 发出满 ``SWITCH_CONFIRM_TIMEOUT_S``(1.5s) 无结论 -> 返回/登记
    ``unconfirmed``（HTTP 层回 ok:false，页面显示“未确认”），命令仍留在
    探头管道里，迟到回执继续对账 ``effective``；
  * 同一探头的切换调用按 per-probe 锁串行化：默认 ``conflict="wait"``
    后来的请求排队依次确认；``conflict="busy"`` 时锁被占用即抛
    ``ProbeBusy``，HTTP 回 409 并**拒绝该次切换**（命令不发出）；
  * 不同探头各有独立锁，一个探头等待确认不影响其它探头切换与查询。
"""
import json
import os
import subprocess
import sys
import threading
import time

from config import (
    CONTROL_READ_CHUNK,
    DEFAULT_DELAY_MS,
    PROBE_MODE_CLOSED,  # noqa: F401  (保留常量引用便于外部按 config 导入)
    PROBE_MODES,
    PROBES,
    PROBE_READY_TIMEOUT_S,
    SWITCH_CONFIRM_TIMEOUT_S,
)
from switching import (
    CONFLICT_BUSY,
    CONFLICT_WAIT,
    ProbeBusy,
    ProbeUnavailable,
    SwitchRegistry,
)


class ProbeSupervisor:
    def __init__(self, confirm_timeout_s=SWITCH_CONFIRM_TIMEOUT_S):
        self._state_lock = threading.RLock()
        self.procs = {}            # id -> Popen
        self.events = []           # 最近的探头事件（留 200 条，带接收时间 ts）
        self._events_lock = threading.Lock()
        self._readers = []
        self._ready = {p["id"]: threading.Event() for p in PROBES}
        # 每探头一把“切换调用锁”：只串行化同一探头的切换请求，
        # 绝不被 /api/status 快照或轮次查询持有 -> 等待期间查询持续成功。
        self._call_locks = {p["id"]: threading.Lock() for p in PROBES}
        self._write_locks = {p["id"]: threading.Lock() for p in PROBES}
        self.registry = SwitchRegistry(
            [p["id"] for p in PROBES],
            default_delay_ms=DEFAULT_DELAY_MS,
            confirm_timeout_s=confirm_timeout_s,
        )

    # ---------- 进程生命周期 ----------
    def start(self):
        code_dir = os.path.dirname(os.path.abspath(__file__))
        for probe in PROBES:
            proc = subprocess.Popen(
                [sys.executable, os.path.join(code_dir, "probe.py"),
                 probe["id"], probe["host"], str(probe["port"])],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                bufsize=1,
            )
            self.procs[probe["id"]] = proc
            reader = threading.Thread(
                target=self._read_events, args=(probe["id"], proc),
                name="probe-reader-%s" % probe["id"], daemon=True)
            reader.start()
            self._readers.append(reader)
        # 等待四个 ready（探头完成初始 bind 后发出）；超时也不阻塞页面启动，
        # 状态接口会如实显示 alive，后续切换仍会走确认流程。
        for pid, ev in self._ready.items():
            ev.wait(timeout=PROBE_READY_TIMEOUT_S)
        return True

    def _read_events(self, probe_id, proc):
        for line in proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            event["_recv_ts"] = time.time()
            with self._events_lock:
                self.events.append(event)
                del self.events[:-200]
            etype = event.get("event")
            if etype == "ready":
                self._ready[probe_id].set()
            elif etype in ("mode_ack", "mode"):
                try:
                    self.registry.on_ack(event)
                except Exception:  # noqa: BLE001 - 回执对账失败不能打死读线程
                    pass
        # stdout 关闭：探头进程已退出
        self.registry.fail_probe(probe_id, "stdout closed")

    # ---------- 模式切换（带确认） ----------
    def set_mode(self, probe_id, mode, delay_ms=None,
                 conflict=CONFLICT_WAIT, timeout=None):
        """切换单个探头并等待“本次 mode+delay 已生效”的回执。

        返回结构化结果 dict（``ok=True, state="confirmed"``）；
        1.5s 无结论时返回 ``ok=False, state="unconfirmed"``（不抛异常，
        由 HTTP 层决定回包）；busy 策略下已有切换在途时抛 ``ProbeBusy``；
        进程退出/写入失败抛 ``ProbeUnavailable``。
        """
        if probe_id not in self.procs:
            raise KeyError("unknown probe %s" % probe_id)
        if mode not in PROBE_MODES:
            raise ValueError("unknown mode %s" % mode)
        if conflict not in (CONFLICT_WAIT, CONFLICT_BUSY):
            conflict = CONFLICT_WAIT
        if delay_ms is None:
            delay_ms = self.registry.effective_delay(probe_id)
        delay_ms = int(delay_ms)
        if delay_ms < 0:
            delay_ms = 0
        confirm_timeout = float(timeout) if timeout is not None \
            else self.registry.confirm_timeout_s

        call_lock = self._call_locks[probe_id]
        t_queue0 = time.monotonic()
        if conflict == CONFLICT_BUSY:
            if not call_lock.acquire(blocking=False):
                latest = self.registry.latest.get(probe_id)
                raise ProbeBusy(
                    probe_id,
                    req_id=getattr(latest, "req_id", None),
                    mode=getattr(latest, "mode", None))
        else:
            call_lock.acquire()
        queue_wait_ms = round((time.monotonic() - t_queue0) * 1000.0, 1)
        try:
            proc = self.procs[probe_id]
            if proc.poll() is not None:
                self.registry.fail_probe(probe_id, "probe process exited")
                raise ProbeUnavailable("probe %s 已退出（pid=%s）"
                                       % (probe_id, proc.pid))

            # 登记请求（version+1、latest、history、waiting）
            req = self.registry.begin(probe_id, mode, delay_ms)
            req.queue_wait_ms = queue_wait_ms

            cmd = {"cmd": "set_mode", "req_id": req.req_id,
                   "mode": mode, "delay_ms": delay_ms}
            try:
                with self._write_locks[probe_id]:
                    proc.stdin.write(json.dumps(cmd) + "\n")
                    proc.stdin.flush()
            except (BrokenPipeError, OSError) as exc:
                self.registry.finish_wait(req, "failed",
                                         error="control write failed: %r" % exc)
                raise ProbeUnavailable("probe %s 控制通道写入失败：%s"
                                       % (probe_id, exc))

            # “发出满 1.5s 仍无结论”的计时起点是命令真正写出之后
            req.mark_sent()
            req.timeout_s = confirm_timeout
            # SwitchRequest 构造时用的是 registry 默认超时；以本次调用为准
            req.deadline_at = req.sent_at + confirm_timeout

            got = req.event.wait(timeout=confirm_timeout)
            ack = req.ack
            if got and ack is not None and ack.get("ok", True) \
                    and ack.get("mode") == mode \
                    and int(ack.get("delay_ms", -1)) == delay_ms:
                self.registry.finish_wait(req, "confirmed")
                return self._switch_result(req, ok=True)
            if got and ack is not None and ack.get("ok") is False:
                err = ack.get("error") or "probe rejected mode"
                self.registry.finish_wait(req, "failed", error=err)
                return self._switch_result(req, ok=False,
                                           error="探头拒绝切换：%s" % err)
            if got and ack is not None:
                # 回执存在但 mode/delay 与本次请求不匹配（理论上按 req_id
                # 匹配不会发生，防御性处理）
                self.registry.finish_wait(
                    req, "failed",
                    error="回执与请求不一致：ack=%s" % json.dumps(ack,
                                                                  ensure_ascii=False))
                return self._switch_result(req, ok=False,
                                           error="探头回执与本次模式/延迟不一致")
            # 超时无结论：标记 unconfirmed 并解除等待登记；迟到回执仍会
            # 经 registry.on_ack 更新 effective / req.late_ack。
            self.registry.cancel_wait(req)
            self.registry.finish_wait(req, "unconfirmed")
            return self._switch_result(
                req, ok=False,
                error="probe %s 切换 %s/%sms 发出后 %.1fs 内无确认回执"
                      "（探头可能被暂停）；已标记未确认，探头恢复后将按"
                      "实际生效设置对账"
                      % (probe_id, mode, delay_ms, confirm_timeout))
        finally:
            call_lock.release()

    def _switch_result(self, req, ok, error=None):
        eff = self.registry.effective
        return {
            "ok": ok,
            "confirmed": ok and req.state == "confirmed",
            "state": req.state,
            "code": "switch_confirmed" if req.state == "confirmed"
                    else ("switch_unconfirmed" if req.state == "unconfirmed"
                          else "switch_failed"),
            "probe": req.probe_id,
            "req_id": req.req_id,
            "mode": req.mode,
            "delay_ms": req.delay_ms,
            "generation": (req.ack or {}).get("generation"),
            "elapsed_ms": req.elapsed_ms(),
            "queue_wait_ms": req.queue_wait_ms,
            "error": error,
            "effective": dict(eff[req.probe_id]),
            "late_ack": req.late_ack is not None,
        }

    def set_all_modes(self, mode_map, delays=None, conflict=CONFLICT_WAIT):
        """批量切换（不同探头并行确认语义由各自锁保证；这里顺序发起并等待）。"""
        delays = delays or {}
        out = []
        for pid, mode in mode_map.items():
            out.append(self.set_mode(pid, mode, delays.get(pid),
                                     conflict=conflict))
        return out

    # ---------- 状态快照 ----------
    def snapshot(self):
        with self._state_lock:
            rows = []
            for p in PROBES:
                pid = p["id"]
                proc = self.procs.get(pid)
                os_pid = proc.pid if proc is not None else None
                alive = proc is not None and proc.poll() is None
                entry = self.registry.status_entry(pid, pid_os=os_pid,
                                                   alive=alive)
                entry.update({"id": pid, "host": p["host"], "port": p["port"]})
                rows.append(entry)
            return rows

    def control_snapshot(self):
        """轮次发起时使用：实际模式 + 版本 + 切换状态（不加调用锁）。"""
        return self.registry.control_snapshot()

    def recent_events(self, limit=30):
        with self._events_lock:
            return list(self.events[-limit:])

    def stop(self):
        with self._state_lock:
            for pid, proc in self.procs.items():
                if proc.poll() is None:
                    try:
                        with self._write_locks[pid]:
                            proc.stdin.write(json.dumps({"cmd": "shutdown"})
                                             + "\n")
                            proc.stdin.flush()
                    except (BrokenPipeError, OSError):
                        pass
            for proc in self.procs.values():
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
