# -*- coding: utf-8 -*-
"""4 个 UDP 探头子进程的监管器。

探头各为独立子进程（python -m app.probe），stdin 下发模式切换 JSON 行，
stdout 读取事件。切换/回退巡检模式时本进程与 PID 完全不受影响。
"""
import json
import os
import subprocess
import sys
import threading

from config import (
    DEFAULT_DELAY_MS,
    IPC_MAX_BYTES,
    LATE_DELAY_MS,
    PROBE_MODE_CLOSED,
    PROBE_MODES,
    PROBES,
)


class ProbeSupervisor:
    def __init__(self):
        self._lock = threading.RLock()
        self.procs = {}            # id -> Popen
        self.modes = {p["id"]: "echo" for p in PROBES}
        self.delays = {p["id"]: DEFAULT_DELAY_MS for p in PROBES}
        self.events = []           # 最近的探头事件（留 200 条）
        self._events_lock = threading.Lock()
        self._readers = []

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
                daemon=True)
            reader.start()
            self._readers.append(reader)
        # 等待四个 ready
        for proc in self.procs.values():
            proc.wait  # no-op，ready 事件异步到达；页面可看 events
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
            with self._events_lock:
                self.events.append(event)
                del self.events[:-200]

    def set_mode(self, probe_id, mode, delay_ms=None):
        if probe_id not in self.procs:
            raise KeyError("unknown probe %s" % probe_id)
        if mode not in PROBE_MODES:
            raise ValueError("unknown mode %s" % mode)
        if delay_ms is None:
            delay_ms = self.delays.get(probe_id, DEFAULT_DELAY_MS)
        delay_ms = int(delay_ms)
        cmd = {"cmd": "set_mode", "mode": mode, "delay_ms": delay_ms}
        with self._lock:
            proc = self.procs[probe_id]
            if proc.poll() is not None:
                raise RuntimeError("probe %s 已退出" % probe_id)
            proc.stdin.write(json.dumps(cmd) + "\n")
            proc.stdin.flush()
            self.modes[probe_id] = mode
            self.delays[probe_id] = delay_ms
        return True

    def set_all_modes(self, mode_map):
        out = {}
        for pid, mode in mode_map.items():
            out[pid] = self.set_mode(pid, mode)
        return out

    def snapshot(self):
        with self._lock:
            return [
                {
                    "id": p["id"],
                    "host": p["host"],
                    "port": p["port"],
                    "mode": self.modes[p["id"]],
                    "delay_ms": self.delays[p["id"]],
                    "pid": self.procs[p["id"]].pid,
                    "alive": self.procs[p["id"]].poll() is None,
                }
                for p in PROBES
            ]

    def recent_events(self, limit=30):
        with self._events_lock:
            return list(self.events[-limit:])

    def stop(self):
        with self._lock:
            for proc in self.procs.values():
                if proc.poll() is None:
                    try:
                        proc.stdin.write(json.dumps({"cmd": "shutdown"}) + "\n")
                        proc.stdin.flush()
                    except (BrokenPipeError, OSError):
                        pass
            for proc in self.procs.values():
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
