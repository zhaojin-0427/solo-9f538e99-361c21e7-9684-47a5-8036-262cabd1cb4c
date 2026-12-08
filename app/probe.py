# -*- coding: utf-8 -*-
"""单个本地 IPv4 UDP 探头（独立子进程）。

控制协议（stdin 收 JSON 行，stdout 回 JSON 行）：
  入: {"cmd":"set_mode","req_id":"<uuid>","mode":"echo|delay_echo|silent|closed",
       "delay_ms":150}
  出: {"event":"ready","id":...,"port":...,"mode":...}
  出: {"event":"mode_ack","id":...,"req_id":...,"ok":true,"mode":...,"delay_ms":...,
       "generation":N}            # 模式与延迟已在本进程内实际生效后才发出
  出: {"event":"bind_error",...}（端口被占等异常）

关键实现细节（热切换修复）：
  * stdin 直接在**原始 fd 0** 上 ``os.read`` 并自行按 ``\\n`` 分帧。
    不能对 ``sys.stdin``（带 8KB 用户态缓冲的 TextIOWrapper）做 select 后
    再 readline：一次 read 可能把多行命令都读进 TextIO 缓冲，而管道 fd 已空，
    之后 select 不再报告 stdin 可读，被预读的后续命令会卡在用户态缓冲区，
    直到下一条命令写入才被带出 —— 这正是“暂停后 closed→echo，恢复后第二次
    切换迟迟不生效”的根因。
  * 每条 set_mode 处理完（closed 已 close、其它模式已 bind/更新状态）后，
    才回带 ``req_id`` 且原样带回 mode/delay_ms 的 mode_ack；监管器据此
    匹配“本次模式和延迟确已生效”。

数据面：
  echo        收到 PING|<rid>|<seq> 立即原样回显
  delay_echo  延迟 delay_ms 后原样回显（定时器带代次，切模式后旧定时器作废）
  silent      收包不回
  closed      关闭 UDP 套接字（端口不可达，内核回 ICMP port unreachable）
"""
import json
import os
import select
import socket
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from config import (  # noqa: E402
    CONTROL_READ_CHUNK,
    PROBE_MODE_CLOSED,
    PROBE_MODE_DELAY_ECHO,
    PROBE_MODE_ECHO,
    PROBE_MODE_SILENT,
)


class ProbeProcess:
    def __init__(self, probe_id, host, port):
        self.probe_id = probe_id
        self.host = host
        self.port = port
        self.sock = None
        self.mode = PROBE_MODE_ECHO
        self.delay_ms = 150
        # 每次切模式代次 +1，保证上一代延迟定时器不会在新模式下回包
        self.generation = 0
        self.sock_lock = threading.Lock()

    def log(self, obj):
        sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
        sys.stdout.flush()

    def open_socket(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.setblocking(False)
        s.bind((self.host, self.port))
        return s

    def set_mode(self, mode, delay_ms=None, req_id=None):
        """应用新模式；成功后发 mode_ack。返回是否成功。"""
        self.generation += 1
        gen = self.generation
        if delay_ms is not None:
            try:
                self.delay_ms = max(0, int(delay_ms))
            except (TypeError, ValueError):
                pass
        applied = True
        error = None
        # closed：关掉套接字，释放端口
        if mode == PROBE_MODE_CLOSED:
            with self.sock_lock:
                if self.sock is not None:
                    try:
                        self.sock.close()
                    except OSError:
                        pass
                    self.sock = None
        else:
            # 从 closed 切回：重新 bind；其它模式套接字不变
            with self.sock_lock:
                if self.sock is None:
                    try:
                        self.sock = self.open_socket()
                    except OSError as exc:
                        applied = False
                        error = repr(exc)
                        self.log({"event": "bind_error", "id": self.probe_id,
                                  "req_id": req_id, "error": repr(exc)})
        if applied:
            # 状态已在本线程内更新完毕：此刻起数据面按新模式/新延迟工作
            self.mode = mode
            self.log({"event": "mode_ack", "id": self.probe_id,
                      "req_id": req_id, "ok": True, "mode": mode,
                      "delay_ms": self.delay_ms, "generation": gen})
        else:
            # bind 失败：mode 保持原值；回失败回执，监管器不得据此判成功
            self.log({"event": "mode_ack", "id": self.probe_id,
                      "req_id": req_id, "ok": False, "mode": mode,
                      "delay_ms": self.delay_ms, "generation": gen,
                      "error": error})
        return applied

    def schedule_echo(self, payload, addr, gen):
        timer = threading.Timer(
            self.delay_ms / 1000.0, self._do_echo, args=(payload, addr, gen)
        )
        timer.daemon = True
        timer.start()

    def _do_echo(self, payload, addr, gen):
        with self.sock_lock:
            # 代次不符（已切模式）或端口已关：丢弃，不能再回
            if gen != self.generation or self.sock is None:
                return
            try:
                self.sock.sendto(payload, addr)
            except OSError:
                pass

    def handle_packet(self, payload, addr):
        gen = self.generation
        if self.mode == PROBE_MODE_ECHO:
            with self.sock_lock:
                if self.sock is not None:
                    try:
                        self.sock.sendto(payload, addr)
                    except OSError:
                        pass
        elif self.mode == PROBE_MODE_DELAY_ECHO:
            self.schedule_echo(payload, addr, gen)
        # silent / closed：不回（closed 时根本收不到包，内核直接回 ICMP）

    def _handle_command(self, cmd):
        if not isinstance(cmd, dict):
            return
        ctype = cmd.get("cmd")
        if ctype == "set_mode":
            self.set_mode(cmd.get("mode", PROBE_MODE_ECHO),
                          cmd.get("delay_ms"), cmd.get("req_id"))
        elif ctype == "shutdown":
            raise _Shutdown

    def run(self):
        # 初始绑定
        try:
            self.sock = self.open_socket()
        except OSError as exc:
            self.log({"event": "bind_error", "id": self.probe_id,
                      "error": repr(exc)})
        self.log({"event": "ready", "id": self.probe_id, "port": self.port,
                  "mode": self.mode, "delay_ms": self.delay_ms})

        stdin_fd = sys.stdin.fileno()   # 原始 fd 0，绕开 TextIO 预读缓冲
        line_buf = b""
        while True:
            watch = [stdin_fd]
            with self.sock_lock:
                sock = self.sock
            if sock is not None:
                watch.append(sock)
            try:
                rlist, _, _ = select.select(watch, [], [], 0.2)
            except (OSError, ValueError):
                # 套接字可能在 select 期间被 set_mode 关闭（EBADF）：
                # 不退出进程，下一轮重新获取当前套接字
                continue

            if stdin_fd in rlist:
                try:
                    chunk = os.read(stdin_fd, CONTROL_READ_CHUNK)
                except OSError:
                    chunk = b""
                if not chunk:
                    break  # stdin EOF：监管器关闭管道 -> 退出
                line_buf += chunk
                # 一次 os.read 可能含多行；全部按行切出处理，绝不留在内核/
                # 用户态不可见的缓冲里
                while b"\n" in line_buf:
                    raw_line, line_buf = line_buf.split(b"\n", 1)
                    raw_line = raw_line.strip()
                    if not raw_line:
                        continue
                    try:
                        cmd = json.loads(raw_line.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        continue
                    try:
                        self._handle_command(cmd)
                    except _Shutdown:
                        self._cleanup()
                        self.log({"event": "stopped", "id": self.probe_id})
                        return

            if sock is not None and sock in rlist:
                try:
                    data, addr = sock.recvfrom(4096)
                except (BlockingIOError, OSError):
                    continue
                self.handle_packet(data, addr)

        self._cleanup()
        self.log({"event": "stopped", "id": self.probe_id})

    def _cleanup(self):
        with self.sock_lock:
            if self.sock is not None:
                try:
                    self.sock.close()
                except OSError:
                    pass
                self.sock = None


class _Shutdown(Exception):
    """内部控制命令：优雅退出。"""


def main():
    probe_id = sys.argv[1]
    host = sys.argv[2]
    port = int(sys.argv[3])
    ProbeProcess(probe_id, host, port).run()


if __name__ == "__main__":
    main()
