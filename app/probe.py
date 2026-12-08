# -*- coding: utf-8 -*-
"""单个本地 IPv4 UDP 探头（独立子进程）。

控制协议（stdin 收 JSON 行，stdout 回 JSON 行）：
  入: {"cmd":"set_mode","mode":"echo|delay_echo|silent|closed","delay_ms":150}
  出: {"event":"mode","id":...,"mode":...,"ok":true}
  出: {"event":"bind_error","id":...,"error":...}（端口被占等异常）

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

    def set_mode(self, mode, delay_ms=None):
        self.generation += 1
        gen = self.generation
        if delay_ms is not None:
            self.delay_ms = int(delay_ms)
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
                        self.log({"event": "bind_error", "id": self.probe_id,
                                  "error": repr(exc)})
                        self.mode = mode
                        return False
        self.mode = mode
        self.log({"event": "mode", "id": self.probe_id, "mode": mode,
                  "ok": True, "generation": gen})
        return True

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

    def run(self):
        # 初始绑定
        try:
            self.sock = self.open_socket()
        except OSError as exc:
            self.log({"event": "bind_error", "id": self.probe_id,
                      "error": repr(exc)})
        self.log({"event": "ready", "id": self.probe_id, "port": self.port,
                  "mode": self.mode})

        stdin_fd = sys.stdin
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
                line = stdin_fd.readline()
                if not line:
                    break
                try:
                    cmd = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if cmd.get("cmd") == "set_mode":
                    self.set_mode(cmd.get("mode", PROBE_MODE_ECHO),
                                  cmd.get("delay_ms"))
                elif cmd.get("cmd") == "shutdown":
                    break

            if sock is not None and sock in rlist:
                try:
                    data, addr = sock.recvfrom(4096)
                except (BlockingIOError, OSError):
                    continue
                self.handle_packet(data, addr)

        with self.sock_lock:
            if self.sock is not None:
                self.sock.close()
                self.sock = None
        self.log({"event": "stopped", "id": self.probe_id})


def main():
    probe_id = sys.argv[1]
    host = sys.argv[2]
    port = int(sys.argv[3])
    ProbeProcess(probe_id, host, port).run()


if __name__ == "__main__":
    main()
