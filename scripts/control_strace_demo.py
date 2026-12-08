#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""探头控制通道（stdin JSON 行 / stdout mode_ack）核对演示。

既可直接运行打印控制会话，也可放在 strace 下运行以核对“控制读写”系统调用：

    LOCAL_STRACE=/path/to/strace \
    $LOCAL_STRACE -f -tt -yy -s 256 -o reports/strace-control-$(date +%H%M%S).log \
      -e trace=read,write,select,select6,kill,tgkill \
      python3 -I scripts/control_strace_demo.py

演示序列：
  1. 启动单个探头（probe-ctl, 127.0.0.1:3999），等 ready；
  2. 连续下发 closed、echo 两条命令（验证原始 fd 按行分帧，多行不丢）；
  3. SIGSTOP 暂停探头后下发 silent（写管道成功但探头不读），
     再 SIGCONT 恢复，读到匹配 req_id 的 mode_ack（暂停/恢复对账）；
  4. shutdown 退出。
"""
import json
import os
import signal
import subprocess
import sys
import time

APP_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "app")
PORT = int(os.environ.get("CONTROL_DEMO_PORT", "3999"))


def log(msg):
    print("[demo] " + msg, flush=True)


def main():
    proc = subprocess.Popen(
        [sys.executable, os.path.join(APP_DIR, "probe.py"),
         "probe-ctl", "127.0.0.1", str(PORT)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, text=True, bufsize=1)
    try:
        ready = proc.stdout.readline().strip()
        log("ready <- %s" % ready)

        def send(req_id, mode, delay=150):
            cmd = {"cmd": "set_mode", "req_id": req_id,
                   "mode": mode, "delay_ms": delay}
            proc.stdin.write(json.dumps(cmd) + "\n")
            proc.stdin.flush()
            log("send -> %s" % json.dumps(cmd, ensure_ascii=False))

        def read_ack(timeout=3.0):
            # 简单按行读；探头每条命令恰好回一个 mode_ack
            line = proc.stdout.readline()
            if not line:
                raise RuntimeError("probe stdout closed")
            ev = json.loads(line)
            log("recv <- %s" % json.dumps(ev, ensure_ascii=False))
            return ev

        # 1) 连续两条命令：旧的 TextIO select+readline 实现会把第二条
        #    预读进用户态缓冲而卡住；新实现 raw os.read + 自行分帧必须都回执。
        send("ctl-closed-1", "closed")
        send("ctl-echo-2", "echo", 200)
        a1 = read_ack()
        a2 = read_ack()
        assert a1["req_id"] == "ctl-closed-1" and a1["mode"] == "closed"
        assert a2["req_id"] == "ctl-echo-2" and a2["mode"] == "echo" \
            and a2["delay_ms"] == 200

        # 2) 暂停/恢复：暂停期间命令留在管道，恢复后按序处理并回执
        os.kill(proc.pid, signal.SIGSTOP)
        log("SIGSTOP probe pid=%s" % proc.pid)
        time.sleep(0.3)
        send("ctl-silent-3", "silent")
        time.sleep(0.3)   # 探头仍暂停：不应有回执
        os.kill(proc.pid, signal.SIGCONT)
        log("SIGCONT probe pid=%s" % proc.pid)
        a3 = read_ack()
        assert a3["req_id"] == "ctl-silent-3" and a3["mode"] == "silent"

        proc.stdin.write(json.dumps({"cmd": "shutdown"}) + "\n")
        proc.stdin.flush()
        proc.wait(timeout=3)
        log("probe exited cleanly rc=%s" % proc.returncode)
        print("[demo] CONTROL CHANNEL DEMO OK")
    finally:
        if proc.poll() is None:
            proc.kill()


if __name__ == "__main__":
    main()
