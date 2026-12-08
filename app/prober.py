# -*- coding: utf-8 -*-
"""巡检引擎：旧模式（legacy）与修复模式（fixed）。

旧模式（复现误报）
------------------
所有探头共用 *一个* 未 connect 的 UDP 套接字，并开启 IP_RECVERR 接收异步
ICMP 错误。Linux 的行为（实测 10/10 稳定复现）：
  1. sendto 到已关闭的 probe-3 时不会同步报错，内核把 ICMP port-unreachable
     挂到该套接字的错误队列；
  2. 下一次套接字操作（对 probe-4 的 sendto）直接抛 ECONNREFUSED，而错误的
     真实原始目的地址只存在于 MSG_ERRQUEUE 里（实测原始目的=3903）；
  3. 旧代码不读错误队列、不核对原始属主，把异常直接记在“当前探头”头上，
     于是正常的 probe-4 被报成不可达；真正关端口的 probe-3 反而只超时。
strace 可核对：单 fd 上 sendto(...3903) 成功，紧接着 sendto(...3904) = -1
ECONNREFUSED。

修复模式
--------
每台探头一个独立、已 connect 的 UDP 套接字：
  - connect 后 ICMP 错误只在对应套接字上排队，错误天然按探头隔离；
  - 回包严格校验 round_id + 序号，迟到/串轮包直接丢弃，不改写任何结果；
  - 每探头 300ms 回包窗口，整轮 500ms 硬预算；
  - 每轮 4 个套接字，两轮并发峰值 8 个，由 SocketGauge 实测。
"""
import errno
import select
import socket
import time
import uuid

from config import (
    ECHO_WINDOW_MS,
    IP_RECVERR,
    LEGACY_SEND_GAP_MS,
    MODE_FIXED,
    MODE_LEGACY,
    POLL_INTERVAL_S,
    PROBES,
    ROUND_BUDGET_MS,
    SOCKET_CAP,
)
from socket_gauge import GAUGE

STATUS_OK = "ok"
STATUS_UNREACHABLE = "unreachable"
STATUS_TIMEOUT = "timeout"


def _now_ms():
    return time.monotonic() * 1000.0


def _payload(round_id, seq):
    return ("PING|%s|%d" % (round_id, seq)).encode("ascii")


def _errno_text(exc):
    name = errno.errorcode.get(exc.errno, "ERRNO%d" % (exc.errno or 0))
    return "%s: %s" % (name, exc.strerror or "")


def run_fixed_round(round_id=None, probes=None, deadline_ms=ROUND_BUDGET_MS,
                    echo_window_ms=ECHO_WINDOW_MS, gauge=GAUGE, start_barrier=None):
    """修复模式：每探头独立 connected 套接字。返回轮次结果 dict。

    start_barrier（threading.Barrier 可选）：双轮并发时在“套接字全部创建
    并 connect 完成后、发包前”同步，确保两轮 4+4 个套接字同时存活，
    实测峰值可达到上限 8。
    """
    probes = probes or PROBES
    round_id = round_id or uuid.uuid4().hex[:8]
    t0 = _now_ms()
    hard_deadline = t0 + deadline_ms
    sockets = {}
    send_ts = {}
    results = {}
    decided = set()
    discarded = 0
    fd_owner = {}

    try:
        fd_owner = {}
        pending = []   # (probe, seq, socket, payload)
        for seq, probe in enumerate(probes, start=1):
            s = gauge.create_udp()
            s.setblocking(False)
            # connect 把对端固定为该探头；其 ICMP 错误只进本套接字
            s.connect((probe["host"], probe["port"]))
            fd_owner[s.fileno()] = probe["id"]
            sockets[probe["id"]] = s
            pending.append((probe, seq, s, _payload(round_id, seq)))

        if start_barrier is not None:
            # 两轮都建好 4 个套接字（此时实测 8 个）后再一起发包
            start_barrier.wait(timeout=2.0)

        # 发包阶段（无屏障时与创建连贯执行，行为不变）
        t0 = _now_ms()
        hard_deadline = t0 + deadline_ms
        for probe, seq, s, payload in pending:
            try:
                s.send(payload)
                send_ts[probe["id"]] = _now_ms()
            except OSError as exc:  # connect 态下个别内核可能同步报错
                results[probe["id"]] = _result(
                    probe, seq, STATUS_UNREACHABLE,
                    "send 失败：%s" % _errno_text(exc), t0)
                decided.add(probe["id"])
                gauge.close_udp(s)
                fd_owner.pop(s.fileno(), None)
                sockets.pop(probe["id"], None)

        want = {probe["id"]: _payload(round_id, seq)
                for seq, probe in enumerate(probes, start=1)}
        id_to_probe = {p["id"]: p for p in probes}
        id_to_seq = {p["id"]: i for i, p in enumerate(probes, start=1)}

        while len(decided) < len(probes) and _now_ms() < hard_deadline:
            alive = [sockets[pid] for pid in sockets if pid not in decided]
            if not alive:
                break
            rlist, xlist, _ = select.select(alive, [], alive, POLL_INTERVAL_S)
            for s in set(rlist + xlist):
                pid = fd_owner.get(s.fileno())
                if pid is None or pid in decided:
                    continue
                try:
                    data = s.recv(4096)
                except OSError as exc:
                    # 本套接字专属的 ICMP 错误 -> 只记在引发错误的探头上
                    results[pid] = _result(
                        id_to_probe[pid], id_to_seq[pid],
                        STATUS_UNREACHABLE,
                        "UDP 套接字错误：%s" % _errno_text(exc), t0)
                    decided.add(pid)
                    continue
                if data == want[pid]:
                    results[pid] = _result(
                        id_to_probe[pid], id_to_seq[pid],
                        STATUS_OK, "收到同序号回包", t0)
                    decided.add(pid)
                else:
                    # 迟到/串轮/序号不符：丢弃，绝不能改写上一轮或计入下一轮
                    discarded += 1

            # 300ms 窗口到期：无回包也无错误 -> 超时
            for pid in list(sockets):
                if pid in decided:
                    continue
                if _now_ms() - send_ts[pid] >= echo_window_ms:
                    results[pid] = _result(
                        id_to_probe[pid], id_to_seq[pid],
                        STATUS_TIMEOUT,
                        "%dms 内既无同序号回包也无套接字错误" % echo_window_ms, t0)
                    decided.add(pid)

        # 硬预算兜底（正常情况下 300ms 窗口先到期，不会走到这里）
        for pid in sockets:
            if pid not in decided:
                results[pid] = _result(
                    id_to_probe[pid], id_to_seq[pid], STATUS_TIMEOUT,
                    "达到整轮 %dms 预算仍未决" % deadline_ms, t0)
                decided.add(pid)
    finally:
        for s in sockets.values():
            gauge.close_udp(s)

    return _round_summary(round_id, MODE_FIXED, t0, results, probes,
                          discarded=discarded, gauge=gauge)


def run_legacy_round(round_id=None, probes=None, deadline_ms=ROUND_BUDGET_MS,
                     echo_window_ms=ECHO_WINDOW_MS, gauge=GAUGE,
                     send_gap_ms=LEGACY_SEND_GAP_MS):
    """旧模式：共享未连接套接字 + IP_RECVERR，错误不核对属主，复现误报。"""
    probes = probes or PROBES
    round_id = round_id or uuid.uuid4().hex[:8]
    t0 = _now_ms()
    read_deadline = t0 + echo_window_ms
    hard_deadline = t0 + deadline_ms
    results = {}
    discarded = 0
    mismatched = []
    sock = gauge.create_udp()
    try:
        sock.setblocking(False)
        # 旧代码开启 RECVERR 以便“感知”ICMP 错误，却不读 MSG_ERRQUEUE
        sock.setsockopt(socket.SOL_IP, IP_RECVERR, 1)

        # ---- 发送阶段：四台共用一个未 connect 套接字 ----
        for seq, probe in enumerate(probes, start=1):
            payload = _payload(round_id, seq)
            try:
                sock.sendto(payload, (probe["host"], probe["port"]))
            except OSError as exc:
                # 缺陷：异常被直接记在“当前 sendto 的探头”头上。
                # 真实来源（前一个已关闭探头）只在错误队列里，旧代码不查。
                results[probe["id"]] = _result(
                    probe, seq, STATUS_UNREACHABLE,
                    "sendto 报错：%s —— 旧模式未核对错误队列中的原始目的地址"
                    % _errno_text(exc), t0)
                mismatched.append({
                    "blamed": probe["id"],
                    "syscall": "sendto",
                    "error": _errno_text(exc),
                    "note": "错误可能来自更早 sendto 的已关闭探头",
                })
            time.sleep(send_gap_ms / 1000.0)

        # ---- 接收阶段：按探头顺序读，回包也不做五元组属主校验 ----
        for seq, probe in enumerate(probes, start=1):
            if probe["id"] in results:
                continue
            want = _payload(round_id, seq)
            while True:
                if _now_ms() >= min(read_deadline, hard_deadline):
                    results[probe["id"]] = _result(
                        probe, seq, STATUS_TIMEOUT,
                        "等待窗口内未取得本探头回包", t0)
                    break
                rlist, xlist, _ = select.select(
                    [sock], [], [sock],
                    max(POLL_INTERVAL_S,
                        (min(read_deadline, hard_deadline) - _now_ms()) / 1000.0))
                if not (rlist or xlist):
                    continue
                try:
                    data, addr = sock.recvfrom(4096)
                except BlockingIOError:
                    # select 与 recvfrom 之间事件被消费的瞬时竞态：再等
                    continue
                except OSError as exc:
                    # 同样的缺陷在接收路径上：错误归当前槽位，不查错误队列
                    results[probe["id"]] = _result(
                        probe, seq, STATUS_UNREACHABLE,
                        "recvfrom 报错：%s —— 旧模式未核对错误队列中的原始目的地址"
                        % _errno_text(exc), t0)
                    mismatched.append({
                        "blamed": probe["id"],
                        "syscall": "recvfrom",
                        "error": _errno_text(exc),
                    })
                    break
                if data == want:
                    results[probe["id"]] = _result(
                        probe, seq, STATUS_OK, "收到同序号回包", t0)
                    break
                # 别的探头的回包在本槽读到且被消费：旧模式不做来源校验
                discarded += 1
                mismatched.append({
                    "slot": probe["id"], "got": data.decode("ascii", "replace"),
                    "from_port": addr[1],
                })
    finally:
        gauge.close_udp(sock)

    summary = _round_summary(round_id, MODE_LEGACY, t0, results, probes,
                             discarded=discarded, gauge=gauge)
    if mismatched:
        summary["stats"]["mismatched_packets"] = mismatched
    return summary


# ---------------- 辅助 ----------------

def _result(probe, seq, status, detail, t0):
    return {
        "probe_id": probe["id"],
        "address": "%s:%d" % (probe["host"], probe["port"]),
        "seq": seq,
        "status": status,
        "detail": detail,
        "elapsed_ms": round(_now_ms() - t0, 1),
    }


def _round_summary(round_id, engine, t0, results, probes, discarded, gauge):
    # 误报分析：报不可达但该探头当前并非 closed（由调用方按需要再补充模式信息）
    return {
        "round_id": round_id,
        "engine": engine,
        "started_at": t0,
        "elapsed_ms": round(_now_ms() - t0, 1),
        "results": {p["id"]: results.get(p["id"]) for p in probes},
        "stats": {
            "sockets_used": len(probes) if engine == MODE_FIXED else 1,
            "socket_cap": SOCKET_CAP,
            "gauge_peak_in_process": gauge.get_peak(),
            "discarded_packets": discarded,
        },
    }


ENGINES = {
    MODE_LEGACY: run_legacy_round,
    MODE_FIXED: run_fixed_round,
}
