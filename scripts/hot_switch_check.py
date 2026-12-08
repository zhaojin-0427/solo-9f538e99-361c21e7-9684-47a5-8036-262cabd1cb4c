#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""探头热切换确认语义 —— 端到端复测（仅标准库）。

对照“接口回包 / /api/status / /api/events 探头回执 / UDP 数据面 / 进程信号”
逐条验证任务要求：

  A. 常规切换：接口必须等探头 mode_ack，且回执 req_id/mode/delay_ms 完全匹配
     才回成功；数据面行为与模式一致。
  B. 暂停一台探头（SIGSTOP）后先 closed 再 echo：
       - 接口不再“提前成功”：在途请求保持 confirming；
       - 1.5s 无结论 -> 响应与 status 均为 unconfirmed（页面显示“未确认”）；
       - 期间 busy 请求立即 409 报忙并拒绝；默认策略的后来请求排队等候；
       - 其他探头照常切换，/api/status、/api/rounds 持续成功；
       - SIGCONT 恢复后，迟到回执对账 actual effective，页面按实际生效更新；
       - 回切 echo 经确认生效，旧回执不错翻页面；服务/探头 PID 不变。
  C. 修复模式下，轮次发起时已有切换待确认 / 本轮改过设置的探头：
       - 四台实测结论照常给出，且发起后 500ms 内结果可查；
       - 轮次记录标记 mode_uncertain 与 uncertain_probes；
       - 分析含 uncertain_exempt，且不对该探头下 false_positive 判定。

用法：python3 -I scripts/hot_switch_check.py [BASE_URL]
建议先启动服务：python -m app.app   （或 docker compose up）
"""
import json
import os
import signal
import socket
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"
STOP_WAIT_S = 1.5          # 与 config.SWITCH_CONFIRM_TIMEOUT_S 对齐
PASS, FAIL = [], []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("  ✓ " if cond else "  ✗ ") + name + ("" if cond else "  -> " + str(detail)))


def http(path, method="GET", body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        try:
            payload = json.loads(exc.read())
        except Exception:
            payload = {}
        return exc.code, payload
    except Exception as exc:  # 连接失败等
        return 0, {"ok": False, "error": repr(exc)}


def status():
    code, data = http("/api/status", timeout=5)
    assert code == 200 and data.get("ok"), "status 不可用: %s %s" % (code, data)
    return data


def probe(pid_id, st=None):
    st = st or status()
    for p in st["probes"]:
        if p["id"] == pid_id:
            return p
    raise KeyError(pid_id)


def post_mode(pid_id, mode, delay=None, extra=None, timeout=10):
    body = {"mode": mode}
    if delay is not None:
        body["delay_ms"] = delay
    if extra:
        body.update(extra)
    return http("/api/probes/%s/mode" % pid_id, "POST", body, timeout=timeout)


def wait_state(pid_id, pred, timeout=3.0, interval=0.02):
    end = time.time() + timeout
    last = None
    while time.time() < end:
        last = probe(pid_id)
        if pred(last):
            return last, True
        time.sleep(interval)
    return last, False


def wait_round(rid, timeout=3.0):
    end = time.time() + timeout
    while time.time() < end:
        code, data = http("/api/rounds/" + rid, timeout=5)
        r = data.get("round")
        if r and r.get("state") == "done":
            return r
        time.sleep(0.01)
    raise AssertionError("round %s 未完成" % rid)


def acks(pid_id, req_id=None):
    _, data = http("/api/events", timeout=5)
    out = [e for e in data.get("events", [])
           if e.get("id") == pid_id and e.get("event") == "mode_ack"]
    if req_id:
        out = [e for e in out if e.get("req_id") == req_id]
    return out


def udp_data_plane(port, timeout=1.0):
    """返回 (kind, detail)：echo / unreachable / timeout / oserror。"""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.settimeout(timeout)
    try:
        s.connect(("127.0.0.1", port))
        s.sendall(b"PING|hot-switch-check|1")
        data, _ = s.recvfrom(4096)
        return "echo", data.decode("ascii", "replace")
    except ConnectionRefusedError:
        return "unreachable", "ECONNREFUSED"
    except socket.timeout:
        return "timeout", None
    except OSError as exc:
        return "oserror", repr(exc)
    finally:
        s.close()


def signal_probe(os_pid, sig):
    os.kill(os_pid, sig)


class PostThread(threading.Thread):
    def __init__(self, pid_id, body):
        super().__init__(daemon=True)
        self.pid_id = pid_id
        self.body = body
        self.code = None
        self.data = None
        self.t0 = None
        self.dt = None

    def run(self):
        self.t0 = time.monotonic()
        self.code, self.data = http(
            "/api/probes/%s/mode" % self.pid_id, "POST", self.body, timeout=10)
        self.dt = (time.monotonic() - self.t0) * 1000.0


def normalize_all_echo():
    code, data = http("/api/probes/mode", "POST",
                      {"modes": {p: "echo" for p in
                                 ("probe-1", "probe-2", "probe-3", "probe-4")}},
                      timeout=10)
    assert code == 200 and data.get("ok"), "批量恢复 echo 失败: %s %s" % (code, data)
    return data


def main():
    print("== 0) 服务可达性 / PID / 页面 ==")
    st0 = status()
    pid0 = st0["pid"]
    pids0 = {p["id"]: p["pid"] for p in st0["probes"]}
    check("四探头在线且字段齐全",
          len(st0["probes"]) == 4 and all(p["alive"] for p in st0["probes"])
          and all(p.get("switch_state") == "idle" for p in st0["probes"]),
          json.dumps(st0["probes"], ensure_ascii=False)[:400])
    try:
        with urllib.request.urlopen(BASE + "/", timeout=5) as resp:
            page_code = resp.status
            html = resp.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001
        page_code, html = 0, repr(exc)
    check("巡检页 HTML 可访问且含热切换确认 UI",
          page_code == 200 and "热切换确认" in html and "mode_ack" in html,
          "code=%s" % page_code)
    normalize_all_echo()
    time.sleep(0.2)

    print("== A) 常规切换：回执匹配 mode+delay 才成功，并与探头事件/数据面一致 ==")
    matrix = [
        ("probe-1", "echo", None, 3901, "echo"),
        ("probe-2", "delay_echo", 200, 3902, "echo"),
        ("probe-3", "silent", None, 3903, "timeout"),
        ("probe-4", "closed", None, 3904, "unreachable"),
    ]
    for pid_id, mode, delay, port, expect_dp in matrix:
        code, res = post_mode(pid_id, mode, delay)
        want_delay = delay if delay is not None else 150
        ok_resp = (code == 200 and res.get("ok") is True
                    and res.get("confirmed") is True
                    and res.get("state") == "confirmed"
                    and res.get("mode") == mode
                    and int(res.get("delay_ms")) == want_delay
                    and bool(res.get("req_id")))
        check("%s -> %s%s 接口回 confirmed 且 mode/delay 匹配"
              % (pid_id, mode, ("@%s" % delay) if delay else ""),
              ok_resp, "code=%s resp=%s" % (code, json.dumps(res, ensure_ascii=False)[:300]))
        # 探头事件里必须有同 req_id 的 mode_ack，且 mode/delay 一致
        evs = acks(pid_id, res.get("req_id"))
        check("%s 探头事件存在同 req_id 的 mode_ack 且 mode/delay 一致" % pid_id,
              len(evs) == 1 and evs[0].get("ok") is True
              and evs[0].get("mode") == mode
              and int(evs[0].get("delay_ms")) == want_delay,
              json.dumps(evs, ensure_ascii=False)[:300])
        # /api/status 的实际生效设置更新
        p = probe(pid_id)
        check("%s status 实际生效=%s/%s（非请求期望占位）"
              % (pid_id, mode, want_delay),
              p["mode"] == mode and int(p["delay_ms"]) == want_delay
              and p["switch_state"] == "confirmed",
              json.dumps({k: p.get(k) for k in ("mode", "delay_ms", "switch_state")},
                         ensure_ascii=False))
        # 数据面实测
        kind, detail = udp_data_plane(port, timeout=1.2)
        check("%s 数据面实测 %s（期望 %s）" % (pid_id, kind, expect_dp),
              kind == expect_dp, "kind=%s detail=%r" % (kind, detail))
        check("%s 单次确认耗时 < 1500ms（实际 %.0fms）"
              % (pid_id, res.get("elapsed_ms", -1)),
              res.get("elapsed_ms", 9999) < 1500, str(res.get("elapsed_ms")))
    # 恢复全 echo
    normalize_all_echo()
    for pid_id, port in (("probe-1", 3901), ("probe-2", 3902),
                         ("probe-3", 3903), ("probe-4", 3904)):
        kind, _ = udp_data_plane(port, timeout=0.8)
        check("恢复后 %s 数据面恢复 echo" % pid_id, kind == "echo", kind)

    print("== B) 暂停 probe-4：closed 在途 -> busy 拒绝 / 其他探头照常 / "
          "1.5s 未确认 / 恢复后迟到回执对账 / 回切生效 ==")
    p4 = probe("probe-4")
    pid4_os = p4["pid"]
    try:
        signal_probe(pid4_os, signal.SIGSTOP)
        paused_ok = True
    except OSError as exc:
        paused_ok = False
        check("SIGSTOP probe-4 (pid=%s)" % pid4_os, False, repr(exc))
    if paused_ok:
        check("已 SIGSTOP probe-4 子进程 PID=%s" % pid4_os, True)
        t_closed = PostThread("probe-4", {"mode": "closed"})
        t_closed.start()
        p_pend, seen_pending = wait_state(
            "probe-4", lambda p: p["switch_state"] == "confirming", timeout=2.0)
        req_closed = (p_pend.get("switch") or {}).get("req_id") if seen_pending else None
        check("暂停后 closed 请求被受理，status 显示 confirming（已受理待确认）",
              seen_pending and bool(req_closed), json.dumps(p_pend.get("switch"), ensure_ascii=False))
        time.sleep(0.35)
        check("1.5s 窗口内 closed 请求未提前返回成功（线程仍在等待回执）",
              t_closed.is_alive(), "thread finished early: %s" % t_closed.data)

        # B1) 同探头后来的 busy 请求：立即 409 报忙，拒绝该次切换
        t_busy0 = time.monotonic()
        code_busy, res_busy = post_mode("probe-4", "echo", extra={"conflict": "busy"})
        busy_ms = (time.monotonic() - t_busy0) * 1000
        check("busy 策略：在途时第二个请求返回 409 且 code=probe_busy（报忙即拒绝）",
              code_busy == 409 and res_busy.get("ok") is False
              and res_busy.get("code") == "probe_busy",
              "code=%s resp=%s" % (code_busy, json.dumps(res_busy, ensure_ascii=False)[:300]))
        check("busy 拒绝快速返回（<500ms，实际 %.0fms）且未占用新请求位" % busy_ms,
              busy_ms < 500 and (probe("probe-4")["switch"] or {}).get("req_id") == req_closed,
              "busy_ms=%.0f" % busy_ms)

        # B2) 等待期间其他探头照常切换并确认
        code1, r1 = post_mode("probe-1", "silent")
        check("等待期间 probe-1 切 silent 仍确认成功",
              code1 == 200 and r1.get("confirmed") is True and r1.get("mode") == "silent",
              json.dumps(r1, ensure_ascii=False)[:200])
        code1b, r1b = post_mode("probe-1", "echo")
        check("等待期间 probe-1 切回 echo 仍确认成功",
              code1b == 200 and r1b.get("confirmed") is True,
              json.dumps(r1b, ensure_ascii=False)[:200])

        # B3) 查询持续成功
        q_ok = True
        for _ in range(8):
            c, d = http("/api/status", timeout=5)
            q_ok = q_ok and c == 200 and d.get("ok")
        c, d = http("/api/rounds", timeout=5)
        q_ok = q_ok and c == 200 and isinstance(d.get("rounds"), list)
        check("等待期间 /api/status 与 /api/rounds 持续成功", q_ok)
        check("等待期间服务 PID 不变", status()["pid"] == pid0)

        # B4) 满 1.5s 无结论 -> 未确认
        t_closed.join(timeout=5)
        check("closed 请求线程在 ~1.5s 后结束（无回执）", not t_closed.is_alive())
        rc = t_closed.data or {}
        check("closed 回包不是成功：ok=false state=unconfirmed code=switch_unconfirmed",
              t_closed.code == 200 and rc.get("ok") is False
              and rc.get("state") == "unconfirmed"
              and rc.get("code") == "switch_unconfirmed",
              "code=%s data=%s" % (t_closed.code, json.dumps(rc, ensure_ascii=False)[:300]))
        check("未确认结论耗时落在 1.45~1.9s（发出满 1.5s 判无结论，实际 %.0fms）"
              % rc.get("elapsed_ms", -1),
              1450 <= rc.get("elapsed_ms", 0) <= 1900, str(rc.get("elapsed_ms")))
        p4u = probe("probe-4")
        check("status 显示 probe-4 switch_state=unconfirmed / unconfirmed=true",
              p4u["switch_state"] == "unconfirmed" and p4u["unconfirmed"] is True,
              json.dumps(p4u.get("switch"), ensure_ascii=False)[:300])
        check("未确认期间页面实际生效设置仍为最后已确认的 echo（不被请求值覆盖）",
              p4u["mode"] == "echo" and p4u["delay_ms"] == 150,
              "mode=%s" % p4u["mode"])
        check("status 顶层列出未确认探头", "probe-4" in status().get("switch_unconfirmed", []))

        # B5) 探头恢复：迟到回执对账，页面按实际生效更新为 closed
        signal_probe(pid4_os, signal.SIGCONT)
        p4r, reconciled = wait_state(
            "probe-4", lambda p: p["mode"] == "closed", timeout=5.0)
        late_evs = acks("probe-4", req_closed)
        check("SIGCONT 后迟到的 closed 回执到达并把实际生效对账为 closed",
              reconciled and len(late_evs) == 1 and late_evs[0].get("mode") == "closed",
              "p4=%s evs=%s" % (json.dumps({k: p4r.get(k) for k in ("mode","switch_state")}, ensure_ascii=False),
                                json.dumps(late_evs, ensure_ascii=False)[:200]))
        check("旧回执迟到不回改请求结论（仍 unconfirmed），但 switch.late_ack 已标记对账",
              p4r["switch_state"] == "unconfirmed"
              and (p4r.get("switch") or {}).get("late_ack") is True,
              json.dumps(p4r.get("switch"), ensure_ascii=False)[:300])
        kind, detail = udp_data_plane(3904, timeout=1.0)
        check("恢复后 probe-4 数据面确实 closed（connected UDP 收到 ECONNREFUSED）",
              kind == "unreachable", "kind=%s detail=%r" % (kind, detail))

        # B6) 回切 echo：这次必须确认生效
        code_e, res_e = post_mode("probe-4", "echo")
        evs_e = acks("probe-4", res_e.get("req_id"))
        check("恢复后回切 echo 接口回 confirmed",
              code_e == 200 and res_e.get("confirmed") is True and res_e.get("mode") == "echo",
              json.dumps(res_e, ensure_ascii=False)[:300])
        check("回切 echo 有匹配 req_id 的探头回执",
              len(evs_e) == 1 and evs_e[0].get("mode") == "echo"
              and int(evs_e[0].get("delay_ms")) == 150)
        kind, _ = udp_data_plane(3904, timeout=1.0)
        check("回切后 probe-4 数据面恢复 echo", kind == "echo", kind)
        p4f = probe("probe-4")
        check("回切后 status 实际生效=echo 且 switch_state=confirmed",
              p4f["mode"] == "echo" and p4f["switch_state"] == "confirmed",
              json.dumps({k: p4f.get(k) for k in ("mode","switch_state")}, ensure_ascii=False))
        check("probe-4 子进程 PID 全程不变（%s）" % pid4_os,
              probe("probe-4")["pid"] == pid4_os)

    print("== B2) 暂停 probe-3：closed 先受理在途，echo 作为排队请求；"
          "恢复后按序确认，第二次切换不再被吞 ==")
    p3 = probe("probe-3")
    pid3_os = p3["pid"]
    try:
        signal_probe(pid3_os, signal.SIGSTOP)
        p3_paused = True
    except OSError as exc:
        p3_paused = False
        check("SIGSTOP probe-3 (pid=%s)" % pid3_os, False, repr(exc))
    if p3_paused:
        check("已 SIGSTOP probe-3 子进程 PID=%s" % pid3_os, True)
        t_c = PostThread("probe-3", {"mode": "closed"})
        t_c.start()
        p3pend, seen = wait_state("probe-3",
                                  lambda p: p["switch_state"] == "confirming", 2.0)
        req_c = (p3pend.get("switch") or {}).get("req_id") if seen else None
        check("closed 请求先进入 confirming（持 per-probe 锁）", seen and bool(req_c))
        # 此时第二个请求（echo，默认 wait 策略）发起：应排队而不是提前成功
        t_e = PostThread("probe-3", {"mode": "echo"})
        t_e.start()
        time.sleep(0.4)
        check("echo 排队期间两个请求均未返回成功（不提前回成功）",
              t_c.is_alive() and t_e.is_alive(),
              "c_alive=%s e_alive=%s" % (t_c.is_alive(), t_e.is_alive()))
        check("排队期间 status 仍指向先受理的 closed 请求",
              (probe("probe-3")["switch"] or {}).get("req_id") == req_c)
        # 恢复探头：管道中 closed 先被处理并回执，随后 echo 发出并回执
        signal_probe(pid3_os, signal.SIGCONT)
        t_c.join(timeout=6)
        t_e.join(timeout=6)
        check("closed 线程恢复后拿到 confirmed（%.0fms）" % (t_c.dt or -1),
              not t_c.is_alive() and (t_c.data or {}).get("confirmed") is True
              and (t_c.data or {}).get("mode") == "closed",
              json.dumps(t_c.data, ensure_ascii=False)[:300])
        check("echo 排队请求随后拿到 confirmed（第二次切换确实生效，"
              "实际 %.0fms）" % (t_e.dt or -1),
              not t_e.is_alive() and (t_e.data or {}).get("confirmed") is True
              and (t_e.data or {}).get("mode") == "echo",
              json.dumps(t_e.data, ensure_ascii=False)[:300])
        req_e = (t_e.data or {}).get("req_id")
        # 事件顺序与 req 匹配：closed 回执在前、echo 回执在后
        evs3 = acks("probe-3")
        ids_order = [e.get("req_id") for e in evs3]
        check("探头事件中 closed(req=%s) 回执先于 echo(req=%s) 回执"
              % (str(req_c)[:8], str(req_e)[:8]),
              req_c in ids_order and req_e in ids_order
              and ids_order.index(req_c) < ids_order.index(req_e)
              and any(e.get("req_id") == req_c and e.get("mode") == "closed" for e in evs3)
              and any(e.get("req_id") == req_e and e.get("mode") == "echo" for e in evs3),
              json.dumps([(e.get("mode"), (e.get("req_id") or "")[:8]) for e in evs3],
                         ensure_ascii=False))
        p3f = probe("probe-3")
        check("恢复+排队切换后 status 实际生效为 echo（页面按实际设置更新）",
              p3f["mode"] == "echo" and p3f["switch_state"] == "confirmed",
              json.dumps({k: p3f.get(k) for k in ("mode","switch_state")}, ensure_ascii=False))
        kind, _ = udp_data_plane(3903, timeout=1.0)
        check("probe-3 数据面恢复 echo（旧缺陷中第二次 echo 会卡在缓冲里不生效）",
              kind == "echo", kind)
        check("probe-3 子进程 PID 不变（%s）" % pid3_os, probe("probe-3")["pid"] == pid3_os)
        # 确保没有残留 STOP 状态
        if probe("probe-3")["alive"] is False:
            signal_probe(pid3_os, signal.SIGCONT)

    print("== C) 修复模式巡检：不确定性标记 + 照常实测 + 免判误报 + 500ms 可查 ==")
    code, _ = http("/api/mode/fix", "POST")
    check("启用 fixed 引擎", code == 200 and status()["engine_mode"] == "fixed")
    normalize_all_echo()

    print("  -- C1) 轮次发起时 probe-2 有已受理切换待确认（暂停态）--")
    p2 = probe("probe-2")
    pid2_os = p2["pid"]
    try:
        signal_probe(pid2_os, signal.SIGSTOP)
        c1_paused = True
    except OSError as exc:
        c1_paused = False
        check("SIGSTOP probe-2", False, repr(exc))
    if c1_paused:
        t_sw = PostThread("probe-2", {"mode": "silent"})
        t_sw.start()
        _, seen_p = wait_state("probe-2",
                               lambda p: p["switch_state"] == "confirming", 2.0)
        check("probe-2 切换已受理待确认", seen_p)
        t_q0 = time.monotonic()
        code_r, rd = http("/api/rounds", "POST", timeout=10)
        rid = rd["round"]["round_id"]
        r1 = wait_round(rid)
        query_ms = (time.monotonic() - t_q0) * 1000.0
        check("四台结果在发起后 500ms 内可查（实测 %.0fms，轮次耗时 %sms）"
              % (query_ms, r1.get("elapsed_ms")),
              code_r == 200 and r1["state"] == "done"
              and all(r1["results"].get(p) for p in
                      ("probe-1", "probe-2", "probe-3", "probe-4"))
              and query_ms <= 500 and r1.get("budget_ok") is True,
              "query_ms=%.0f elapsed=%s" % (query_ms, r1.get("elapsed_ms")))
        st2 = r1["results"]["probe-2"]["status"]
        check("不确定探头仍照常给出实测结论：probe-2 暂停无回 -> timeout（实测 %s），"
              "其余三台 ok" % st2,
              st2 == "timeout"
              and all(r1["results"][p]["status"] == "ok"
                      for p in ("probe-1", "probe-3", "probe-4")),
              json.dumps({k: v["status"] for k, v in r1["results"].items()},
                         ensure_ascii=False))
        unc = r1.get("uncertain_probes", {})
        check("轮次标记 uncertain_probes 含 probe-2 且原因为 switch_pending_at_start",
              "probe-2" in unc and "switch_pending_at_start" in unc["probe-2"],
              json.dumps(unc, ensure_ascii=False))
        check("probe-2 结果带 mode_uncertain 标记",
              r1["results"]["probe-2"].get("mode_uncertain") is True)
        kinds = [(a.get("probe_id"), a.get("kind")) for a in r1.get("analysis", [])]
        check("分析含 probe-2 的 uncertain_exempt 豁免说明",
              ("probe-2", "uncertain_exempt") in kinds, str(kinds))
        check("本轮不对 probe-2 下 false_positive 判定",
              not any(a.get("probe_id") == "probe-2"
                      and a.get("kind") == "false_positive"
                      for a in r1.get("analysis", [])), str(kinds))
        # 恢复探头并收尾切换
        signal_probe(pid2_os, signal.SIGCONT)
        t_sw.join(timeout=6)
        check("恢复后 probe-2 的 silent 切换拿到确认",
              (t_sw.data or {}).get("confirmed") is True
              and (t_sw.data or {}).get("mode") == "silent",
              json.dumps(t_sw.data, ensure_ascii=False)[:200])
        post_mode("probe-2", "echo")

    print("  -- C2) 本轮运行期间 probe-3 改过设置（版本增长）--")
    post_mode("probe-1", "delay_echo", 250)   # 把轮次拉长到 ~250ms
    post_mode("probe-3", "echo")
    t_q0 = time.monotonic()
    code_r, rd = http("/api/rounds", "POST", timeout=10)
    rid2 = rd["round"]["round_id"]
    # 轮次在跑（probe-1 250ms 延迟）期间受理 probe-3 -> closed
    time.sleep(0.03)
    code_c, res_c = post_mode("probe-3", "closed")
    r2 = wait_round(rid2)
    query_ms2 = (time.monotonic() - t_q0) * 1000.0
    check("C2 切换请求本身确认成功", code_c == 200 and res_c.get("confirmed") is True,
          json.dumps(res_c, ensure_ascii=False)[:200])
    check("C2 轮次四台结论齐全且 ≤500ms（查询耗时 %.0fms，轮次 %sms）"
          % (query_ms2, r2.get("elapsed_ms")),
          all(r2["results"].get(p) for p in
              ("probe-1", "probe-2", "probe-3", "probe-4"))
          and r2.get("elapsed_ms") <= 500 and r2.get("budget_ok") is True,
          "elapsed=%s" % r2.get("elapsed_ms"))
    unc2 = r2.get("uncertain_probes", {})
    check("C2 轮次标记 probe-3 changed_during_round（本轮改过设置）",
          "probe-3" in unc2 and "changed_during_round" in unc2["probe-3"],
          json.dumps(unc2, ensure_ascii=False))
    kinds2 = [(a.get("probe_id"), a.get("kind")) for a in r2.get("analysis", [])]
    check("C2 对 probe-3 给出 uncertain_exempt 且免判 false_positive",
          ("probe-3", "uncertain_exempt") in kinds2
          and not any(p == "probe-3" and k == "false_positive" for p, k in kinds2),
          str(kinds2))
    # 收尾恢复
    post_mode("probe-3", "echo")
    post_mode("probe-1", "echo")
    normalize_all_echo()

    print("== D) 收尾：PID 全程不变 / 错误入参 / 批量接口 ==")
    st_end = status()
    check("服务主 PID 全程不变（%s -> %s）" % (pid0, st_end["pid"]),
          st_end["pid"] == pid0)
    end_pids = {p["id"]: p["pid"] for p in st_end["probes"]}
    check("四个探头子进程 PID 全程不变（无重启）", end_pids == pids0,
          "start=%s end=%s" % (pids0, end_pids))
    c404, _ = post_mode("probe-9", "echo")
    c400, d400 = http("/api/probes/probe-1/mode", "POST", {"mode": "nope"})
    check("未知探头 404 / 非法 mode 400", c404 == 404 and c400 == 400 and d400.get("ok") is False,
          "%s %s" % (c404, c400))
    code_b, db = http("/api/probes/mode", "POST",
                       {"modes": {p: "echo" for p in
                                  ("probe-1", "probe-2", "probe-3", "probe-4")}})
    check("批量切换接口 ok=true 且每项带 confirmed 状态",
          code_b == 200 and db.get("ok") is True
          and all(x.get("confirmed") for x in db.get("changed", [])),
          json.dumps(db, ensure_ascii=False)[:300])
    # 再跑一轮 fixed 全 echo：四台全 ok
    _, rd = http("/api/rounds", "POST")
    rf = wait_round(rd["round"]["round_id"])
    check("最终 fixed 轮四台全 ok",
          all(rf["results"][p]["status"] == "ok"
              for p in ("probe-1", "probe-2", "probe-3", "probe-4")),
          json.dumps({k: v["status"] for k, v in rf["results"].items()}, ensure_ascii=False))

    print("\n==== 热切换复测结果：%d 通过 / %d 失败 ====" % (len(PASS), len(FAIL)))
    if FAIL:
        print("失败项：")
        for f in FAIL:
            print("  - " + f)
        sys.exit(1)


if __name__ == "__main__":
    main()
