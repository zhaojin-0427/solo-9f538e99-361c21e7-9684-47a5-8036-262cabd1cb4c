#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""端到端冒烟演练（仅用标准库）。

覆盖：
  1. 旧模式复现误报：关闭 probe-3，probe-4 被误报 unreachable；
  2. 启用修复：同故障下 unreachable 只落在 probe-3，probe-4 正常；
  3. 切换/回退只影响新轮次，服务 PID 不变，持续查询成功；
  4. 双轮交错：峰值 ≤ 8、每轮 ≤ 500ms；
  5. 迟到回包（400ms）：上一轮 probe 判 timeout，结果不被改写，也不计入下一轮；
  6. silent -> timeout；混合故障矩阵；
  7. 回退后旧模式行为恢复。
用法：python3 scripts/smoke.py [BASE_URL]
"""
import json
import sys
import time
import urllib.request
import urllib.error

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"
PASS, FAIL = [], []


def call(path, method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def wait_round(rid, timeout=3.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = call("/api/rounds/" + rid)["round"]
        if r["state"] == "done":
            return r
        time.sleep(0.05)
    raise AssertionError("round %s 未在 %ss 内完成" % (rid, timeout))


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(("  ✓ " if cond else "  ✗ ") + name + ("" if cond else "  -> " + detail))


def set_modes(modes, delays=None):
    body = {"modes": modes}
    if delays:
        body["delays"] = delays
    return call("/api/probes/mode", "POST", body)


def one_round():
    rid = call("/api/rounds", "POST")["round"]["round_id"]
    return wait_round(rid)


def st(r, pid):
    return r["results"][pid]["status"]


def main():
    print("== 0) 服务可达性 / PID ==")
    s0 = call("/api/status")
    pid0 = s0["pid"]
    check("四探头在线且初始 echo",
          all(p["mode"] == "echo" and p["alive"] for p in s0["probes"]),
          str(s0["probes"]))

    print("== 1) 旧模式基线：全 echo 应全 ok，且 ≤500ms ==")
    call("/api/mode/rollback", "POST")
    r = one_round()
    check("legacy 基线四台全 ok",
          all(st(r, p) == "ok" for p in ("probe-1", "probe-2", "probe-3", "probe-4")),
          json.dumps(r["results"], ensure_ascii=False))
    check("legacy 轮次耗时 ≤500ms", r["elapsed_ms"] <= 500, str(r["elapsed_ms"]))

    print("== 2) 旧模式复现误报：关 probe-3，probe-4 应被误报 ==")
    set_modes({"probe-1": "echo", "probe-2": "echo",
               "probe-3": "closed", "probe-4": "echo"})
    time.sleep(0.3)
    r = one_round()
    check("probe-3 未被正确报正常（closed 引发错误）",
          st(r, "probe-3") in ("unreachable", "timeout"),
          st(r, "probe-3"))
    check("【误报复现】probe-4 正常却被报 unreachable",
          st(r, "probe-4") == "unreachable",
          "实际=%s %s" % (st(r, "probe-4"),
                          r["results"]["probe-4"]["detail"]))
    fp = [a for a in r["analysis"] if a["kind"] == "false_positive"]
    check("分析中标出 false_positive(probe-4)",
          any(a["probe_id"] == "probe-4" for a in fp), str(fp))

    print("== 3) 启用修复：同故障，错误只归 probe-3 ==")
    call("/api/peak/reset", "POST")
    fx = call("/api/mode/fix", "POST")
    check("模式切换返回 fixed 且 PID 不变", fx["new"] == "fixed" and fx["pid"] == pid0)
    r = one_round()
    check("fixed: probe-3 unreachable", st(r, "probe-3") == "unreachable",
          st(r, "probe-3"))
    check("fixed: probe-4 恢复 ok（误报消除）", st(r, "probe-4") == "ok",
          st(r, "probe-4"))
    check("fixed: probe-1/2 仍 ok",
          st(r, "probe-1") == "ok" and st(r, "probe-2") == "ok")
    check("fixed 轮次 ≤500ms", r["elapsed_ms"] <= 500, str(r["elapsed_ms"]))
    check("不可达仅记录在 probe-3",
          all(v["status"] != "unreachable"
              for k, v in r["results"].items() if k != "probe-3"))
    check("fixed 单轮使用 4 个套接字", r["stats"]["sockets_used"] == 4)

    print("== 4) 双轮交错：峰值 ≤8、两轮都 ≤500ms、结论一致 ==")
    ids = call("/api/rounds/two", "POST", {"stagger_ms": 80})["rounds"]
    rs = [wait_round(x) for x in ids]
    check("两轮均完成", all(x["state"] == "done" for x in rs))
    check("两轮均 ≤500ms", all(x["elapsed_ms"] <= 500 for x in rs),
          str([x["elapsed_ms"] for x in rs]))
    s2 = call("/api/status")
    check("探测端套接字实测峰值 ≤ 8", s2["socket_peak_observed"] <= 8,
          str(s2["socket_peak_observed"]))
    check("峰值确实达到 8（两轮并发各 4 个）",
          s2["socket_peak_observed"] == 8, str(s2["socket_peak_observed"]))
    check("两轮结论一致（同故障快照）",
          rs[0]["results"] == rs[1]["results"] or
          all(rs[0]["results"][k]["status"] == rs[1]["results"][k]["status"]
              for k in rs[0]["results"]))
    check("当前套接字已全部释放（current=0）", s2["socket_current"] == 0)

    print("== 5) 迟到回包（400ms > 300ms 窗口）：不改写、不计入 ==")
    set_modes({"probe-1": "echo", "probe-2": "echo",
               "probe-3": "delay_echo", "probe-4": "echo"},
              delays={"probe-3": 400})
    time.sleep(0.2)
    r1 = one_round()
    check("上一轮 probe-3 判 timeout（400ms 晚于 300ms 窗口）",
          st(r1, "probe-3") == "timeout", st(r1, "probe-3"))
    snapshot = json.dumps(r1["results"], sort_keys=True)
    time.sleep(0.6)  # 等迟到包到达
    r1b = call("/api/rounds/" + r1["round_id"])["round"]
    check("迟到回包未改写上一轮结果（结果不可变）",
          json.dumps(r1b["results"], sort_keys=True) == snapshot)
    # 下一轮：probe-3 仍是 400ms 延迟 -> 依然 timeout，且不把旧包算进来
    r2 = one_round()
    check("下一轮 probe-3 仍按本轮规则判 timeout，未计入上一轮迟到包",
          st(r2, "probe-3") == "timeout", st(r2, "probe-3"))
    check("下一轮其余三台 ok",
          all(st(r2, p) == "ok" for p in ("probe-1", "probe-2", "probe-4")))

    print("== 6) 混合故障矩阵：closed + silent + delay(150) + echo ==")
    set_modes({"probe-1": "echo", "probe-2": "delay_echo",
               "probe-3": "silent", "probe-4": "closed"},
              delays={"probe-2": 150})
    time.sleep(0.3)
    r = one_round()
    check("probe-1 echo -> ok", st(r, "probe-1") == "ok")
    check("probe-2 delay 150ms -> ok（300ms 窗口内）",
          st(r, "probe-2") == "ok", st(r, "probe-2"))
    check("probe-3 silent -> timeout", st(r, "probe-3") == "timeout",
          st(r, "probe-3"))
    check("probe-4 closed -> unreachable（错误归属正确）",
          st(r, "probe-4") == "unreachable", st(r, "probe-4"))
    check("混合故障轮 ≤500ms", r["elapsed_ms"] <= 500, str(r["elapsed_ms"]))

    print("== 7) 回退：只影响新轮次，PID 不变，查询持续成功 ==")
    calls_before = len(call("/api/rounds")["rounds"])
    # 恢复事故标准布局：probe-3 关端口，其余正常，便于核对回退后误报重现
    set_modes({"probe-1": "echo", "probe-2": "echo",
               "probe-3": "closed", "probe-4": "echo"})
    time.sleep(0.3)
    rb = call("/api/mode/rollback", "POST")
    check("回退后模式=legacy 且 PID 不变",
          rb["new"] == "legacy" and rb["pid"] == pid0, str(rb))
    # 回退期间持续查询
    for _ in range(3):
        check("回退后 /api/status 持续成功", call("/api/status")["ok"])
    r = one_round()
    check("新轮次使用 legacy 引擎", r["engine"] == "legacy")
    check("legacy 再次把 probe-4 误报 unreachable（回退生效）",
          st(r, "probe-4") == "unreachable", st(r, "probe-4"))
    check("历史轮次仍可查询且数量增长",
          len(call("/api/rounds")["rounds"]) > calls_before)

    print("== 8) 恢复现场：全 echo + fixed ==")
    set_modes({p: "echo" for p in
               ("probe-1", "probe-2", "probe-3", "probe-4")})
    call("/api/mode/fix", "POST")
    r = one_round()
    check("恢复后四台全 ok",
          all(st(r, p) == "ok" for p in
              ("probe-1", "probe-2", "probe-3", "probe-4")))
    check("服务 PID 全程未变", call("/api/status")["pid"] == pid0)

    print("\n==== 结果：%d 通过 / %d 失败 ====" % (len(PASS), len(FAIL)))
    if FAIL:
        print("失败项：")
        for f in FAIL:
            print("  - " + f)
        sys.exit(1)


if __name__ == "__main__":
    main()
