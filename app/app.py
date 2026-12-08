# -*- coding: utf-8 -*-
"""Flask 巡检演练页。

路由：
  GET  /                      演练页面
  GET  /api/status            服务 PID、引擎模式、套接字实测峰值、探头状态
  POST /api/probes/<id>/mode  切换探头模式（echo/delay_echo/silent/closed）
  POST /api/probes/mode       批量切换 {probe-1: "echo", ...}
  GET  /api/events            探头子进程最近事件
  POST /api/mode/fix          启用修复（只影响之后发起的轮次）
  POST /api/mode/rollback     回退到旧模式（同上）
  POST /api/rounds            发起单轮巡检
  POST /api/rounds/two        发起两轮交错巡检
  GET  /api/rounds            轮次列表
  GET  /api/rounds/<id>       单轮详情
  POST /api/peak/reset        清零套接字峰值
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from flask import Flask, jsonify, render_template, request

from config import (
    DEFAULT_DELAY_MS,
    FLASK_HOST,
    FLASK_PORT,
    PROBE_BY_ID,
    PROBE_MODES,
    SWITCH_CONFIRM_TIMEOUT_S,
)
from round_manager import RoundManager
from socket_gauge import GAUGE
from supervisor import ProbeSupervisor
from switching import CONFLICT_BUSY, CONFLICT_WAIT, ProbeBusy, ProbeUnavailable


def create_app():
    app = Flask(__name__)
    supervisor = ProbeSupervisor()
    supervisor.start()
    manager = RoundManager(supervisor)
    app.config["SUPERVISOR"] = supervisor
    app.config["MANAGER"] = manager

    def payload_error(msg, code=400, extra=None):
        body = {"ok": False, "error": msg}
        if extra:
            body.update(extra)
        return jsonify(body), code

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/status")
    def status():
        probes = supervisor.snapshot()
        return jsonify({
            "ok": True,
            "pid": os.getpid(),
            "engine_mode": manager.get_mode(),
            "socket_peak_observed": GAUGE.get_peak(),
            "socket_current": GAUGE.current(),
            "socket_cap": 8,
            "active_rounds": manager.active_count(),
            "switch_confirm_timeout_ms": int(SWITCH_CONFIRM_TIMEOUT_S * 1000),
            "switch_pending": supervisor.registry.pending_count(),
            "switch_unconfirmed": supervisor.registry.unconfirmed_probes(),
            "probes": probes,
        })

    def _conflict_policy(body):
        """读取冲突策略：默认排队等候；显式 busy 则在途时 409 拒绝。"""
        policy = body.get("conflict") or body.get("on_conflict")
        if body.get("busy") is True and not policy:
            policy = CONFLICT_BUSY
        if policy in (CONFLICT_BUSY, CONFLICT_WAIT):
            return policy
        return CONFLICT_WAIT

    @app.post("/api/probes/<probe_id>/mode")
    def set_probe_mode(probe_id):
        if probe_id not in PROBE_BY_ID:
            return payload_error("未知探头 %s" % probe_id, 404)
        body = request.get_json(silent=True) or {}
        mode = body.get("mode")
        if mode not in PROBE_MODES:
            return payload_error("mode 必须是 %s 之一" % "/".join(PROBE_MODES))
        delay_ms = body.get("delay_ms")
        if mode == "delay_echo" and delay_ms is None:
            delay_ms = DEFAULT_DELAY_MS
        conflict = _conflict_policy(body)
        try:
            result = supervisor.set_mode(probe_id, mode, delay_ms,
                                         conflict=conflict)
        except ProbeBusy as exc:
            # 报忙即拒绝该次切换：命令未发出，返回 409 供页面/调用方识别
            return payload_error(str(exc), 409, {
                "code": "probe_busy", "probe": probe_id,
                "busy_req_id": exc.req_id, "busy_mode": exc.mode,
                "switch": supervisor.registry.status_entry(probe_id),
            })
        except ProbeUnavailable as exc:
            return payload_error(str(exc), 503, {"code": "probe_unavailable",
                                                 "probe": probe_id})
        except (KeyError, ValueError) as exc:
            return payload_error(str(exc), 400)
        # 1.5s 无确认结论：不是成功（ok=False, state=unconfirmed），
        # HTTP 仍 200 以便仅读 body 的调用方拿到结构化状态；页面显示“未确认”。
        return jsonify(result)

    @app.post("/api/probes/mode")
    def set_probe_modes_bulk():
        body = request.get_json(silent=True) or {}
        mapping = body.get("modes")
        if not isinstance(mapping, dict):
            return payload_error("需要 {\"modes\": {\"probe-1\": \"echo\"}}")
        delays = body.get("delays") or {}
        conflict = _conflict_policy(body)
        changed = []
        results = []
        for pid, mode in mapping.items():
            if pid not in PROBE_BY_ID:
                return payload_error("未知探头 %s" % pid, 404)
            if mode not in PROBE_MODES:
                return payload_error("mode 必须是 %s 之一" % "/".join(PROBE_MODES))
            delay_ms = delays.get(pid)
            if mode == "delay_echo" and delay_ms is None:
                delay_ms = DEFAULT_DELAY_MS
            try:
                res = supervisor.set_mode(pid, mode, delay_ms, conflict=conflict)
            except ProbeBusy as exc:
                return payload_error(str(exc), 409, {"code": "probe_busy",
                                                     "probe": pid})
            except ProbeUnavailable as exc:
                return payload_error(str(exc), 503,
                                     {"code": "probe_unavailable", "probe": pid})
            changed.append({"id": pid, "mode": mode,
                            "delay_ms": res["delay_ms"],
                            "state": res["state"], "confirmed": res["ok"]})
            results.append(res)
        all_ok = all(r["ok"] for r in results)
        return jsonify({"ok": all_ok, "changed": changed, "switches": results})

    @app.get("/api/events")
    def events():
        return jsonify({"ok": True, "events": supervisor.recent_events()})

    @app.post("/api/mode/fix")
    def enable_fix():
        return jsonify({"ok": True, **manager.enable_fix()})

    @app.post("/api/mode/rollback")
    def rollback():
        return jsonify({"ok": True, **manager.rollback()})

    @app.post("/api/rounds")
    def start_round():
        rec = manager.start_round()
        return jsonify({"ok": True, "round": rec})

    @app.post("/api/rounds/two")
    def start_two():
        body = request.get_json(silent=True) or {}
        stagger = int(body.get("stagger_ms", 80))
        recs = manager.start_two_staggered(stagger_ms=stagger)
        return jsonify({"ok": True,
                        "rounds": [r["round_id"] for r in recs]})

    @app.get("/api/rounds")
    def list_rounds():
        return jsonify({"ok": True, "rounds": manager.list_rounds()})

    @app.get("/api/rounds/<round_id>")
    def get_round(round_id):
        rec = manager.get_round(round_id)
        if rec is None:
            return payload_error("轮次不存在", 404)
        return jsonify({"ok": True, "round": rec})

    @app.post("/api/peak/reset")
    def reset_peak():
        return jsonify({"ok": True, "peak": manager.reset_peak()})

    @app.errorhandler(500)
    def server_error(exc):  # pragma: no cover
        return jsonify({"ok": False, "error": str(exc)}), 500

    return app


if __name__ == "__main__":
    create_app().run(host=FLASK_HOST, port=FLASK_PORT, threaded=True)
