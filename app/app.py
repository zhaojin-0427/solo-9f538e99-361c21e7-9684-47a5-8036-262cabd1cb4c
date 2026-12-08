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
    LATE_DELAY_MS,
    MODE_FIXED,
    MODE_LEGACY,
    PROBE_BY_ID,
    PROBE_MODES,
)
from round_manager import RoundManager
from socket_gauge import GAUGE
from supervisor import ProbeSupervisor


def create_app():
    app = Flask(__name__)
    supervisor = ProbeSupervisor()
    supervisor.start()
    manager = RoundManager(supervisor)
    app.config["SUPERVISOR"] = supervisor
    app.config["MANAGER"] = manager

    def payload_error(msg, code=400):
        return jsonify({"ok": False, "error": msg}), code

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/status")
    def status():
        return jsonify({
            "ok": True,
            "pid": os.getpid(),
            "engine_mode": manager.get_mode(),
            "socket_peak_observed": GAUGE.get_peak(),
            "socket_current": GAUGE.current(),
            "socket_cap": 8,
            "active_rounds": manager.active_count(),
            "probes": supervisor.snapshot(),
        })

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
        supervisor.set_mode(probe_id, mode, delay_ms)
        return jsonify({"ok": True, "probe": probe_id, "mode": mode,
                        "delay_ms": supervisor.delays[probe_id]})

    @app.post("/api/probes/mode")
    def set_probe_modes_bulk():
        body = request.get_json(silent=True) or {}
        mapping = body.get("modes")
        if not isinstance(mapping, dict):
            return payload_error("需要 {\"modes\": {\"probe-1\": \"echo\"}}")
        changed = []
        for pid, mode in mapping.items():
            if pid not in PROBE_BY_ID:
                return payload_error("未知探头 %s" % pid, 404)
            if mode not in PROBE_MODES:
                return payload_error("mode 必须是 %s 之一" % "/".join(PROBE_MODES))
            delay_ms = body.get("delays", {}).get(pid)
            if mode == "delay_echo" and delay_ms is None:
                delay_ms = DEFAULT_DELAY_MS
            supervisor.set_mode(pid, mode, delay_ms)
            changed.append({"id": pid, "mode": mode})
        return jsonify({"ok": True, "changed": changed})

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
