# -*- coding: utf-8 -*-
"""SwitchRegistry 状态机单测（不拉起探头子进程）。

运行：python -m unittest -v tests.test_switch_registry
"""
import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "..", "app"))

from switching import (  # noqa: E402
    STATE_CONFIRMED,
    STATE_CONFIRMING,
    STATE_FAILED,
    STATE_UNCONFIRMED,
    SwitchRegistry,
)


class SwitchRegistryTestCase(unittest.TestCase):
    def setUp(self):
        self.reg = SwitchRegistry(["probe-1", "probe-2"],
                                  default_delay_ms=150,
                                  confirm_timeout_s=0.3)

    def test_begin_tracks_version_and_latest(self):
        req = self.reg.begin("probe-1", "closed", 150)
        self.assertEqual(req.state, STATE_CONFIRMING)
        self.assertEqual(self.reg.version_of("probe-1"), 1)
        self.assertIs(self.reg.latest["probe-1"], req)
        # 另一探头版本不受影响
        self.assertEqual(self.reg.version_of("probe-2"), 0)

    def test_ack_matching_mode_and_delay_confirms_effective(self):
        req = self.reg.begin("probe-1", "delay_echo", 200)
        req.mark_sent()
        # 模拟探头回执（带相同 req_id 与 mode/delay）
        ack = {"event": "mode_ack", "id": "probe-1", "req_id": req.req_id,
               "ok": True, "mode": "delay_echo", "delay_ms": 200,
               "generation": 2}
        self.reg.on_ack(ack)
        self.assertTrue(req.event.wait(timeout=1))
        self.assertEqual(req.ack["mode"], "delay_echo")
        eff = self.reg.effective
        self.assertEqual(eff["probe-1"]["mode"], "delay_echo")
        self.assertEqual(eff["probe-1"]["delay_ms"], 200)
        self.assertEqual(eff["probe-1"]["req_id"], req.req_id)

    def test_ack_with_wrong_delay_still_updates_effective_but_call_mismatches(self):
        """回执延迟与请求不一致时，调用方按不匹配处理（由 supervisor 判定）。"""
        req = self.reg.begin("probe-1", "delay_echo", 200)
        req.mark_sent()
        self.reg.on_ack({"id": "probe-1", "req_id": req.req_id, "ok": True,
                         "mode": "delay_echo", "delay_ms": 999,
                         "generation": 1})
        self.assertTrue(req.event.wait(timeout=1))
        self.assertEqual(int(req.ack["delay_ms"]), 999)
        # effective 以探头实际回执为准（实际生效的就是 999）
        self.assertEqual(self.reg.effective_delay("probe-1"), 999)

    def test_timeout_marks_unconfirmed_and_late_ack_reconciles_effective(self):
        req = self.reg.begin("probe-1", "closed", 150)
        req.mark_sent()
        # 调用方等待超时
        self.assertFalse(req.event.wait(timeout=0.35))
        self.reg.cancel_wait(req)
        self.reg.finish_wait(req, STATE_UNCONFIRMED)
        self.assertEqual(req.state, STATE_UNCONFIRMED)
        self.assertEqual(self.reg.status_entry("probe-1")["switch_state"],
                         STATE_UNCONFIRMED)
        self.assertTrue(self.reg.status_entry("probe-1")["unconfirmed"])
        # 迟到回执到达：请求结论不改，但 effective 对账为 closed
        late = {"id": "probe-1", "req_id": req.req_id, "ok": True,
                 "mode": "closed", "delay_ms": 150, "generation": 1}
        self.reg.on_ack(late)
        self.assertIs(req.late_ack, late)
        self.assertEqual(self.reg.effective_mode("probe-1"), "closed")
        # 页面 status 的 mode 取自 effective -> 实际生效设置
        entry = self.reg.status_entry("probe-1")
        self.assertEqual(entry["mode"], "closed")
        self.assertEqual(entry["switch_state"], STATE_UNCONFIRMED)

    def test_ordered_acks_end_with_last_applied_mode(self):
        """closed 然后 echo 两条命令按序回执：effective 最终为 echo。"""
        r_closed = self.reg.begin("probe-2", "closed", 150)
        r_echo = self.reg.begin("probe-2", "echo", 150)
        self.reg.on_ack({"id": "probe-2", "req_id": r_closed.req_id,
                         "ok": True, "mode": "closed", "delay_ms": 150,
                         "generation": 1})
        self.assertEqual(self.reg.effective_mode("probe-2"), "closed")
        self.reg.on_ack({"id": "probe-2", "req_id": r_echo.req_id,
                         "ok": True, "mode": "echo", "delay_ms": 150,
                         "generation": 2})
        self.assertEqual(self.reg.effective_mode("probe-2"), "echo")

    def test_fail_probe_fails_waiting_requests(self):
        req = self.reg.begin("probe-1", "echo", 150)
        req.mark_sent()
        waiting = self.reg.fail_probe("probe-1", "stdout closed")
        self.assertIn(req, waiting)
        self.assertEqual(req.state, STATE_FAILED)
        self.assertTrue(req.event.is_set())

    def test_concurrent_begin_is_thread_safe(self):
        errors = []

        def worker(i):
            try:
                for _ in range(50):
                    r = self.reg.begin("probe-1", "echo", 150)
                    self.reg.finish_wait(r, STATE_CONFIRMED)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertFalse(errors)
        self.assertEqual(self.reg.version_of("probe-1"), 400)

    def test_control_snapshot_has_versions_and_state(self):
        self.reg.begin("probe-1", "silent", 150)
        snap = self.reg.control_snapshot()
        self.assertEqual(snap["probe-1"]["switch_state"], STATE_CONFIRMING)
        self.assertEqual(snap["probe-1"]["version"], 1)
        self.assertEqual(snap["probe-2"]["switch_state"], "idle")
        self.assertEqual(snap["probe-1"]["mode"], "echo")  # 尚未回执，仍是实际值


if __name__ == "__main__":
    unittest.main(verbosity=2)
