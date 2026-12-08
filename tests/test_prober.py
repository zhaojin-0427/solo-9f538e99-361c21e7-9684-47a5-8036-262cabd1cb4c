# -*- coding: utf-8 -*-
"""引擎单元测试（标准库 unittest，无第三方依赖）。

运行：python -m unittest -v tests.test_prober
会真实拉起 4 个探头子进程并对本机 UDP 端口收发。
"""
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                "..", "app"))

from config import (  # noqa: E402
    PROBE_MODE_CLOSED,
    PROBE_MODE_DELAY_ECHO,
    PROBE_MODE_ECHO,
    PROBE_MODE_SILENT,
    MODE_FIXED,
    MODE_LEGACY,
)
from prober import (  # noqa: E402
    STATUS_OK,
    STATUS_TIMEOUT,
    STATUS_UNREACHABLE,
    run_fixed_round,
    run_legacy_round,
)
from socket_gauge import SocketGauge  # noqa: E402
from supervisor import ProbeSupervisor  # noqa: E402


class EngineTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sup = ProbeSupervisor()
        cls.sup.start()
        time.sleep(1.0)  # 等四个探头 ready

    @classmethod
    def tearDownClass(cls):
        cls.sup.stop()

    def setUp(self):
        # 每例前回到全 echo
        for p in self.sup.snapshot():
            self.sup.set_mode(p["id"], PROBE_MODE_ECHO)
        time.sleep(0.2)

    def _st(self, summary, pid):
        return summary["results"][pid]["status"]

    def test_legacy_all_ok(self):
        r = run_legacy_round()
        self.assertEqual(r["engine"], MODE_LEGACY)
        for pid in ("probe-1", "probe-2", "probe-3", "probe-4"):
            self.assertEqual(self._st(r, pid), STATUS_OK)
        self.assertLessEqual(r["elapsed_ms"], 500)

    def test_legacy_false_positive_on_neighbour(self):
        """关 probe-3：旧模式把正常 probe-4 误报 unreachable。"""
        self.sup.set_mode("probe-3", PROBE_MODE_CLOSED)
        time.sleep(0.3)
        r = run_legacy_round()
        self.assertEqual(self._st(r, "probe-4"), STATUS_UNREACHABLE,
                         "共享套接字错误应错配到 probe-4")
        self.assertNotEqual(self._st(r, "probe-3"), STATUS_OK)
        blamed = [m.get("blamed") for m in r["stats"].get(
            "mismatched_packets", []) if m.get("syscall") == "sendto"]
        self.assertIn("probe-4", blamed)

    def test_fixed_correct_attribution(self):
        """同故障下修复模式：不可达只在 probe-3，probe-4 正常。"""
        self.sup.set_mode("probe-3", PROBE_MODE_CLOSED)
        time.sleep(0.3)
        r = run_fixed_round()
        self.assertEqual(r["engine"], MODE_FIXED)
        self.assertEqual(self._st(r, "probe-3"), STATUS_UNREACHABLE)
        self.assertEqual(self._st(r, "probe-4"), STATUS_OK)
        self.assertEqual(self._st(r, "probe-1"), STATUS_OK)
        self.assertEqual(r["stats"]["sockets_used"], 4)
        self.assertLessEqual(r["elapsed_ms"], 500)

    def test_fixed_silent_is_timeout_not_unreachable(self):
        self.sup.set_mode("probe-2", PROBE_MODE_SILENT)
        time.sleep(0.2)
        r = run_fixed_round()
        self.assertEqual(self._st(r, "probe-2"), STATUS_TIMEOUT)
        for pid in ("probe-1", "probe-3", "probe-4"):
            self.assertEqual(self._st(r, pid), STATUS_OK)

    def test_fixed_delay_inside_window_ok(self):
        self.sup.set_mode("probe-1", PROBE_MODE_DELAY_ECHO, delay_ms=150)
        time.sleep(0.2)
        r = run_fixed_round()
        self.assertEqual(self._st(r, "probe-1"), STATUS_OK)

    def test_fixed_late_echo_is_timeout_and_immutable(self):
        self.sup.set_mode("probe-1", PROBE_MODE_DELAY_ECHO, delay_ms=400)
        time.sleep(0.2)
        r = run_fixed_round()
        self.assertEqual(self._st(r, "probe-1"), STATUS_TIMEOUT)
        snapshot = str(r["results"])
        time.sleep(0.6)  # 等 400ms 迟到包到达
        self.assertEqual(str(r["results"]), snapshot, "迟到包不得改写结果")

    def test_gauge_releases_all_sockets(self):
        gauge = SocketGauge()
        run_fixed_round(gauge=gauge)
        self.assertEqual(gauge.current(), 0)
        self.assertEqual(gauge.get_peak(), 4)

    def test_mixed_fault_matrix(self):
        self.sup.set_mode("probe-1", PROBE_MODE_ECHO)
        self.sup.set_mode("probe-2", PROBE_MODE_DELAY_ECHO, delay_ms=150)
        self.sup.set_mode("probe-3", PROBE_MODE_SILENT)
        self.sup.set_mode("probe-4", PROBE_MODE_CLOSED)
        time.sleep(0.3)
        r = run_fixed_round()
        self.assertEqual(self._st(r, "probe-1"), STATUS_OK)
        self.assertEqual(self._st(r, "probe-2"), STATUS_OK)
        self.assertEqual(self._st(r, "probe-3"), STATUS_TIMEOUT)
        self.assertEqual(self._st(r, "probe-4"), STATUS_UNREACHABLE)
        self.assertLessEqual(r["elapsed_ms"], 500)


if __name__ == "__main__":
    unittest.main(verbosity=2)
