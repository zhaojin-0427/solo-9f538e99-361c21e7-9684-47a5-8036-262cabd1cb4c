# -*- coding: utf-8 -*-
"""探测端 UDP 套接字计量。

需求：两轮并发时探测端最多同时占用 8 个 UDP 套接字（每轮每探头 1 个），
网页显示实测峰值。计量点只统计巡检引擎（探测端）创建的 UDP 套接字，
探头子进程各自的数据面套接字不计入。
"""
import socket
import threading


class SocketGauge:
    def __init__(self):
        self._lock = threading.Lock()
        self._current = 0
        self.peak = 0

    def current(self):
        with self._lock:
            return self._current

    def get_peak(self):
        with self._lock:
            return self.peak

    def reset_peak(self):
        with self._lock:
            self.peak = self._current

    def create_udp(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        with self._lock:
            self._current += 1
            if self._current > self.peak:
                self.peak = self._current
        return s

    def close_udp(self, s):
        if s is None:
            return
        try:
            s.close()
        finally:
            with self._lock:
                if self._current > 0:
                    self._current -= 1


# 进程级单例：巡检引擎与 Flask 页面共用
GAUGE = SocketGauge()
