# -*- coding: utf-8 -*-
"""全局配置与常量。

所有组件（Flask、探头子进程、巡检引擎、CLI）共用本文件，
避免端口、超时等常量在多处漂移。
"""
import os

# ---- 4 个本地 IPv4 UDP 探头（127.0.0.1，仅本机回环） ----
PROBES = [
    {"id": "probe-1", "host": "127.0.0.1", "port": 3901},
    {"id": "probe-2", "host": "127.0.0.1", "port": 3902},
    {"id": "probe-3", "host": "127.0.0.1", "port": 3903},
    {"id": "probe-4", "host": "127.0.0.1", "port": 3904},
]
PROBE_IDS = [p["id"] for p in PROBES]
PROBE_BY_ID = {p["id"]: p for p in PROBES}

# 探头支持的工作模式
PROBE_MODE_ECHO = "echo"                 # 立即回显
PROBE_MODE_DELAY_ECHO = "delay_echo"     # 延迟回显（300ms 内可收到 -> 正常）
PROBE_MODE_SILENT = "silent"             # 收包不回 -> 超时
PROBE_MODE_CLOSED = "closed"             # 关闭 UDP 端口 -> 不可达
PROBE_MODES = [
    PROBE_MODE_ECHO,
    PROBE_MODE_DELAY_ECHO,
    PROBE_MODE_SILENT,
    PROBE_MODE_CLOSED,
]
# 延迟回显的等待毫秒数（< 300ms，仍判定正常）
DEFAULT_DELAY_MS = 150
# 用于制造“迟到回包”场景的延迟（> 300ms，上一轮已判定超时，且不得计入下一轮）
LATE_DELAY_MS = 400

# ---- 巡检判定参数（需求硬约束） ----
ECHO_WINDOW_MS = 300          # 发包后 300ms 内收到同序号回包 -> 正常
ROUND_BUDGET_MS = 500         # 每轮从发起到查齐四台结果最多 500ms
# 旧模式在每个 sendto 之间留出的窗口，让内核异步 ICMP 错误落到共享套接字上
LEGACY_SEND_GAP_MS = 50
# Linux IP_RECVERR（Python socket 模块未导出该常量，值固定为 11）。
# 旧模式用它在共享未连接套接字上接收异步 ICMP 错误，但旧代码不读错误队列、
# 不核对错误的原始目的地址，直接把错误算给“当前操作的探头”——误报根因。
IP_RECVERR = 11
# select 轮询粒度
POLL_INTERVAL_S = 0.005

# ---- 模式（旧模式 / 修复模式） ----
MODE_LEGACY = "legacy"
MODE_FIXED = "fixed"

# ---- 并发约束 ----
MAX_CONCURRENT_ROUNDS = 2     # 两轮并发
# 每轮每探头一个 UDP 套接字 => 两轮并发探测端最多 2*4 = 8 个
SOCKET_CAP = len(PROBES) * MAX_CONCURRENT_ROUNDS

# ---- 探头热切换确认（需求硬约束） ----
# 单次切换请求从命令“发出”到收到探头 mode_ack 的最长无结论时间：
# 满 1.5s 仍无匹配回执 -> 该请求标记 unconfirmed，页面显示“未确认”。
SWITCH_CONFIRM_TIMEOUT_S = 1.5
# 每个探头保留的最近切换请求条数（供 /api/status 与排查对账）
SWITCH_HISTORY_PER_PROBE = 12
# 探头控制通道单次 os.read 字节数（按行自行分帧，避免 TextIO 预读吞行）
CONTROL_READ_CHUNK = 65536
# 启动时等待四个探头 ready 事件的最长时间
PROBE_READY_TIMEOUT_S = 5.0

# ---- Flask ----
FLASK_HOST = os.environ.get("FLASK_HOST", "0.0.0.0")
FLASK_PORT = int(os.environ.get("FLASK_PORT", "8080"))

# 探头子进程 IPC 行缓冲
IPC_MAX_BYTES = 65536
