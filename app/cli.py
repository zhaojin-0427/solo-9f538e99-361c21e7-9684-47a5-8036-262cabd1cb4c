# -*- coding: utf-8 -*-
"""巡检引擎 CLI —— 专供 strace 核对。

用法：
  python -m app.cli legacy
  python -m app.cli fixed

说明：本进程 *只* 承担探测端，探头由 compose 的独立子进程/容器提供。
strace 输出里能直接看到：
  legacy: 单个 fd 上对 4 个端口连续 sendto，随后 recvfrom 抛 ECONNREFUSED；
  fixed : 4 个 fd 各 connect 一个探头，ECONNREFUSED 只出现在关闭端口对应 fd。
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import PROBES
from prober import run_fixed_round, run_legacy_round


def main():
    engine = sys.argv[1] if len(sys.argv) > 1 else "fixed"
    if engine == "legacy":
        summary = run_legacy_round()
    elif engine == "fixed":
        summary = run_fixed_round()
    else:
        print("usage: python -m app.cli [legacy|fixed]", file=sys.stderr)
        sys.exit(2)
    summary["probes"] = PROBES
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
