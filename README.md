# UDP 探头巡检演练台（误报复现 / 修复 / 回退）

关掉一台探头的 UDP 端口，值班页却把**另一台正常探头**报成不可达 —— 本项目用
4 个本地 IPv4 UDP 探头 + Flask 演练页完整复现该事故、定位根因、验证修复与回退。

## 1. 架构

```
浏览器 (templates/index.html)
   │  HTTP/JSON
Flask 主进程 app/app.py（PID 在模式切换/回退全程不变）
   ├── round_manager.py   轮次编排：模式快照、并发槽（≤2 轮）、结果留存
   ├── prober.py          巡检引擎：legacy（缺陷）/ fixed（修复）
   ├── socket_gauge.py    探测端 UDP 套接字计量（实测当前值/峰值，上限 8）
   └── supervisor.py      4 个探头子进程监管（stdin JSON 控制）
          ├── probe.py  probe-1  127.0.0.1:3901
          ├── probe.py  probe-2  127.0.0.1:3902
          ├── probe.py  probe-3  127.0.0.1:3903
          └── probe.py  probe-4  127.0.0.1:3904
```

探头四种模式：`echo`（立即回显）、`delay_echo`（延迟回显，默认 150ms，
可改 400ms 制造迟到包）、`silent`（收包不回）、`closed`（关闭端口）。

## 2. 判定规则（硬约束，见 `app/config.py`）

| 条件 | 结论 |
|---|---|
| 发包后 **300ms 内**收到同 `round_id`+同序号回包 | `ok` |
| 套接字收到本探头的 ICMP 错误（ECONNREFUSED） | `unreachable`，**只记在引发错误的探头上** |
| 300ms 到期既无对应回包也无对应错误 | `timeout` |
| 整轮从发起到查齐四台 | **≤500ms** 硬预算 |
| 迟到回包（>300ms） | 丢弃，不改写上一轮结果，也不计入下一轮 |
| 两轮并发 | 探测端最多 **8 个** UDP 套接字，页面显示实测峰值 |

## 3. 误报根因（strace 已核对）

旧模式四台探头**共用一个未 connect 的 UDP 套接字**，并开启 `IP_RECVERR`
接收异步 ICMP 错误，但不读 `MSG_ERRQUEUE`、不核对错误的原始目的地址：

```text
sendto(fd3, ..., sin_port=htons(3903), ...) = 15            # 关端口的 probe-3：返回成功
sendto(fd3, ..., sin_port=htons(3904), ...) = -1 ECONNREFUSED  # probe-4 却报错！
```

内核把 probe-3 的 ICMP port-unreachable 挂在共享套接字的错误队列，下一次
对 probe-4 的 `sendto` 直接抛 ECONNREFUSED；错误的真实原始目的（3903）只
存在于错误队列（实测 `recvmsg(MSG_ERRQUEUE)` 返回 original dst=3903）。
旧代码把异常记在“当前操作的 probe-4”头上 → 正常探头被误报，真正关端口的
probe-3 反而只超时。本环境实测 **10/10 稳定复现**。

修复：每台探头一个独立、已 `connect` 的 UDP 套接字，ICMP 错误天然按套接字
隔离，strace 可见错误只出现在 `connect→3903` 的那个 fd 上：

```text
connect(fd5, ..., htons(3903), ...) = 0
recvfrom(fd5<...->127.0.0.1:3903>, ...) = -1 ECONNREFUSED   # 归属正确
```

## 4. 启动方式

### Docker Compose（推荐，镜像内含 strace）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

容器内核对 strace：

```bash
docker compose exec inspection bash scripts/run_strace.sh legacy
docker compose exec inspection bash scripts/run_strace.sh fixed
```

### 本地直接运行（无需 Docker）

```bash
pip install -r requirements.txt
python -m app.app                      # http://localhost:8080
python -m unittest -v tests.test_prober          # 8 个引擎单测
python -I scripts/smoke.py                       # 37 项端到端演练
LOCAL_STRACE=/path/to/strace bash scripts/run_strace.sh legacy
```

## 5. 页面操作与 API

页面：探头模式下拉切换、延迟毫秒可填、启用修复/回退、单轮/双轮交错巡检、
PID 与套接字实测峰值实时展示、每轮按探头给结论并标注误报分析。

| API | 说明 |
|---|---|
| `GET /api/status` | PID、引擎模式、套接字峰值/当前值、四探头状态 |
| `POST /api/probes/<id>/mode` `{mode, delay_ms?}` | 切换单个探头 |
| `POST /api/probes/mode` `{modes, delays?}` | 批量切换 |
| `POST /api/mode/fix` / `POST /api/mode/rollback` | 启用修复 / 回退旧模式 |
| `POST /api/rounds` / `POST /api/rounds/two` | 单轮 / 两轮交错巡检 |
| `GET /api/rounds[/<id>]` | 轮次列表 / 详情（结果不可变） |
| `POST /api/peak/reset` | 清零套接字峰值 |

## 6. 模式切换语义

- 引擎模式在每轮**发起时快照**；切换/回退只影响之后发起的轮次，在途轮次
  沿用原引擎（已用在途切换测试验证）。
- 切换只改内存变量，**主服务不重启、PID 不变**，`/api/status` 等持续查询成功。
- 双轮共享 `Barrier(2)`：两轮各建好 4 个套接字后同步发包，保证 4+4 同时
  存活，实测峰值稳定为 8，结束后 current 回到 0。

## 7. 实测结果摘要（本仓库 `reports/` 留有原始日志）

- 旧模式事故布局（关 probe-3）：10/10 把 probe-4 误报 `unreachable`，
  probe-3 仅 `timeout`；误报分析正确标注 false_positive。
- 修复模式同布局 10/10：probe-3=`unreachable`、其余 `ok`，正常轮亚毫秒。
- 迟到包（400ms）：上一轮判 `timeout` 且结果不可变；下一轮不受旧包影响。
- 混合矩阵（echo/delay150/silent/closed）：ok/ok/timeout/unreachable 全对。
- 双轮交错 ×3：实测峰值均为 8（上限 8），两轮均 ≤500ms，结束后套接字清零。
- 回退后新轮次恢复 legacy 行为并再次复现误报；全程 PID 不变、查询不中断。
- 端到端 37/37 通过；引擎单测 8/8 通过。

## 8. 待补项 / 已知边界

1. 本沙箱无 Docker 守护进程，Compose 文件经语法校验但未实跑；本地进程已完整验证。
2. 仅覆盖 IPv4 回环；跨主机 UDP 的 ICMP 投递受防火墙/限速影响，行为可能不同。
3. Flask 用内置开发服务器（演练用途）；生产应换 gunicorn/waitress 并加鉴权。
4. 轮次记录保留最近 20 轮于内存，未持久化；重启后历史清空。
5. 未做认证/CSRF 防护，端口仅建议在本机或隔离网络暴露。
