# UDP 探头巡检演练台（误报复现 / 修复 / 回退）

关掉一台探头的 UDP 端口，值班页却把**另一台正常探头**报成不可达 —— 本项目用
4 个本地 IPv4 UDP 探头 + Flask 演练页完整复现该事故、定位根因、验证修复与回退。

## 1. 架构

```
浏览器 (templates/index.html)
   │  HTTP/JSON
Flask 主进程 app/app.py（PID 在模式切换/回退/探头暂停恢复全程不变）
   ├── round_manager.py   轮次编排：模式快照、并发槽（≤2 轮）、结果留存、模式不确定豁免
   ├── prober.py          巡检引擎：legacy（缺陷）/ fixed（修复）
   ├── switching.py       探头热切换确认状态机：req_id 回执匹配、1.5s 未确认、effective 对账
   ├── socket_gauge.py    探测端 UDP 套接字计量（实测当前值/峰值，上限 8）
   └── supervisor.py      4 个探头子进程监管（stdin JSON 控制 + mode_ack 确认、per-probe 锁）
          ├── probe.py  probe-1  127.0.0.1:3901（raw fd 按行分帧，回 mode_ack）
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
python -m unittest -v tests.test_switch_registry # 8 个热切换状态机单测
python -I scripts/smoke.py                       # 37 项端到端演练
python -I scripts/hot_switch_check.py            # 77 项热切换确认复测（含 SIGSTOP 暂停/恢复）
python -I scripts/control_strace_demo.py          # 控制通道演示（可再套 strace）
LOCAL_STRACE=/path/to/strace bash scripts/run_strace.sh legacy
```

热切换复测会自行用 `/api/status` 里的探头 PID 发 `SIGSTOP/SIGCONT`，
因此请在与服务同一 PID namespace 的机器/容器内运行（本机直跑或
`docker compose exec inspection ...`）。

## 5. 页面操作与 API

页面：探头模式下拉切换、延迟毫秒可填、启用修复/回退、单轮/双轮交错巡检、
PID 与套接字实测峰值实时展示、每轮按探头给结论并标注误报分析。

| API | 说明 |
|---|---|
| `GET /api/status` | PID、引擎模式、套接字峰值/当前值、四探头状态；每探头含**实际已确认** `mode/delay_ms`、`requested_mode/delay_ms`、`switch_state`（idle/confirming/confirmed/unconfirmed/failed）与 `switch` 明细（req_id、age、elapsed、late_ack）；顶层另有 `switch_pending`、`switch_unconfirmed`、`switch_confirm_timeout_ms=1500` |
| `POST /api/probes/<id>/mode` `{mode, delay_ms?, conflict?}` | 切换单个探头；**等探头 `mode_ack` 且回执 mode+delay 与本次请求完全一致才回 `ok:true,confirmed:true,state:"confirmed"`**；发出满 1.5s 无结论回 `HTTP 200 {ok:false,state:"unconfirmed",code:"switch_unconfirmed"}`（页面显示“未确认”）；`conflict:"busy"` 且该探头已有切换在途时回 **409 `code:"probe_busy"` 并拒绝（命令不发出）**；默认 `conflict:"wait"`，同探头后来的请求排队依次确认 |
| `POST /api/probes/mode` `{modes, delays?, conflict?}` | 批量切换，逐项返回 `changed[].state/confirmed` 与 `switches[]` |
| `GET /api/events` | 探头子进程最近事件（`ready` / `mode_ack`（含 req_id、mode、delay_ms、generation）/ `bind_error`；监管器追加接收时间 `_recv_ts`） |
| `POST /api/mode/fix` / `POST /api/mode/rollback` | 启用修复 / 回退旧模式 |
| `POST /api/rounds` / `POST /api/rounds/two` | 单轮 / 两轮交错巡检 |
| `GET /api/rounds[/<id>]` | 轮次列表 / 详情（结果不可变；含 `uncertain_probes` 与结果项 `mode_uncertain`） |
| `POST /api/peak/reset` | 清零套接字峰值 |

## 6. 模式切换语义

- 引擎模式在每轮**发起时快照**；切换/回退只影响之后发起的轮次，在途轮次
  沿用原引擎（已用在途切换测试验证）。
- 切换只改内存变量，**主服务不重启、PID 不变**，`/api/status` 等持续查询成功。
- 双轮共享 `Barrier(2)`：两轮各建好 4 个套接字后同步发包，保证 4+4 同时
  存活，实测峰值稳定为 8，结束后 current 回到 0。

### 6.1 探头热切换确认（本轮修复）

旧实现把切换命令写入探头 stdin 后立即回成功并乐观更新状态：探头被
`SIGSTOP` 暂停时命令只停在管道里，接口却提前回两次成功；且探头用
`select(sys.stdin)+readline()` 读控制行，`TextIOWrapper` 的用户态预读会
把多条命令吞进缓冲，恢复后第二条切换迟迟不生效（详见
`reports/hot-switch-evidence.md` 与 `reports/strace-control-230905.log`）。

修复后的确认协议：

1. 服务端为每次切换生成 `req_id`，命令为
   `{"cmd":"set_mode","req_id":...,"mode":...,"delay_ms":...}`；
   探头在**状态实际应用之后**（closed 已 close、其它模式已 bind/更新）回
   `{"event":"mode_ack","req_id":...,"ok":true,"mode":...,"delay_ms":...,"generation":N}`。
2. 监管器按 `req_id` 匹配，并要求回执的 `mode` 与 `delay_ms` 都等于本次
   请求，才把请求置 `confirmed` 并让接口回成功；否则不回成功。
3. 命令发出满 **1.5s** 仍无匹配结论 -> 请求置 `unconfirmed`，接口回
   `ok:false/state:"unconfirmed"`，页面探头卡显示“⚠ 未确认”。命令仍在
   探头管道中；恢复后迟到的 `mode_ack` 照常更新每探头 `effective`
   （页面 `mode/delay_ms` 永远取最后已确认/对账的实际设置），但不回改
   已下结论的请求（记录 `late_ack`）——旧回执迟到不会把页面翻回旧设置。
4. 同一探头的切换按 per-probe 锁串行：默认 `wait`，后来的请求排队并
   各自等待自己的回执；传 `conflict:"busy"` 时在途即 **409 报忙并拒绝
   （命令不发出）**。不同探头各有独立锁，一台等待不影响其它探头切换，
   也不阻塞 `/api/status`、`/api/rounds` 查询。
5. 探头控制通道改为在原始 fd 0 上 `os.read(65536)` 并自行按 `\n` 分帧，
   一次读到多行也全部处理，杜绝 TextIO 预读吞行。

### 6.2 巡检中的模式不确定与误报豁免

修复模式（fixed）发起轮次时，管理端快照每探头的**实际已确认模式**、切换
版本号与切换状态。轮次结束后，若某探头满足任一条件：

- 发起时已有 `confirming`（已受理待确认）或 `unconfirmed` 的切换；
- 本轮运行期间该探头又受理了新切换（切换版本增长，即“本轮改过设置”）；

则该探头仍照常给出实测结论（ok/unreachable/timeout 都保留），轮次记录
标记 `uncertain_probes`、结果项打 `mode_uncertain`，分析中给
`uncertain_exempt` 说明并**本轮免判该探头的误报/归属**，避免用过时快照
下结论。四台结果的可查时延仍受 500ms 硬预算约束（复测 266–316ms）。

## 7. 实测结果摘要（本仓库 `reports/` 留有原始日志）

- 旧模式事故布局（关 probe-3）：10/10 把 probe-4 误报 `unreachable`，
  probe-3 仅 `timeout`；误报分析正确标注 false_positive。
- 修复模式同布局 10/10：probe-3=`unreachable`、其余 `ok`，正常轮亚毫秒。
- 迟到包（400ms）：上一轮判 `timeout` 且结果不可变；下一轮不受旧包影响。
- 混合矩阵（echo/delay150/silent/closed）：ok/ok/timeout/unreachable 全对。
- 双轮交错 ×3：实测峰值均为 8（上限 8），两轮均 ≤500ms，结束后套接字清零。
- 回退后新轮次恢复 legacy 行为并再次复现误报；全程 PID 不变、查询不中断。
- 引擎端到端 `scripts/smoke.py`：**37/37 通过**
  （最新日志 `reports/smoke-final-hotswitch-20261208-231430.log`）。
- 引擎单测 8/8 + 热切换状态机单测 8/8：**16/16 通过**
  （`python -m unittest discover -s tests`）。
- 热切换确认复测 `scripts/hot_switch_check.py`：**77/77 通过**
  （`reports/hot-switch-final-20261208-231430.log`），覆盖：
  常规四模式“接口回包↔req_id 回执↔status 实际值↔UDP 数据面”四方对账；
  SIGSTOP 暂停后 closed 不提前成功、busy 3ms 返回 409、等待期其它探头
  切换与查询正常、1.500s 精确判未确认、SIGCONT 后迟到回执对账为 closed、
  回切 echo 确认生效；closed→echo 排队场景恢复后按序双确认且第二次切换
  不再被吞；fixed 轮 C1 待确认（316ms 可查）/C2 本轮改设置（266ms）均
  照常实测、标记模式不确定并豁免误报；主服务与四探头 PID 全程不变。
- 控制通道 strace 证据：`reports/strace-control-230905.log`
  （+ `.transcript.txt`）可见探头 `read(0,...,65536)` 原始分帧、
  `write(1,...mode_ack...req_id...)`，以及 SIGSTOP 期间命令写入但探头
  不读、SIGCONT 后立即 read+ack 的完整窗口。修复阶段说明见
  `reports/hot-switch-evidence.md`。

## 8. 待补项 / 已知边界

1. 本沙箱无 Docker 二进制与守护进程（无 `/var/run/docker.sock`），
   Compose 文件已通过 YAML 解析与字段核对、Dockerfile 已随脚本目录更新，
   但未实跑 `docker compose up --build`；全部功能已用与镜像同系的
   Python 3.11 + Flask 3.1.3 按容器 CMD 等价直跑验证。有 Docker 环境时
   执行 `docker compose up --build`，并可
   `docker compose exec inspection python -I scripts/hot_switch_check.py`
   在容器内复测（脚本通过容器内 127.0.0.1:8080 与同 namespace 探头 PID
   发信号）。
2. 热切换生效确认以探头应用状态后回的 req 匹配 `mode_ack` 为权威控制面
   回执；未在切换接口内同步做 UDP 数据面探活（避免把最长 400ms 的延迟
   回显等引入切换路径），数据面由 77 项复测与引擎单测兜底。
3. 冲突策略默认 `wait`（排队）；需要“在途即拒绝”的调用方显式传
   `{"conflict":"busy"}`（亦接受 `on_conflict`/`busy:true`），以 409
   `probe_busy` 为拒绝信号。
4. 仅覆盖 IPv4 回环；跨主机 UDP 的 ICMP 投递受防火墙/限速影响，行为可能不同。
5. Flask 用内置开发服务器（演练用途）；生产应换 gunicorn/waitress 并加鉴权。
6. 轮次记录保留最近 20 轮于内存，未持久化；重启后历史清空。
7. 未做认证/CSRF 防护，端口仅建议在本机或隔离网络暴露。
