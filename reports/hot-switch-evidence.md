# 探头热切换确认 —— 修复与复测证据（2026-12-08）

## 1. 事故复现（修复前基线，工作树初始版本）

场景：`SIGSTOP` 暂停 probe-3 子进程（PID 取自 `GET /api/status`），
依次 `POST /api/probes/probe-3/mode {"mode":"closed"}`、`{"mode":"echo"}`。

修复前基线实测（一次性复现脚本，等价回归已固化为
`scripts/hot_switch_check.py` 的 B/B2 节，对修复后服务 77 项全过）：

```text
POST closed -> 2.5ms ok=True   # 探头被暂停，管道里的命令根本没被读取
POST echo  -> 2.1ms ok=True    # 接口提前回两次成功
events: 暂停期间 probe-3 无任何 mode 事件
SIGCONT 后只出现：mode closed gen=1
之后 2s 内再无 echo 回执；UDP 3903 无回包（实际停在 closed）
再发一条 silent 命令后，事件顺序变为：closed(gen1) -> echo(gen2) -> silent(gen3)
```

两个叠加根因：

1. **服务端“乐观成功”**：`ProbeSupervisor.set_mode` 把命令写进探头 stdin
   并 `flush` 后立即把 `self.modes[pid]` 改成目标模式并返回 `ok:true`，
   从不等待探头回执，也不核对 mode/delay。写管道在探头被 STOP 时仍成功
   （数据进入 64KB 管道缓冲），于是接口提前成功；`/api/status` 展示的是
   “最近请求期望值”而非“实际生效值”。
2. **探头控制行被用户态缓冲吞掉**：`probe.py` 在 `select([sys.stdin, ...])`
   后用 `sys.stdin.readline()` 读行。`sys.stdin` 是带 8KB 缓冲的
   `TextIOWrapper`，一次 `readline` 背后的 `os.read` 可能把多条命令全部
   读进用户态缓冲区；管道 fd 随即变空，之后 `select` 不再报告 stdin 可读，
   被预读的第二条命令（echo）卡在 TextIO 缓冲里，直到下一条 stdin 写入
   才被带出 —— 即“探头恢复后第二次切换迟迟不生效”。

## 2. 修复内容

| 文件 | 改动 |
|---|---|
| `app/switching.py`（新增） | `SwitchRequest` 生命周期状态机（confirming/confirmed/unconfirmed/failed）+ `SwitchRegistry`：每条切换唯一 `req_id`；按回执 `req_id` 匹配且 **mode 与 delay_ms 完全一致**才确认；每探头维护 `effective`（最后成功回执确认的实际设置）、`version`（受理次数，供轮次检测“本轮改过设置”）、最近请求历史；迟到回执只对账 `effective`/`late_ack`，不回改已下结论的请求；`ProbeBusy`/`ProbeUnavailable`。 |
| `app/probe.py` | stdin 改为原始 fd `os.read(0, 65536)` + 自行按 `\n` 分帧（一次读多行全部处理），消除 TextIO 预读吞行；`set_mode` 应用后回 `mode_ack`（带 `req_id/mode/delay_ms/generation/ok`，bind 失败回 `ok:false`）。 |
| `app/supervisor.py` | 每探头一把切换调用锁：默认 `conflict="wait"` 后来请求排队依次确认；`conflict="busy"` 抢锁失败即抛 `ProbeBusy`（命令不发出）。`set_mode` 写命令后等待匹配回执，**发出满 1.5s 无结论返回 `state=unconfirmed`**；stdout 读取线程把 `mode_ack` 喂给注册表并给事件打接收时间 `_recv_ts`；启动等待四个 ready；探头退出时失败在途请求。快照 `/api/status` 只读注册表，不持切换锁。 |
| `app/app.py` | 同一模式接口（沿用，未新增强制端点）返回结构化确认结果；成功 `ok:true,confirmed:true,state:"confirmed"`；1.5s 无结论 HTTP 200 + `ok:false,state:"unconfirmed"`；busy 返回 **409 `code=probe_busy`**；探头退出 503。`/api/status` 每探头新增 `mode/delay_ms`（实际生效）、`requested_mode/delay_ms`、`switch_state/pending/unconfirmed/switch{...}`，顶层新增 `switch_pending`、`switch_unconfirmed`、`switch_confirm_timeout_ms`。批量接口逐项返回 state/confirmed。 |
| `app/round_manager.py` | 轮次发起时快照每探头实际模式 + 切换版本 + 切换状态；跑完引擎后计算 `uncertain_probes`（发起时 confirming/unconfirmed，或本轮版本增长=本轮改过设置）；结果项打 `mode_uncertain`；分析对这些探头给 `uncertain_exempt` 并**跳过 false_positive/归属判定**，实测结论与四台结果照常保留。 |
| `app/templates/index.html` | 探头卡显示实际生效徽章 + 切换状态行（确认中/已确认/未确认/失败、req 短号、age、超时、迟到对账）；确认中禁用下拉并显示请求值；轮次单元格加“模式不确定·免判”标签，分析区显示豁免说明；新增“探头控制事件”面板对照命令/回执；700ms 轮询。 |
| `config.py` | 新增 `SWITCH_CONFIRM_TIMEOUT_S=1.5`、历史长度、控制读块、ready 超时。 |
| `scripts/hot_switch_check.py`（新增） | 77 项端到端复测（标准库），覆盖 A 常规确认矩阵+数据面、B 暂停/busy/排队/1.5s 未确认/迟到对账/恢复回切/PID 不变、C 修复模式不确定性与 500ms 可查、D 收尾。 |
| `scripts/control_strace_demo.py`（新增） | 单探头控制会话演示，可在 strace 下核对控制读写与 SIGSTOP/CONT 窗口。 |
| `tests/test_switch_registry.py`（新增） | 8 个状态机单测（匹配、延迟不一致、超时+迟到对账、有序回执、探头失败、并发、快照）。 |
| `Dockerfile` | 增加 `COPY scripts ./scripts`，使 README 记载的容器内 strace/复测脚本经 `docker compose exec` 可用。 |

## 3. 实测结果（最终代码，2026-12-08 23:14，本机 Python 3.11 + Flask 3.1.3 直跑）

| 验证 | 命令 | 结果 | 日志 |
|---|---|---|---|
| 热切换端到端 | `python3 -I scripts/hot_switch_check.py` | **77/77 通过** | `reports/hot-switch-final-20261208-231430.log` |
| 既有端到端回归 | `python3 -I scripts/smoke.py` | **37/37 通过** | `reports/smoke-final-hotswitch-20261208-231430.log` |
| 全部单测 | `python3 -m unittest discover -s tests` | **16/16 通过**（引擎 8 + 状态机 8） | 终端输出 |
| 控制通道 strace | 本地解压 strace 6.1（deb，无 root）跟踪 `control_strace_demo.py` | 见下 | `reports/strace-control-230905.log` + `.transcript.txt` |
| Compose 配置 | `yaml.safe_load(docker-compose.yml)` | YAML 合法，服务/端口/cap 正确 | — |

关键时序（取自最终热切换日志）：

- 常规切换确认耗时接口侧 ~0ms（本机回环回执毫秒级），四次模式的
  接口回包 req_id 与 `/api/events` 的 `mode_ack` 一一匹配，UDP 数据面
  分别实测 echo / echo(200ms) / timeout / unreachable。
- 暂停 probe-4：closed 请求在 ~1.5s 精确判未确认
  （回包 `elapsed_ms=1500`，断言窗口 1450–1900）；期间 busy 请求
  **3ms 返回 409 probe_busy**；probe-1 silent→echo 照常确认；
  8 次 status + rounds 查询全部 200；主 PID 437 与四个探头 PID 全程不变。
- SIGCONT 后迟到 closed 回执把 `status.mode` 对账为 `closed`
  （请求结论保持 unconfirmed、`switch.late_ack=true`），connected UDP
  实测 ECONNREFUSED；随后 echo 回切 confirmed 且数据面恢复。
- 暂停 probe-3 的 closed 先受理、echo 默认排队：恢复后 closed 430ms
  confirmed、echo 405ms confirmed；事件顺序 closed(req cdfa9841) 先于
  echo(req 6546bf90)；最终实际生效 echo，UDP 3903 回显 —— 旧缺陷场景消除。
- 修复模式 C1（probe-2 暂停且切换待确认时发起轮次）：
  **发起后 316ms 四台结果可查**（轮次耗时 304.4ms，budget_ok），
  probe-2 实测 timeout、其余 ok；`uncertain_probes.probe-2=
  ["switch_pending_at_start"]`，结果带 `mode_uncertain`，分析为
  `uncertain_exempt`，无 probe-2 的 false_positive。
- C2（轮次中 probe-3 受理 closed，版本增长）：查询耗时 266ms、轮次
  251.4ms；标记 `changed_during_round` 并豁免。
- 既有 smoke 37 项全过，含 legacy 误报复现、fixed 正确归属、双轮峰值 8、
  迟到包不可变、混合矩阵、回退 PID 不变。

## 4. strace 控制读写证据（`reports/strace-control-230905.log` 摘录）

驱动 PID 767，探头 PID 768（`strace -f`）：

```text
767 write(4<pipe:[45357719]>, "{\"cmd\":\"set_mode\",\"req_id\":\"ctl-closed-1\",...\"closed\"...}\n", 81) = 81
768 read(0, "{\"cmd\":\"set_mode\",\"req_id\":\"ctl-closed-1\",...}\n", 65536) = 81   # 原始 fd 分帧
768 write(1<pipe:[45357720]>, "{\"event\":\"mode_ack\",\"req_id\":\"ctl-closed-1\",\"ok\":true,\"mode\":\"closed\",\"delay_ms\":150,\"generation\":1}\n", 131) = 131
767 read(..., "{\"event\":\"mode_ack\",...}\n", 8192) = 131
767 kill(768, SIGSTOP) = 0
768 --- SIGSTOP ... --- stopped by SIGSTOP
767 write(4<pipe:...>, "{...\"req_id\":\"ctl-silent-3\",\"mode\":\"silent\"...}\n", 81) = 81   # 暂停期间写入成功
767 kill(768, SIGCONT) = 0
768 --- SIGCONT ---
768 read(0, "{...\"req_id\":\"ctl-silent-3\"...}\n", 65536) = 81   # 恢复后才读
768 write(1, "{\"event\":\"mode_ack\",...\"req_id\":\"ctl-silent-3\",\"mode\":\"silent\",\"generation\":3}\n", 131) = 131
```

对照旧缺陷：旧探头对 `sys.stdin`（TextIOWrapper）做 select+readline，
多条命令可被一次底层 read 预读到用户态缓冲而使第二条永久卡在缓冲；
新实现直接在 fd 0 上 `os.read(65536)` 并循环切行，日志中每次 `read(0)`
都是我们自己的分帧读取，且暂停/恢复窗口与命令处理一一对应。

## 5. 待补项 / 已知边界

1. 本沙箱**无 docker 二进制与 daemon**（`/var/run/docker.sock` 不存在），
   未能实跑 `docker compose up --build`；已校验 compose YAML、Dockerfile
   （python:3.11-slim + flask 3.1.3，与本机 Python 3.11.2 同系），并按
   容器 CMD 等价地用 `python -m app.app` 完成全部实测。在有 Docker 的
   环境执行 `docker compose up --build` 后，可在容器内跑：
   `docker compose exec inspection python -I scripts/hot_switch_check.py`
   （脚本访问 `127.0.0.1:8080`；容器内探头 PID 与脚本同 PID namespace，
   SIGSTOP/CONT 可用）。
2. 热切换的“生效确认”以探头进程在应用状态后发出的、req 匹配的
   mode_ack 为准（控制面权威回执）；数据面行为由 `hot_switch_check` 的
   UDP 实测与既有引擎测试兜底，未在每次切换接口内同步做 UDP 探活
   （避免给切换接口引入最长 400ms+ 的数据面等待）。
3. busy/wait 策略默认 wait（排队）；需要严格“在途即拒绝”的调用方传
   `{"conflict":"busy"}`（或 `"on_conflict":"busy"` / `"busy":true`），
   收到 409 `probe_busy` 即该次切换未发出。
4. 其余既有边界不变：仅 IPv4 回环；Flask 内置服务器仅供演练；轮次记录
   内存保留最近 20 轮；无认证/CSRF。
