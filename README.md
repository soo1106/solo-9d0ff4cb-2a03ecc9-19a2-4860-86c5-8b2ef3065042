# 光电检具信号触发 · 排查 API

当光电检具**暂停接收**时，触发程序每一次 `sigqueue/kill` 都返回成功，
但恢复接收后却可能少拍。本仓库提供一套可复现、可对账的排查服务：

- **排查 API**（Python 标准库实现，零第三方依赖）：按「轮次」选择
  **普通信号 / 实时信号**，暂停期间可分多批发送最多 **32 个不重复编号**
  触发；查询按批列出每次发送成败，并按**实收顺序**列出收到的编号；
  恢复后只有在**确认本轮排空**时，才把「发送成功却未收到」的编号判为
  **合并**；也支持让检具样例**在排空前退出**，此时未收到的已发编号
  一律保留**待核**，下一轮仍可继续试跑。
- **Linux ELF 检具样例**（C 源码 + 已编译 x86-64 ELF）：
  `gauge_sample/gauge_receiver` 模拟检具接收端（JSONL 事件协议），
  `gauge_sample/trigger_send` 是配套的触发程序 ELF。
- **Docker Compose** 一键启动排查服务（镜像内多阶段构建 ELF）。

规定剧本（暂停期间先发 `11、12`，再发 `21、22`，四次均发送成功）在
本机 Linux 6.8 / x86_64 上的实测结果：

| 轮次模式 | 信号 | 四次发送返回 | 恢复后排空实收顺序 | 对账结论 |
|---|---|---|---|---|
| `normal` 普通信号 | `SIGUSR1` = 10 | 4 × `rc=0` 全部成功 | **`[11]`** | `11` 已实收；`12,21,22` 排空确认后判 **合并** |
| `realtime` 实时信号 | `SIGRTMIN` = 34 | 4 × `rc=0` 全部成功 | **`[11,12,21,22]`** | 四个编号全部 **已实收**，无合并 |
| `normal` + 排空前退出 | `SIGUSR1` = 10 | 4 × `rc=0` 全部成功 | `[11]` 后样例崩溃退出 | `11` 已实收；`12,21,22` 保留 **待核**（不判合并） |

---

## 1. 根因：标准信号不排队，实时信号排队

这正是「触发程序每次都报发送成功，恢复后却少拍」的内核层原因：

- `sigqueue(2)` / `kill(2)` 返回 `0` 只表示**内核接受了信号**
  （目标进程存在、权限允许），**不保证每个编号实例都被投递**。
- **普通信号（标准信号，如 `SIGUSR1`）不排队**：接收端阻塞该信号期间，
  同一信号的多个实例被内核**合并**为一个待决实例；即使发送时用
  `sigqueue` 携带了不同 `sival_int`，也只保留**第一个**待决实例的
  `siginfo`（本剧本即编号 `11`）。后续三次发送的系统调用依旧成功。
- **实时信号（`SIGRTMIN` ～ `SIGRTMAX`）逐条排队**：每个 `sigqueue`
  实例及其 payload 都按发送顺序投递，因此 `11,12,21,22` 全部按序实收。

上述行为已用仓库内 ELF 与独立实验在本机实证（实验程序与结论见
`gauge_sample/` 源码注释与第 6 节）。注意 Docker 容器与宿主机共用
内核，因此容器内行为与本机一致。

---

## 2. 仓库结构

```
/workspace
├── docker-compose.yml          # Compose 启动排查服务（端口 8080，挂载 ./data）
├── Dockerfile                  # 多阶段：gcc 编译 ELF → python:3.12-slim 运行 API
├── .dockerignore / .gitignore
├── diagnose_api/               # 排查 API（仅 Python 标准库）
│   ├── main.py                 # 入口：python -m diagnose_api.main
│   ├── server.py               # HTTP 路由、JSON API、剧本编排、仪表盘静态服务
│   ├── engine.py               # 轮次状态机、ELF 子进程管理、批次发送、排空对账
│   ├── supervisor.py           # 单线程 epoll/pidfd 多路复用全部检具子进程 I/O
│   ├── signals.py              # ctypes 调 libc sigqueue/kill，记录每次发送成败
│   └── web/index.html          # 零依赖中文排查仪表盘（浏览器直接操作）
├── gauge_sample/              # Linux ELF 检具样例
│   ├── gauge_receiver.c        # 检具接收端 C 源码（JSONL 事件协议）
│   ├── trigger_send.c          # 触发程序 C 源码（命令行发送器）
│   ├── gauge_receiver         # 已编译 Linux ELF（x86-64，随仓库提供）
│   ├── trigger_send            # 已编译 Linux ELF（x86-64，随仓库提供）
│   └── Makefile                # make all / make check
├── scripts/
│   ├── build_elf.sh            # 用 gcc 重新编译两个 ELF
│   ├── run_local.sh           # 本地直接启动 API（自动构建 ELF）
│   ├── verify_scenario.py      # 端到端验证器（39 项断言，可对 Compose 跑）
│   ├── verify_thread_budget.py # 并发/线程预算验证器（32 轮 ≤ 6 线程 + 并发恢复）
│   └── demo_curl.sh           # curl 一键复现三种情形
└── data/                       # 运行期产物（report.json / audit.jsonl / 收据日志）
    └── .gitkeep
```

数据流：

```
浏览器 / curl / verify 脚本
        │  HTTP/JSON
        ▼
 diagnose_api（ThreadingHTTPServer + RoundManager + GaugeSupervisor）
        │  每轮 Popen 启动一个检具 ELF；stdin 下命令
        │  单个 supervisor 线程用 epoll 同时读所有轮次 stdout/stderr，
        │  并用 pidfd（或 poll 兜底）感知子进程退出
        │  发送批次时 ctypes → libc sigqueue(pid, signal, sival_int=编号)
        ▼
 gauge_receiver（Linux ELF 检具样例）
   启动即阻塞触发信号 → 发 ready/paused 事件（暂停接收）
   收到 RESUME → sigtimedwait 循环排空 → 每个待决信号发 received 事件
   空闲超时 → 发 drained（含实收顺序）后退出 0
   --exit-before-drain → 首个 received 后发 exit_before_drain 并 _exit(2)
```

**线程模型（台架 32 轮并行试跑）**：轮次不再各自创建线程。原实现每轮
3 个线程（stdout / stderr / 回收），32 轮暂停即 96 个线程；现在所有
轮次共享**一个** supervisor 线程，服务进程在 32 轮均 paused、无 HTTP
请求在途时总线程数为 **3**（主线程 + HTTP 服务线程 + supervisor），
远低于 6 的上限。`requests` 由 `ThreadingHTTPServer` 按连接临时创建，
`Connection: close` 后即退出，不计入空闲基线。

---

## 3. 快速启动

### 方式 A：Docker Compose（任务指定方式）

```bash
cd /workspace
docker compose up --build        # 前台；或 docker compose up --build -d 后台
```

- 仪表盘：<http://localhost:8080/>
- 健康检查：`curl http://localhost:8080/api/health`
- 数据产物挂载在宿主机 `./data/`（每轮 `report.json`、`audit.jsonl`、
  `rounds/<id>/gauge/receipts.jsonl`）
- 改端口：`PORT=8081 docker compose up --build`
- 停止：`docker compose down`；看日志：`docker compose logs -f`

镜像构建时在 `gcc:14-bookworm` 阶段从 C 源码编译两个 ELF，再复制到
`python:3.12-slim` 运行时；API 不依赖任何 pip 包。服务在同一容器内
按轮次启动检具子进程并向其发信号，无需 `--privileged` 或共享 PID
namespace。

> 本交付环境未安装 Docker 守护进程，因此 Compose 镜像未在该沙箱内
> 实际构建；但镜像所用的同一入口（`python -m diagnose_api.main`）与
> 同一 ELF 已在本机完整跑通第 7 节的 39 项端到端验证。

### 方式 B：本地裸机（Python 3.9+ 与 gcc）

```bash
cd /workspace
scripts/build_elf.sh             # 生成 gauge_sample/gauge_receiver 与 trigger_send
scripts/run_local.sh 8080        # 等价于：python3 -m diagnose_api.main
```

可用环境变量：`HOST`、`PORT`、`GAUGE_BIN`（ELF 路径）、`DATA_DIR`。

启动后打开 <http://127.0.0.1:8080/> 即得中文排查台：可一键运行
「普通 / 实时 / 排空前退出 / 完整对照」剧本，也可手动建轮、分批
发送、恢复、取消，并查看按批发送表、实收顺序、逐编号判定与事件时间线。

---

## 4. 一键复现规定剧本

### 4.1 一个端点跑完整个剧本（推荐）

```bash
# 普通信号：[11,12] 然后 [21,22]
curl -s -X POST http://127.0.0.1:8080/api/scenarios/standard \
  -H 'Content-Type: application/json' \
  -d '{"mode":"normal","exit_before_drain":false}' \
  | python3 -m json.tool
```

返回中关键字段（实测）：

```json
{
  "ok": true,
  "mode": "normal",
  "checks": [ {"name":"两批发送顺序为 [11,12] / [21,22]", "passed": true, ...},
              {"name":"四次触发系统调用均发送成功",       "passed": true, ...},
              {"name":"轮次终态为 drained",              "passed": true, ...},
              {"name":"实收顺序 == [11]",                "passed": true, ...},
              {"name":"编号判定符合规则",                 "passed": true, ...} ],
  "round": {
    "status": "drained",
    "signal_no": 10,
    "batches": [
      {"batch_index":1,"ids":[11,12],
       "results":[{"id":11,"ok":true,"rc":0,"errno":0,"signal_name":"SIGUSR1",...},
                  {"id":12,"ok":true,"rc":0,"errno":0,"signal_name":"SIGUSR1",...}]},
      {"batch_index":2,"ids":[21,22],
       "results":[{"id":21,"ok":true,...},{"id":22,"ok":true,...}]}
    ],
    "received_order": [11],
    "receipts": [{"order":1,"id":11,"signal":10,"si_code":-1, ...}],
    "reconciliation": [
      {"id":11,"send_ok":true,"received":true,"received_order":1,"verdict":"received"},
      {"id":12,"send_ok":true,"received":false,"verdict":"merged"},
      {"id":21,"send_ok":true,"received":false,"verdict":"merged"},
      {"id":22,"send_ok":true,"received":false,"verdict":"merged"}
    ],
    "summary": {"sent":4,"send_ok":4,"send_failed":0,"received":1,"merged":3,"pending_verify":0}
  }
}
```

```bash
# 实时信号：预期实收 [11,12,21,22]
curl -s -X POST http://127.0.0.1:8080/api/scenarios/standard \
  -H 'Content-Type: application/json' \
  -d '{"mode":"realtime"}'

# 排空前退出注入：预期 status=receiver_exited，12/21/22 为 pending_verify
curl -s -X POST http://127.0.0.1:8080/api/scenarios/standard \
  -H 'Content-Type: application/json' \
  -d '{"mode":"normal","exit_before_drain":true}'

# 三组情形一次性对照（普通 + 实时 + 退出注入）
curl -s -X POST http://127.0.0.1:8080/api/scenarios/comparison \
  -H 'Content-Type: application/json' -d '{}'

# 或直接运行脚本化 curl 演示
scripts/demo_curl.sh http://127.0.0.1:8080
```

### 4.2 手工分步调用（对应真实排查操作顺序）

```bash
B=http://127.0.0.1:8080

# 1) 建轮：启动检具 ELF 并立即进入“暂停接收”（信号已阻塞）
RID=$(curl -s -X POST $B/api/rounds -H 'Content-Type: application/json' \
      -d '{"mode":"normal"}' | python3 -c 'import json,sys;print(json.load(sys.stdin)["round_id"])')
echo $RID

# 2) 暂停期间分两批发编号（每批 ≤32，轮内编号不重复）
curl -s -X POST $B/api/rounds/$RID/batches -H 'Content-Type: application/json' \
  -d '{"ids":[11,12]}'
curl -s -X POST $B/api/rounds/$RID/batches -H 'Content-Type: application/json' \
  -d '{"ids":[21,22]}'

# 3) 恢复接收；服务等待检具 drained 确认后自动对账
curl -s -X POST $B/api/rounds/$RID/resume -H 'Content-Type: application/json' -d '{}'

# 4) 查询：按批发送成败 + 实收顺序 + 逐编号判定
curl -s $B/api/rounds/$RID | python3 -m json.tool
curl -s $B/api/rounds/$RID/receipts

# 异常路径：取消本轮（未确认编号保留待核）
curl -s -X POST $B/api/rounds/$RID/cancel
```

---

## 5. HTTP API 参考

所有请求/响应均为 JSON（除 `/` 仪表盘 HTML）。轮次对象 `Round`
在所有 `GET /api/rounds/{id}` 与变更类接口响应中返回。

| 方法与路径 | 说明 |
|---|---|
| `GET /` | 中文排查仪表盘（单文件，无外部依赖） |
| `GET /api/health` | 服务状态、ELF 是否可执行、活动轮次数 |
| `GET /api/config` | 两种信号映射、每批上限 32、剧本批次、判定规则说明 |
| `GET /api/rounds` | 轮次列表（摘要 + 汇总 + 诊断结论） |
| `POST /api/rounds` | 建轮并启动检具，等待其进入 `paused`。body：`mode`（`normal`/`realtime`，默认 normal）、`exit_before_drain`（默认 false）、`drain_idle_ms`（默认 400，10–10000）。返回 **201** 轮次快照 |
| `GET /api/rounds/{id}` | 完整轮次：批次发送记录、实收序列、对账、诊断、事件时间线 |
| `GET /api/rounds/{id}/receipts` | 仅实收记录（按到达顺序，含 `order`/`id`/`signal`/`si_code`） |
| `POST /api/rounds/{id}/batches` | 暂停期间发送一批。body：`{"ids":[11,12]}`。返回 201 快照 |
| `POST /api/rounds/{id}/resume` | 下发 `RESUME`，等待排空/退出终态并对账。body：`{"wait_timeout":20}` |
| `POST /api/rounds/{id}/cancel` | 终止检具，本轮收口为 `cancelled`，未确认编号保留待核 |
| `POST /api/scenarios/standard` | 自动执行剧本 `[11,12]→[21,22]` 并返回轮次 + 5 项服务端校验 |
| `POST /api/scenarios/comparison` | 顺序跑普通、实时、普通+退出注入三组，返回对照摘要与完整轮次 |

**批次校验与错误码**

- 每批 `ids` 为非空整数数组，长度 ≤ **32**，编号范围 1–2_000_000_000；
- 同一批内不得重复；同一轮内编号不得重复（轮内去重，保证按编号对账）；
- 仅 `status=paused` 可发批次，否则 `409`；
- `400` 参数/JSON 错误；`404` 轮次不存在；`409` 状态冲突/编号重复；
  `413` 请求体过大；`503` ELF 缺失或无法启动；`504` 检具未在超时内暂停。

**轮次状态机**

```
starting ──> paused ──> resuming ──> drained            （收到 drained，排空确认）
                              └─────> receiver_exited   （drained 前进程退出，含故障注入）
                              └─────> drain_timeout     （等待超时，保守待核）
           └──────────────────────> cancelled           （人工取消）
           └──────────────────────> error               （ELF 启动/暂停超时）
```

**逐编号判定（`reconciliation[].verdict`）**

| 判定 | 条件 | 语义 |
|---|---|---|
| `received` 已实收 | 发送成功且编号出现在实收序列 | 检具确实拍到 |
| `merged` 合并 | **已收到 `drained` 排空确认**，且发送成功但未收到 | 普通信号实例被内核合并（根因结论） |
| `pending_verify` 待核 | 发送成功但未收到，而排空未确认（接收端先退出 / 超时 / 取消） | **保留待核，不得判合并；下一轮可继续试跑** |
| `send_failed` 发送失败 | `sigqueue/kill` 返回非 0 | 查看 `errno/error`，与信号合并无关 |

服务端还会生成中文 `diagnosis` 字段，直接给出本轮根因结论
（例如普通轮：「4 次发送全部成功，实收 1 个编号 [11]；发送成功却未收到
的 3 个编号（[12, 21, 22]）判定为【合并】——普通信号 SIGUSR1 不排队……」）。

---

## 6. Linux ELF 检具样例（可脱离 API 单独实验）

### 6.1 `gauge_receiver`（检具接收端）

```
usage: gauge_receiver [--mode normal|realtime] [--state-dir DIR]
                     [--exit-before-drain] [--drain-idle-ms MS] [--help]
```

- 启动后**先阻塞触发信号**再输出 `ready`/`paused`，保证发送期间信号
  处于待决/合并状态；
- 通过 **stdin 行命令**控制：`RESUME` 开始排空、`PING` 回 `pong`、
  `QUIT` 退出；
- 排空使用 `sigtimedwait(2)` 在保持信号阻塞的同时取走待决信号
  （`sigwait` 系列标准用法，避免解除阻塞后按默认处置终止进程）；
- 每取到一个信号输出一行 `{"event":"received","order":N,"id":编号,...}`，
  空闲 `--drain-idle-ms`（默认 400ms）无新信号则输出
  `{"event":"drained","received_order":[...]}` 并以 0 退出；
- `--exit-before-drain`：收到第一个 `received` 后输出
  `exit_before_drain` 事件并 `_exit(2)`，模拟检具在排空前崩溃；
- 所有事件同时追加到 `--state-dir/receipts.jsonl`，便于离线核查。

信号号由编译目标的 glibc 决定：Linux x86_64 上
`SIGUSR1=10`（普通）、`SIGRTMIN=34`（实时，glibc 保留前两个实时信号
给 NPTL）。API 不硬编码发送号，而是采用 `ready` 事件中检具自报的
`signal`，两端永远一致。

### 6.2 `trigger_send`（触发程序 ELF，对照工具）

```
usage: trigger_send <pid> <normal|realtime> <sigqueue|kill> <id> [<id> ...]
```

每条发送输出一行 JSON（`ok/rc/errno/error`），任一失败退出码 1。
它直观复刻现场触发程序「只看系统调用返回值」的行为。

### 6.3 手工复现信号合并（两个终端）

```bash
cd /workspace/gauge_sample
make all                         # 或 scripts/build_elf.sh

# 终端 1：启动普通信号检具，记下 ready 事件里的 pid
./gauge_receiver --mode normal --drain-idle-ms 300

# 终端 2：在检具暂停（等待 RESUME）期间发四编号
./trigger_send <PID> normal sigqueue 11 12 21 22
#   → 四条 JSON 全部 "ok":true（触发程序每次都报成功）

# 回到终端 1：输入 RESUME 回车
#   → 只打印 dequeue/ received id=11，随后 drained received_order=[11]

# 实时信号对照
./gauge_receiver --mode realtime --drain-idle-ms 300
./trigger_send <PID> realtime sigqueue 11 12 21 22
#   → RESUME 后依次 received 11,12,21,22，drained received_order=[11,12,21,22]

# 排空前退出注入
./gauge_receiver --mode normal --exit-before-drain
# 发送 11 12 21 22 后 RESUME → 收到 11，打印 exit_before_drain，退出码 2
```

### 6.4 独立实验的实测原始结论（Linux 6.8.0-147 / gcc 12.2）

```
normal + sigqueue(带编号) ：4 次 sigqueue rc=0；sigtimedwait 仅 1 次，value=11
normal + kill(裸信号)     ：4 次 kill    rc=0；仅 1 次 dequeue（无 payload）
realtime + sigqueue       ：4 次 rc=0；依次 dequeue value=11,12,21,22
```

---

## 7. 自动化验证

```bash
# 对源码 + 仓库内 ELF 自动拉起 API（动态端口、临时 DATA_DIR），跑 39 项断言
python3 scripts/verify_scenario.py

# 并发/线程预算：32 轮并行暂停 ≤ 6 线程 + 并发恢复（详见 7.1）
python3 -I scripts/verify_thread_budget.py

# 对已启动的服务（例如 docker compose 映射的 8080）验证
BASE_URL=http://127.0.0.1:8080 python3 scripts/verify_scenario.py
```

覆盖：健康检查/仪表盘/配置；普通剧本的两批顺序、四次发送成功、
`[11]` 实收、`12/21/22 → merged`、汇总与诊断；实时剧本的
`[11,12,21,22]` 顺序实收与全 `received`；退出注入的 `receiver_exited`
与 `pending_verify`（且服务端 `checks` 全过、`ok=true`）；待核之后
新一轮手动流程 `[7,8]/[9,10]` 正常收齐；32 上限、批内/轮内去重、
非法模式、404 等错误路径；对照聚合端点与轮次列表。

最近一次结果：

```
验证项 39 个，通过 39，失败 0
ALL_SCENARIO_CHECKS_PASSED
```

### 7.1 并发与线程预算验证（32 轮并行试跑）

```bash
# 自动拉起本地 API 并运行；临时 DATA_DIR 用于检查落盘 report.json
python3 -I scripts/verify_thread_budget.py

# 对已启动的服务验证（如 docker compose）：
#   SERVER_PID 填容器内主进程 pid，DATA_DIR 填容器 /data 映射到本机的路径
BASE_URL=http://127.0.0.1:8080 SERVER_PID=<pid> DATA_DIR=./data \
  python3 -I scripts/verify_thread_budget.py
```

覆盖：

- 同时创建 **32 个**轮次并全部处于 `paused`；随后无 HTTP 请求在途时
  服务进程总线程数 **≤ 6**（实测 3）；
- 从这 32 轮中选两个实时信号轮次，各发 `[11,12]` 后**并发恢复**：
  - 一轮 `exit_before_drain=true`：在其恢复返回后、正常轮仍在等待排空
    （`resuming`）时，查询即可见 `status=receiver_exited`、
    `received_order=[11]`、编号判定 `{11: received, 12: pending_verify}`，
    落盘 `report.json` 同样如此；
  - 另一轮 `drain_idle_ms=2000`：确认排空后终态 `drained`，
    实收顺序 **`[11,12]`**，两编号均判 `received`；
- 并发恢复结束后再次确认仍暂停的轮次线程数 ≤ 6。

最近一次结果：

```
验证项 18 个，通过 18，失败 0
ALL_THREAD_BUDGET_CHECKS_PASSED
```

每轮产物另存于 `data/rounds/<round_id>/report.json`（完整快照）与
`gauge/receipts.jsonl`（检具原始事件），全局动作审计在
`data/audit.jsonl`。

---

## 8. 排查方法论（如何用本服务定位真实检具问题）

1. **先区分「发送失败」与「投递合并」**：按批查看每个编号的
   `ok/rc/errno`。只要触发调用返回 0，就不能证明检具收到；必须与
   接收端按编号的实收日志对账。
2. **确认信号类型**：普通信号（1–31 标准信号，如 SIGUSR1）天然不排队，
   暂停/阻塞期间的重复触发会合并；需要可靠编号投递时改用实时信号
   （`SIGRTMIN+` 及以上，配合 `sigqueue` payload），或用带外队列
   （管道/Unix socket/共享队列）传编号、信号仅作唤醒。
3. **排空确认必须来自接收端**：只有接收端报告「待决事件已处理完」
   （本样例的 `drained` / 空闲超时）后，才能把发送成功未收到的编号
   定性为合并；接收端崩溃、看门狗退出、连接中断时，这些编号只能
   **待核**，并立即开新一轮复跑，避免把丢拍误记成合并。
4. **接收循环应一次唤醒排空整个队列**，而不是每个信号只处理一个编号；
   否则即使信号不合并，也可能因唤醒次数不足而少拍。
5. 用本仓库的轮次模型把现场流程映射为：建轮选模式 → 暂停接收 →
   分批发送（≤32 不重复编号）→ 恢复 → 等排空确认 → 看对账与诊断；
   `scripts/verify_scenario.py` 可作为 CI 中的信号行为回归测试。

## 9. 兼容性说明

- 目标平台：Linux x86-64（ELF 为 `ELF 64-bit LSB pie executable, x86-64`，
  动态链接 glibc）；C 源码仅用 POSIX/Linux 信号接口，可在其它
  Linux 架构用 `make` / `scripts/build_elf.sh` 重新编译。
- 子进程 I/O 监督使用 `selectors`（Linux 上为 epoll）与 `os.pidfd_open`
  （Linux 5.3+ / Python 3.9+）；若运行环境没有 pidfd，会自动退化为
  每 0.2s `Popen.poll()` 轮询，线程模型与结果不变。
- API 仅依赖 Python 3.9+ 标准库；容器基线 `python:3.12-slim` +
  `gcc:14-bookworm`。
- 向同机进程发信号需要相同 UID 或相应权限；Compose 中 API 与检具
  子进程在同一容器内，天然满足。
