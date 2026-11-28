# 暖转接通话控制后端 + 本地电话模拟器

两个**相互独立、各自持久化**的进程，通过 HTTP 交互，**不接任何真实电话网**：

| 组件 | 职责 | 存储 | 默认端口 |
|------|------|------|----------|
| 电话模拟器 `simulator/` | 腿（leg）/桥接（bridge）原语、命令台账、事件回报，可注入延迟/丢响应/重复/明确失败 | 独立 SQLite | 8100 |
| 通话控制后端 `controller/` | 来电受理、暖转接状态机、命令台账、快照对账、顾问占用 | 独立 SQLite | 8000 |

## 1. 设计原则

1. **电话快照是唯一事实来源。** 任何状态推进（进入私下咨询、恢复接待、正式交接、
   结束接待）都先从模拟器拉 `/snapshot`，确认相应桥接**真的建立**、腿**真的接通/断开**。
   "命令已发出" 绝不等于 "已经接通"。
2. **所有命令先落台账再发送。** 命令号由 `(接待ID, 语义标签, 命令类型, 参数)` 经
   UUIDv5 确定性派生——重试、重启后都是同一个号，模拟器侧天然幂等。传输超时 / HTTP 504
   一律记 `UNKNOWN`，由后台对账循环凭命令号向模拟器查询原结果。
3. **终态优先。** 接待一旦 `ENDED`，迟到的接通回报只更新台账，不再改变任何顾问占用，
   不会重新挂起来电，也不会释放该顾问后来接待的另一个人。
4. **全局异步锁串行化**所有变更；挂机与交接相遇时以真实电话状态为准，允许短暂
   "处理中"，由收敛循环收敛到唯一事实，不会出现两份成功接待或私聊泄漏给来电人。

## 2. 暖转接状态机

```
            受理成功
 INIT ───────────────▶ NONE（稳定接待：来电人 ⇄ 原顾问）
  │                        │ 发起转接 start_transfer
  │                        ▼
  │                     DIALING（接任顾问被占住，接任腿 RINGING；来电等待）
  │                        │ accept（接任腿明确接通）
  │                        ▼
  │                     CONSULT（拆接待桥，建顾问间咨询桥；来电人听不到私聊）
  │                        ├── complete ──▶ COMPLETING ──▶ NONE（接任者成为接待者）
  │                        ├── cancel ─────┐
  │                        └── 接任腿中断 ─┤
  │                     reject（DIALING）──▼
  │                                       RESTORING（拆咨询桥→断接任腿→重建接待桥）
  │                                          └─ 快照确认桥建立 ──▶ NONE
  └─ 来电/原顾问掉线 ▶ TERMINATING → ENDED
```

关键规则：

- 每名顾问同一时刻只接待一个来电；转接期间不得发起第二份转接（接口返回 409）。
- 接任顾问在 `start_transfer` 时即被占住，但**只有接任腿明确接通后**才准私下咨询。
- 咨询中来电人不在任何顾问桥内，状态接口显示 `caller_waiting=true`。
- 接任拒绝 / 接任腿中断 / 原顾问取消 → 恢复来电与原顾问；若原顾问也已断线 → 结束接待。
- 正式交接只有在 `[来电人, 接任顾问]` 新桥经快照确认建立后才交换接待者身份，
  原顾问随后才被释放、可接其他来电。
- 来电人挂机 → 终止接待、断开所有腿、拆所有桥、释放顾问；已发未决命令继续核清收尾。

## 3. 启动

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
scripts/run_simulator.sh     # 终端 A：模拟器，:8100
scripts/run_controller.sh    # 终端 B：控制器，:8000
```

数据库默认在 `/tmp/warm-transfer/{simulator,controller}.db`，可用环境变量
`SIMULATOR_DB` / `CONTROLLER_DB` / `SIMULATOR_URL` / 端口变量覆盖。

## 4. 控制器 HTTP 接口

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/receptions` | 来电受理，body `{caller_phone, consultant_id}` |
| GET | `/receptions` | 列出全部接待 |
| GET | `/receptions/{id}` | 查看接待各方状态 |
| POST | `/receptions/{id}/hangup` | 来电人挂机，终止并清理 |
| POST | `/receptions/{id}/transfers` | 发起暖转接，body `{successor_consultant}` |
| POST | `/receptions/{id}/transfers/accept` | 接任顾问明确接通 |
| POST | `/receptions/{id}/transfers/reject` | 接任拒绝（仅 DIALING） |
| POST | `/receptions/{id}/transfers/cancel` | 原顾问取消（DIALING/CONSULT） |
| POST | `/receptions/{id}/transfers/complete` | 正式交接（仅 CONSULT） |
| GET | `/status` | 顾问 + 接待总览 |
| GET | `/consultants` | 顾问占用状态 |
| GET | `/receptions/{id}/ledger` | 该接待的命令台账 |
| GET | `/ledger` | 全部命令台账 |
| POST | `/internal/reconcile` | 手动触发一次完整对账 |
| POST | `/sim/events` | 模拟器事件回报入口（自动去重） |

接待状态对象字段：`state`(ACTIVE/ENDED)、`stage`(NONE/INIT/DIALING/CONSULT/
COMPLETING/RESTORING/TERMINATING)、`caller_waiting`、`in_consultation`、
`original_consultant`、`successor_consultant`、桥 ID、`end_reason` 等。

## 5. 模拟器 HTTP 接口与故障注入

所有命令经 `POST /commands`，body 为 `{command_id, type, params}`，命令类型：
`create_leg` / `answer_leg` / `disconnect_leg` / `bridge_legs` / `unbridge`。

- `GET /commands/{command_id}`：**凭命令号查询原结果**（响应丢失后的核清入口）。
- `GET /snapshot`：腿、桥接、PENDING 命令的真实状态。
- `POST /sim/hangup`：模拟真实电话侧挂机/掉线（会产生 `leg.disconnected` 事件）。
- `GET /events` / `POST /events/replay`：查看 / 重放事件。
- `PUT /config`：故障注入配置。

故障模式（按命令类型或事件类型分别配置）：

| 模式 | 行为 |
|------|------|
| `normal` | 正常执行并返回结果 |
| `delay` | 延迟 `command_delay_seconds` 后正常返回 |
| `fail` | 明确失败，命令落 `FAILED`，HTTP 422 |
| `drop` | **命令已接收并落 PENDING 台账，但 HTTP 504（响应丢失）**；`auto_resolve_after>0` 时由后台 worker 延迟真正执行，用于模拟迟到回报 |

事件故障 `event_faults` 支持 `normal/duplicate/drop/delay`；`duplicate` 产生两条
同语义事件用于验证控制器去重，`drop` 丢弃回报以验证快照对账兜底。

示例：让建桥命令丢响应、2.5 秒后在模拟器内部迟到生效：

```bash
curl -X PUT localhost:8100/config -H 'content-type: application/json' -d '{
  "command_faults": {"bridge_legs": "drop"},
  "auto_resolve_after": 2.5
}'
```

## 6. 运行示例（真实 HTTP 子进程）

```bash
.venv/bin/python -I scripts/demo_warm_transfer_success.py
.venv/bin/python -I scripts/demo_dropped_response_then_hangup.py
.venv/bin/python -I scripts/demo_restart_reconcile.py
```

### 6.1 一条成功的暖转接（`demo_warm_transfer_success.py` 摘要）

```
① 受理：stage=NONE，桥 [caller, original]，两腿 ACTIVE
② 发起转接：stage=DIALING，Bob=BUSY 但接任腿 RINGING，caller_waiting=true
③ Bob 接通：stage=CONSULT，接待桥已拆、咨询桥=[original, successor]，
   来电人不在任何顾问桥中（断言听不到私聊）
④ 正式交接：新桥 [caller, successor] 经快照确认后 stage=NONE，
   Bob 成为接待者，Alice 释放
⑤ Alice 可立即接待新来电（无两份接待冲突）
```

### 6.2 丢响应后来电先挂机（`demo_dropped_response_then_hangup.py` 摘要）

```
① create_leg/answer_leg 注入 drop，auto_resolve_after=2.5s
② 受理：4 条命令 HTTP 504，控制器台账 UNKNOWN；模拟器侧 PENDING
③ 来电人在迟到回报到期前挂机 → 接待 ENDED，所有顾问释放
④ Alice 立即接待另一位来电 rec2
⑤ 等 drop 命令迟到生效并对账：
   - 旧接待仍 ENDED，未被迟到回报重新挂起
   - Alice 仍 BUSY 且持有 rec2，未被迟到回报释放
   - 旧接待台账 5 条命令全部核清（SUCCESS/FAILED），无悬空命令
```

## 7. 测试

```bash
.venv/bin/python -m pytest
```

20 个集成测试在**单进程内挂载两个 ASGI 应用**，用自定义 transport 按 host 分发，
覆盖：完整暖转接、单接待占用约束、禁止二次转接、拒绝/取消/腿中断恢复、来电挂机清理、
原顾问掉线终态、丢响应命令号核清、迟到回报不复活终态、事件重复去重、事件丢弃靠快照
收敛、明确失败落账、delay 不丢命令、挂机与交接相遇、重启续核等。

## 8. 目录结构

```
simulator/            电话模拟器（独立 SQLite）
  store.py            腿/桥接/命令/事件/kv 表
  service.py          原语、幂等命令台账、事件队列、后台 worker
  client.py           控制器侧客户端（区分 success/failed/unknown）
  app.py              FastAPI 路由与故障注入
controller/           通话控制后端（独立 SQLite）
  db.py               顾问/接待/命令台账/事件去重表
  ids.py              确定性命令号派生
  service.py          暖转接状态机 + 对账收敛循环
  app.py              FastAPI 路由
tests/                双 ASGI 进程内集成测试
scripts/              启动脚本与三条端到端运行示例
```
