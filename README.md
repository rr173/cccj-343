# 暖转接通话控制后端 + 本地电话模拟器（含排队回呼）

两个**相互独立、各自持久化**的进程，通过 HTTP 交互，**不接任何真实电话网**：

| 组件 | 职责 | 存储 | 默认端口 |
|------|------|------|----------|
| 电话模拟器 `simulator/` | 腿（leg）/桥接（bridge）原语、命令台账、事件回报、**媒体片段接收与当时音路判定**，可注入延迟/丢响应/重复/明确失败，模拟真实响铃/接听/拒接/掉线 | 独立 SQLite | 8100 |
| 通话控制后端 `controller/` | 来电受理、暖转接状态机、**排队回呼状态机**、命令台账、快照对账、顾问占用、**录制授权轮次与质检回放** | 独立 SQLite | 8000 |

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

## 3. 排队回呼

咨询台忙不过来时，来电人留下号码挂断，系统在有合适顾问空闲后自动回呼。
回呼与直接受理、暖转接**共用同一组顾问席位、同一把全局锁、同一张命令台账**。

### 3.1 申请与幂等

`POST /callbacks`，body：`{caller_phone, consultant_pool}`（顾问编号集合，
非空，服务端去重并按升序规范化）。

- **同号同内容重试返回同一申请**（`replayed=true`）；同号码但顾问集合等
  内容不一致一律 **409 拒绝**。
- 申请号即**预分配的接待编号**：真正接通时用它建立接待，模拟器腿/桥 id 都
  以该编号命名，因此接通后的接待天然可走全部既有接待操作。
- **排队本身不占席**：QUEUED 期间没有任何电话资源；只有开始拨号前才占席。

### 3.2 派发规则（后台对账循环自动执行，无须前端重复提交）

- 按受理排位（`position_seq`，受理越早越靠前）扫描，选择**最早受理且顾问
  集合中至少一人空闲**的申请；暂时没有合适顾问的申请**保留原排位**，不重排、
  不阻塞更靠后但可派发的申请。
- 一份申请有多位合适顾问时，**按顾问编号升序**选取。
- 顾问释放（挂机、转接交接、回呼未接通归还）发生在对账循环里，下一轮即自动
  派发；模拟器事件也会触发一次即时对账。

### 3.3 回呼状态机与"最多拨号一次"

```
QUEUED ──派发占席──▶ DIALING（顾问腿系统自动摘机；来电腿真实响铃）
                       ├─ 明确拒接 / 来电掉线 / 拨号失败 / 响铃超时 ─▶ CLOSED（未接通）
                       ├─ 撤销 ──▶ CANCELING ─▶ CANCELLED
                       └─ 两腿 ACTIVE ─▶ CONNECTING（建接待桥）
                                            ├─ 桥经快照确认建立 ─▶ CONNECTED（接待诞生，发接待号）
                                            ├─ 掉线/拒接/超时 ─▶ CLOSED
                                            └─ 撤销 ─▶ CANCELING ─▶ CANCELLED/CONNECTED
```

- 所有电话命令先落台账再发送，命令号由 `(申请号, 语义标签, 命令类型, 参数)`
  确定性派生。**响应丢失、回报重复、服务重启都复用同一命令号**，模拟器侧
  天然幂等——因此**每份申请最多拨一次号**，重试/重启不是新一次尝试。
- **响铃超时**按可配置时限判定（`PUT /callbacks-config/ring-timeout`，
  也可用环境变量 `CALLBACK_RING_TIMEOUT` 设默认值）。派发时把**绝对截止
  时刻**一次写定，重启和重送都不延长。
- 模拟器产生真实的响铃（`RINGING`）、接听（`POST /sim/answer`）、拒接
  （`POST /sim/reject`，事件 `leg.rejected`）与掉线（`POST /sim/hangup`，
  事件 `leg.disconnected`）。**只有模拟器确认来电腿与顾问腿都 ACTIVE 且
  同处一座两人接待桥（接待音路成立），才创建接待并返回接待编号。**
- 拒接与掉线都会让来电腿变 `DISCONNECTED`：控制器先看本地事件信号，再回查
  模拟器持久事件台账（webhook 可能延迟/被丢弃），区分"明确拒接"与
  "物理掉线"，给出 `rejected` / `caller_disconnected` 等明确未接通原因。

### 3.4 撤销与竞争

`POST /callbacks/{id}/cancel`：

- 排队中：当场 `CANCELLED`（200），无电话资源需清理。
- 拨号/建桥中：与电话动作相遇允许返回 **202 处理中**（`CANCELING`），由收敛
  按真实电话结果确认——音路已实际成立则尊重事实落 `CONNECTED`，否则落
  `CANCELLED`。
- **取消成功后，原拨号或接听即使迟到也不能建立接待**（终态优先，迟到结果只
  核清台账）。
- 若接待已建立，撤销返回该**接待编号**（状态 `CONNECTED`），调用方走正常
  挂机流程 `POST /receptions/{id}/hangup`。

### 3.5 资源清理、席位归属与重启核清

- 未接通（拒接/超时/掉线/拨号失败/取消）最终都会断开腿、拆桥、**归还顾问**；
  已发未决命令留在台账里继续核清，但申请终态照落。
- 归还席位前核对 `consultants.reception_id` 仍挂在本申请上才释放——
  **旧尝试的迟到结果不能释放顾问后来占用的席位**。
- 两个服务分别重启后，控制器凭 SQLite 里的申请/席位/截止时刻/台账，结合
  模拟器持久的腿/桥/命令/事件，继续核清在途回呼；截止时刻不因重启改变。

### 3.6 回呼相关接口

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/callbacks` | 登记回呼申请（同号同内容幂等，冲突 409） |
| GET | `/callbacks?group=queued\|dialing\|connected\|not_connected\|canceling` | 分组查看排队/回呼中/已接通/未接通（含原因） |
| GET | `/callbacks/{id}` | 查看单份申请状态与未接通原因 `end_reason` |
| POST | `/callbacks/{id}/cancel` | 撤销未接通申请（竞争时 202，已接通返接待号） |
| GET/PUT | `/callbacks-config/ring-timeout` | 读取/配置响铃超时时限（秒） |

申请视图字段：`state`、`group`、`caller_phone`、`consultant_pool`、
`position_seq`、`consultant_id`（选中并占席的顾问）、`reception_id`
（仅 CONNECTED）、`ring_deadline`、`end_reason`（`rejected` /
`ring_timeout` / `caller_disconnected` / `dial_failed` / `cancelled`）、
`replayed`。

### 3.7 预付费接待（按账户购买通话时长）

同一账户可**同时为多通咨询预留时长**；各通预留之和永不超过账户已购时长。
预付费接待仍然是普通接待（同一张 `receptions` 表），因此暖转接、挂机等
既有入口全部沿用；普通接待与排队回呼**不纳入**预付费。

### 3.7.1 账户、幂等与并发预留

- 每个账户维护两项：`available_ms`（尚未预留的可用余额）与
  `reserved_ms`（所有未结束接待的预留之和）。充值只增加可用余额，
  **不提高任何已受理接待的 `limit_ms`**。
- 充值与发起接待都按 **(账户, 请求号)** 幂等：同号同内容返回原充值结果 /
  原接待（`replayed=true`），同号不同内容（含充值与接待互串）**409**。
- 受理事务一次性完成：确认顾问 `FREE` → 条件 UPDATE 原子预留完整
  `limit_ms` → 落主接待 / 预付费接待 / 请求 / 腿身份 / 占席，缺一不可。
  余额不足或席位被占用时 **409**，且**不产生预留、不产生任何电话腿**；
  并发请求只能使用尚未预留的余额。
- 充值量与本次预留上限都必须是**正整数毫秒**（请求体 `gt=0`）。

### 3.7.2 计费规则（模拟器侧，独立于控制器）

- 只按**真实音路**累计毫秒：**来电腿和本次接待的一条顾问腿都 ACTIVE，
  且同处一座只含这两条腿的桥，两条腿都不在任何其它桥里**才计费。
- 暖转接**响铃期间**（DIALING，原接待桥仍成立）**继续计费**；**来电等待**
  （桥已拆）、**顾问私聊**（咨询桥没有来电腿）、**音路不明确**（腿在多座桥）
  时**暂停**；恢复原接待或正式交接成功后**继续用同一预留余额**计费。
  接任腿也登记进模拟器账本，交接后的新桥照样计费。
- 按模拟器实际音路生效的**时刻**累计，**媒体片段的有无、控制器收到回报的
  时间均不影响计费**。
- 计费完全在模拟器内完成：控制器停摆时，模拟器仍按墙上时钟累计。

### 3.7.3 耗尽

- 额度用尽时，模拟器**即使联系不到控制器也自行切断**该接待的音路
  （拆掉所有含其登记腿的桥），并记下精确耗尽时刻。
- 耗尽之后**迟到的桥接命令一律 422 拒绝**、迟到的接通也不得让音路复通，
  且不再形成合格的质检片段（`reason="prepaid_exhausted"`）。
- 模拟器重启时以**停机前最后确认的音路**为准计入停机期间，**最多计到
  耗尽时刻**；停机前处于暂停（如私聊）则重启后**继续暂停**，不补计停机
  时长。重新接受电话/媒体操作前先落实已到期的切断。

### 3.7.4 结算与重启收尾

- 接待结束时向模拟器取回**已确认用量**并结算：`used_ms + returned_ms =
  limit_ms`，只退回未用时长；**失败且从未通话**的接待（用量 0）退回全部预留。
- 结算以条件 UPDATE 把 `settlement_state` 置 `SETTLED` 并释放预留，
  只发生一次：**重复回报、重复对账、服务重启都不能重复扣费或退款**。
- 控制器恢复后继续收尾：模拟器账本已耗尽但主接待仍在 `ACTIVE` 时，
  控制器按终态结束接待（`end_reason=prepaid_exhausted`）再结算；已结束但
  未结清的接待在对账循环里重试结算；**结算时联系不到模拟器（电话结果未明）
  则保留预留（`HELD`）**，绝不臆测用量。

### 3.7.5 接口与用法

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/prepaid/accounts/{account_id}/topups` | 充值 `{request_id, amount_ms}`，同号幂等/冲突 |
| GET | `/prepaid/accounts/{account_id}` | 可用/预留时长与每通接待结算状态 |
| POST | `/prepaid/accounts/{account_id}/receptions` | 受理 `{request_id, caller_phone, consultant_id, limit_ms}` |
| GET | `/prepaid/receptions` | 全部预付费接待与结算状态 |
| GET | `/prepaid/receptions/{id}` | 单通结算状态（结清后含实际用量与退回时长） |

```bash
# 1) 充值 6000ms
curl -s -X POST localhost:8000/prepaid/accounts/acct-corp/topups \
  -H 'content-type: application/json' \
  -d '{"request_id":"topup-001","amount_ms":6000}'
# 2) 并行发起两通（上限之和不超过已购时长）
curl -s -X POST localhost:8000/prepaid/accounts/acct-corp/receptions \
  -H 'content-type: application/json' \
  -d '{"request_id":"call-001","caller_phone":"138...","consultant_id":"c-alice","limit_ms":4000}'
curl -s -X POST localhost:8000/prepaid/accounts/acct-corp/receptions \
  -H 'content-type: application/json' \
  -d '{"request_id":"call-002","caller_phone":"139...","consultant_id":"c-bob","limit_ms":1000}'
# 3) 查看账户可用/预留与每通结算状态
curl -s localhost:8000/prepaid/accounts/acct-corp
# 4) 挂机后按实际用量结算，查看退回时长
curl -s localhost:8000/prepaid/receptions/<rid>
```

端到端演示（真实 HTTP 双服务；含并发预留、暖转接暂停/恢复、控制器停摆时
模拟器自行耗尽、迟到桥接被拒、按实际用量结算与重复对账幂等）：

```bash
.venv/bin/python -I scripts/demo_prepaid_reception.py
```

## 4. 启动

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
scripts/run_simulator.sh     # 终端 A：模拟器，:8100
scripts/run_controller.sh    # 终端 B：控制器，:8000
```

数据库默认在 `/tmp/warm-transfer/{simulator,controller}.db`，可用环境变量
`SIMULATOR_DB` / `CONTROLLER_DB` / `SIMULATOR_URL` / 端口变量覆盖。质检回放的
HTTP Basic 凭证由 `QA_BASIC_USER` / `QA_BASIC_PASSWORD` 配置（默认
`qa` / `qa-password`，仅用于本地演示）。

## 5. 控制器 HTTP 接口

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
| POST | `/callbacks` | 登记排队回呼（同号同内容幂等，冲突 409，详见 §3） |
| GET | `/callbacks` | 回呼申请列表，可按 `?group=` 分组过滤 |
| GET | `/callbacks/{id}` | 查看单份回呼申请（含未接通原因） |
| POST | `/callbacks/{id}/cancel` | 撤销未接通申请（竞争 202；已接通返接待号） |
| GET/PUT | `/callbacks-config/ring-timeout` | 读取/配置响铃超时时限（秒） |
| POST | `/prepaid/accounts/{account_id}/topups` | 预付费账户充值（幂等，详见 §3.7） |
| GET | `/prepaid/accounts/{account_id}` | 账户可用时长、在途预留与结算状态 |
| POST | `/prepaid/accounts/{account_id}/receptions` | 发起预付费接待（确认顾问并预留完整上限） |
| GET | `/prepaid/receptions` | 全部预付费接待与结算状态 |
| GET | `/prepaid/receptions/{id}` | 单通预付费接待结算状态（含实际用量/退回） |
| POST | `/receptions/{id}/recording/consent` | 来电人授权录制（重复提交只返回原授权编号） |
| POST | `/receptions/{id}/recording/withdraw` | 按授权编号撤回（body `{consent_id}`，结束后仍可撤回） |
| GET | `/receptions/{id}/recording/consents` | 查看该接待的授权轮次 |
| GET | `/receptions/{id}/qa/replay` | **质检回放**（HTTP Basic 凭证，见 §6.1） |
| GET | `/status` | 顾问 + 接待总览 |
| GET | `/consultants` | 顾问占用状态 |
| GET | `/receptions/{id}/ledger` | 该接待的命令台账 |
| GET | `/ledger` | 全部命令台账 |
| POST | `/internal/reconcile` | 手动触发一次完整对账 |
| POST | `/sim/events` | 模拟器事件回报入口（自动去重） |

接待状态对象字段：`state`(ACTIVE/ENDED)、`stage`(NONE/INIT/DIALING/CONSULT/
COMPLETING/RESTORING/TERMINATING)、`caller_waiting`、`in_consultation`、
`original_consultant`、`successor_consultant`、桥 ID、`end_reason` 等。

## 6. 媒体片段、录制授权与质检回放

短文本片段代替音频。片段先由**模拟器接收**，在接收的同一时刻按真实腿/桥接
拓扑给出回放资格并持久化，再以 `media.fragment` 事件回报控制器；控制器只消费
接收时刻写下的结论，**绝不用片段送达控制器的时间、或回放时的桥状态重新判定**。

### 6.1 模拟器片段接口

`POST /media/fragments`，body：`{reception_id, seq, leg_id, text}`

- `seq` 为该接待内的片段编号（≥1，按接收顺序递增），`(reception_id, seq)` 是
  幂等键：同号同内容重送返回首条记录（`replayed=true`），不改变第一次的归属、
  不重复计入；**同号不同内容（或不同说话腿）一律 409 拒绝**。
- 接收当时满足以下全部条件才 `eligible=true`：
  1. 说话腿存在且 `ACTIVE`，且恰好在**一座** ESTABLISHED 桥里（同时在多座桥
     视为音路不明确）；
  2. 该桥恰好只有两条成员腿，是一对来电腿 + 顾问腿，两腿都 `ACTIVE`；
  3. 两条腿都不在任何其它桥里。
- 结论与当时的桥/腿证据（`evidence`、`reason`、`received_at`）一并落库，
  之后拓扑如何变化都不可变。`GET /media/fragments?reception_id=...` 可查台账。
- 片段回报走模拟器既有事件队列，`PUT /config` 的
  `event_faults: {"media.fragment": "drop|duplicate|delay"}` 同样适用；
  被 drop 的事件可用 `POST /events/replay` 重放。

由此，暖转接前后的合格片段接成**同一份记录**；DIALING 等待、CONSULT 两位顾问
私聊（咨询桥里没有来电腿）、挂机后的片段均判不合格，不进入回放。

### 6.2 授权轮次

- 来电**默认未授权**。`POST .../recording/consent` 开启一轮授权并返回授权编号；
  已有在录轮次时重复授权只返回原编号。每接待**至多一轮在录**，要开下一轮须先
  撤回当前轮。
- `POST .../recording/withdraw` 按编号撤回，**立即**让该编号下整个录制范围退出
  质检回放（包括已生成的回放记录）；撤回幂等，接待结束后仍可撤回、不能再授权。
- 通话中可再次授权，此后合格片段记入新一轮；撤回旧编号不影响新一轮，重送旧
  授权也不能恢复旧片段。授权与片段按实际生效先后匹配：授权接口确认后新接收
  的片段一定看得到本次决定（生效区间 `[granted_at, withdrawn_at)`，对照片段的
  模拟器接收时刻）。

### 6.3 质检回放接口

`GET /receptions/{id}/qa/replay`，本地演示用配置的 HTTP Basic 凭证
（环境变量 `QA_BASIC_USER` / `QA_BASIC_PASSWORD`，默认 `qa` / `qa-password`）：

- 仅返回**接收当时音路合格、且其授权轮次当前仍未撤回**的片段，按模拟器接收
  顺序排列；每条带 `speaker.role`（`caller`/`consultant`）与
  `speaker.consultant_id`，可区分来电人与**当时**的接待顾问（暖转接前后归属
  都正确，原顾问身份在腿历史表中保留）。
- 未授权片段、等待/私聊片段、已撤回内容均取不到；查询实时计算，撤回成功后的
  新请求立即反映撤回结果，服务重启、旧回报重放、同号重试都不会让旧内容重现。
- 没有任何媒体片段的历史接待返回 `record_available=false`、
  `reason="no_media_record"`；另有无授权（`not_authorized`）、全部撤回
  （`all_withdrawn`）、无授权范围内合格片段（`no_authorized_eligible_fragment`）
  等明确原因，`counts` 给出接收/合格/可见/扣留计数。

### 6.4 可复现用法

```bash
scripts/run_simulator.sh     # 终端 A：模拟器，:8100
scripts/run_controller.sh    # 终端 B：控制器，:8000

# 1) 受理并拿到接待号、两条腿
curl -s -X POST localhost:8000/receptions -H 'content-type: application/json' \
  -d '{"caller_phone":"13800001111","consultant_id":"c-alice"}'
# 2) 来电人授权
curl -s -X POST localhost:8000/receptions/<rid>/recording/consent
# 3) 片段交给模拟器（短文本 + 片段编号 + 说话腿）
curl -s -X POST localhost:8100/media/fragments -H 'content-type: application/json' \
  -d '{"reception_id":"<rid>","seq":1,"leg_id":"leg-<rid>-original","text":"您好"}'
# 4) 质检员凭凭证读回放
curl -s -u qa:qa-password localhost:8000/receptions/<rid>/qa/replay
# 5) 来电人按编号撤回，回放立即清空该轮范围
curl -s -X POST localhost:8000/receptions/<rid>/recording/withdraw \
  -H 'content-type: application/json' -d '{"consent_id":"<consent_id>"}'
```

端到端演示（真实 HTTP 双服务，含一次暖转接中的回放与撤回效果）：

```bash
.venv/bin/python -I scripts/demo_quality_recording.py
```

## 7. 模拟器 HTTP 接口与故障注入

所有命令经 `POST /commands`，body 为 `{command_id, type, params}`，命令类型：
`create_leg` / `answer_leg` / `reject_leg` / `disconnect_leg` / `bridge_legs` / `unbridge`。

- `GET /commands/{command_id}`：**凭命令号查询原结果**（响应丢失后的核清入口）。
- `GET /snapshot`：腿、桥接、PENDING 命令的真实状态。
- `POST /sim/hangup`：模拟真实电话侧挂机/掉线（会产生 `leg.disconnected` 事件）。
- `POST /sim/answer`：模拟来电人响铃中真实接听（腿进 ACTIVE，`leg.answered` 事件）。
- `POST /sim/reject`：模拟来电人响铃中**明确拒接**（仅 RINGING 可拒接，落
  DISCONNECTED 并产生 `leg.rejected` 事件，与物理掉线区分）。
- `GET /events` / `POST /events/replay`：查看 / 重放事件。
- `POST /media/fragments` / `GET /media/fragments`：媒体片段接收（当时音路判定）/ 台账查询。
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

## 8. 运行示例（真实 HTTP 子进程）

```bash
.venv/bin/python -I scripts/demo_warm_transfer_success.py
.venv/bin/python -I scripts/demo_dropped_response_then_hangup.py
.venv/bin/python -I scripts/demo_restart_reconcile.py
.venv/bin/python -I scripts/demo_quality_recording.py
.venv/bin/python -I scripts/demo_callback_queue.py
.venv/bin/python -I scripts/demo_prepaid_reception.py
```

### 8.1 一条成功的暖转接（`demo_warm_transfer_success.py` 摘要）

```
① 受理：stage=NONE，桥 [caller, original]，两腿 ACTIVE
② 发起转接：stage=DIALING，Bob=BUSY 但接任腿 RINGING，caller_waiting=true
③ Bob 接通：stage=CONSULT，接待桥已拆、咨询桥=[original, successor]，
   来电人不在任何顾问桥中（断言听不到私聊）
④ 正式交接：新桥 [caller, successor] 经快照确认后 stage=NONE，
   Bob 成为接待者，Alice 释放
⑤ Alice 可立即接待新来电（无两份接待冲突）
```

### 8.2 丢响应后来电先挂机（`demo_dropped_response_then_hangup.py` 摘要）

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

### 8.3 暖转接中的质检回放与撤回（`demo_quality_recording.py` 摘要）

```
① 未授权片段：音路合格也不进质检（reason=not_authorized）
② 授权后新片段进入回放，重复授权只返回同一编号
③ 暖转接：私聊/等待片段按当时音路判不合格；转接前后合格片段接成同一份记录，
   说话者区分来电人与当时接待顾问（Alice → Bob）
④ 同号重送不重复、同号异内容 409；按编号撤回后整轮范围立即退出回放
⑤ 再授权开新一轮，旧片段不复活；挂机后只能撤回不能再授权；
   质检接口无/错凭证均 401；无媒体记录的历史接待明确显示无可用记录
```

### 8.4 排队回呼（`demo_callback_queue.py` 摘要）

```
① 顾问全忙时登记回呼：QUEUED 不占席；同号同内容重试返回同一申请，
   内容冲突 409
② 顾问挂机释放后系统自动派发（无须重新提交），按编号升序选顾问并占席，
   模拟器产生真实响铃
③ 来电人接听：接待桥经快照确认后才发接待编号，该编号直接做暖转接+挂机
④ 撤销与拨号相遇返回 202 处理中，最终确认 CANCELLED；迟到接听不能建立接待
⑤ 响铃超时（4 秒）按写定截止时刻判未接通，清理电话资源并归还席位；
   同一顾问席位立即承接下一份申请并成功接通
⑥ 分组查询 queued/dialing/connected/not_connected
```

### 8.5 预付费接待（`demo_prepaid_reception.py` 摘要）

```
① 充值幂等（同号同内容返原结果，不同金额 409）
② 同一账户并发预留：4000ms + 1000ms ≤ 已购 6000ms；余额不足 409 且无电话腿
③ 暖转接：响铃继续计费，私聊暂停（用量几乎不增），交接后继续同一预留
④ 挂机结算：实际用量 + 退回 = 上限，退回未用时长
⑤ 控制器停摆时模拟器自行耗尽并切断音路；迟到桥接 422 拒绝
⑥ 结算只做一次，重复对账不重复扣费/退款；逐通显示结算状态
```

## 9. 测试

```bash
.venv/bin/python -m pytest
```

78 个集成测试在**单进程内挂载两个 ASGI 应用**，用自定义 transport 按 host 分发。
前 20 个覆盖：完整暖转接、单接待占用约束、禁止二次转接、拒绝/取消/腿中断恢复、
来电挂机清理、原顾问掉线终态、丢响应命令号核清、迟到回报不复活终态、事件重复
去重、事件丢弃靠快照收敛、明确失败落账、delay 不丢命令、挂机与交接相遇、重启
续核等；`test_quality_recording.py` 的 21 个覆盖：默认未授权与历史无记录、授权
幂等、撤回即时生效与跨重启/重放保持、再授权新旧轮隔离、结束后禁授权可撤回、
片段号幂等与异内容拒绝、当时音路资格（私聊/等待/挂机/多桥歧义）、暖转接同记录
归属、事件 drop/duplicate 重放、模拟器重启结论不可变、质检凭证等；
`test_callback_queue.py` 的 19 个覆盖排队回呼：申请幂等与内容冲突、排队不占席、
最早受理派发与顾问升序选择、暂时无顾问保留排位、真实响铃/接听后音路确认才发
接待号（接待号可暖转接/挂机）、明确拒接/物理掉线/拨号失败/响铃超时分类收尾、
截止时刻重启不延长、排队/拨号中撤销及竞争 202、取消后迟到接听不能建接待、
已接通撤销返接待号、分组查询、丢响应同号续做（最多拨号一次）、重复拒接去重、
迟到结果不释放他人席位、控制器与模拟器分别重启后核清在途回呼、超时后席位复用。
`test_prepaid_reception.py` 的 18 个覆盖预付费：充值/接待请求号幂等与互串冲突、
并发预留不超已购时长、席位占用与余额不足拒绝且无痕迹、充值不提高已受理上限、
暖转接响铃继续/私聊暂停/交接后继续同一预留、取消转接恢复计费、片段与回报
时间不影响计费、耗尽自停与迟到桥接拒绝、耗尽后无合格片段、控制器停摆后
恢复结算且不重复扣费、只退未用时长、未通话退全部、模拟器停机计入停机期间
最多计到耗尽、停机前暂停则继续暂停、控制器重启后完成结算且不重复扣费、
联系不到模拟器时保留预留待确认、模拟器拒绝登记时受理回滚、普通接待与排队
回呼不纳入预付费。

## 10. 目录结构

```
simulator/            电话模拟器（独立 SQLite）
  store.py            腿/桥接/命令/事件/媒体片段/预付费账户与腿/kv 表
  service.py          原语（含明确拒接 reject_leg）、幂等命令台账、事件队列、
                      片段接收与音路判定、显式失败落账、后台 worker
  prepaid.py          预付费计费引擎：按真实音路累计、耗尽自停、重启恢复
  client.py           控制器侧客户端（区分 success/failed/unknown，事件回查）
  app.py              FastAPI 路由、故障注入、/sim/answer 与 /sim/reject
controller/           通话控制后端（独立 SQLite）
  common.py           共享异常（Conflict/NotFound/SimUnavailable）与时间工具
  db.py               顾问/接待/命令台账/事件去重/授权轮次/片段/腿历史/
                      回呼申请/回呼信号表/预付费账户与请求幂等表
  ids.py              确定性命令号与授权编号派生
  service.py          暖转接状态机 + 对账收敛（编排回呼与预付费收敛）+ 授权轮次 +
                      片段入账 + 质检回放
  callbacks.py        排队回呼状态机：派发占席、拨号/响铃超时、撤销竞争、
                      音路确认建接待、未接通清理与席位归还
  prepaid.py          预付费账户/请求幂等/受理预留/结算编排
  app.py              FastAPI 路由（含质检 Basic 凭证、回呼接口、预付费接口）
tests/                双 ASGI 进程内集成测试（含双服务分别重启夹具）
scripts/              启动脚本与六条端到端运行示例（含 demo_prepaid_reception.py）
```
