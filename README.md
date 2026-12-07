# 文物运输找平演练后端

一套只做请求模拟、不接设备的 Python + SQLite 后端。台面有多个支点，每个支点由
一个**独立进程**的现场站控制；现场站与调度台**各用自己的数据库文件**，两者只通过
HTTP 交换消息。

- 调度台：登记支点与高度差约束，签发/收回许可，投递消息，汇总各站回报。
- 现场站：只凭本地记录判断升降是否合法，离线也能反复微调，恢复后补报。
- 控制权交接：两台调度台各用各的库，按带代次（epoch）的幂等协议交接整台托台；
  接收台确认、前置结清、交接期冻结、取消/提交唯一终局、重启重试收敛，
  旧控制期间的迟到消息按代次隔离。详见下文「整台托台控制权交接」。

## 快速开始

```bash
python3 --version          # 需要 3.10+（仅用标准库）
python3 -m unittest discover -s tests   # 91 个测试，约 7 分钟
python3 -m leveling.demo                # 一键演示三个场景，约 2 秒
python3 -m leveling.handover_demo       # 双调度台交接全流程演示，约 5 秒
python3 -m leveling.power_demo          # 备用供电演练：交还确认丢失/调姿回退，约 5 秒
```

单进程手动起一套（调度台 18080，A 站 18081）：

```bash
python3 -m leveling.cli dispatch --database data/dispatch.sqlite3 --port 18080
python3 -m leveling.cli station  --database data/station-A.sqlite3 --port 18081 \
        --public-url http://127.0.0.1:18081
```

`python -m leveling.cli ...` 会打印自己的 `role/database/url`；调度台重启后再跑
`python -m leveling.repump --url http://127.0.0.1:18080` 可反复重发队列里未送达的消息。

## 初始登记

```bash
curl -s localhost:18080/supports -X POST -H 'Content-Type: application/json' -d '{
  "op_id": "init",
  "supports": [
    {"code":"A","machine_lo":0,"machine_hi":20,"initial_h":10,"url":"http://127.0.0.1:18081"},
    {"code":"B","machine_lo":0,"machine_hi":20,"initial_h":10,"url":"http://127.0.0.1:18082"}
  ],
  "constraints": [{"a":"A","b":"B","max_diff":6}]
}'
# 站端把本地库对到这个初始高度（演练/换库用；正常重启不要调用）
curl -s localhost:18081/station/reinit -X POST -H 'Content-Type: application/json' \
     -d '{"support":"A","dispatch_url":"http://127.0.0.1:18080","h":10}'
```

同一 `op_id` 重送返回原结果；内容不同则 `409 op_id_conflict`。

## 核心规则与实现要点

**许可 = 一段闭区间行程。** 签发要求：区间落在机械限位内、包含该点确认高度、
该点当前没有未结束的许可。许可一经签出，即使站端还没回领取回执，也按它**可能已被
用到**办理。

**高度差安全判定只在区间上做。** 对受约束的两点 a、b，已知 a 可能落在 `[la,ha]`、
b 可能落在 `[lb,hb]`，则任意取值下高度差绝对值的最大值为

```
max(|la-hb|, |lb-ha|)
```

若它不超过限值即可签发。这覆盖了“两台站以任意顺序、是否同时移动”的所有可能，
因此**不需要等无关站回复**，离线站也照常占用行程。拒绝时返回 `constraint_conflict`
并列出冲突的一对支点、限值与最坏可能差值；其他拒绝码见下表。

**站端合法性只看本地。** 站端领取后在本地闭区间内自由升降，一次只接受站端自己
按受理顺序派发的本地事件号；目标越界返回 `409 outside_license`（含 `bounds`），
高度不变。缩短/结束消息与本地升降同时到达时，以站端受理先后为准：先到的结束会让
其后的升降返回 `409 no_license`，先到的升降会改变结束确认时报告的高度。

**缩短。** 调度员只能申请现有许可内的一段 `[keep_lo, keep_hi]`。站端只有在**实际
高度落在保留区间内**才确认；否则拒绝并保留原许可原边界。
确认到达前，调度台仍按原区间占用——所以邻站不能借这段行程。
确认到达后占用立即收敛为保留区间，多出来的行程马上可以签给别的支点。

**结束。** 站端确认已停用旧许可并报告停住高度。确认（`end_ack`）持久写入调度台库后，
该点按这个确定高度处理，原行程全部释放；未确认前，哪怕重发申请也只停留在 `pending`。

**消息乱序/重送。** 调度台给每个站分配单调 `send_seq`。站端：
- 同一消息号重送：回放原结果；内容不同：`409 op_id_conflict`；
- 迟到的旧签发（`send_seq` 比已生效许可小）：`stale`，不会顶掉新许可；
- 迟到的旧收回（`send_seq` 比已受理的小）：`stale`，不会把行程扩回去；
- 站端每条动作都进本地台账，回报按 `event_id` 去重。调度台对 `event_id` 只前进不后退：
  迟到的真实动作仍入档可查，但不能让当前高度倒退或改动后发许可。
  （`claim` 事件只能把 `issued` 推到 `active`，不会重开已结束的许可。）

**重启。** 双方各只有自己的库；未送达的消息和未办结的收回留在调度台表里，重发即可。
站端重启后保留本地高度、许可副本与未回报台账，重新上线时自动补推。

**同一个操作号。** 首次执行即持久化结果；重送返回原结果并标记 `replayed`；
改内容拒绝。不管是许可还是收回，重发都**不会**产生第二份操作。

## HTTP 接口

### 调度台

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/supports` | `{op_id, supports:[{code, machine_lo, machine_hi, initial_h, url?}], constraints:[{a,b,max_diff}]}` 登记 |
| GET | `/supports` `/supports/{code}` | 各支点摘要 |
| POST | `/licenses` | `{op_id, support, lo, hi}` 签发闭区间许可 |
| GET | `/licenses` `/licenses/{permit}/status` | 许可列表 / 单个许可（含未办结操作） |
| POST | `/licenses/{permit}` | `{op_id, mode:"shorten", keep_lo, keep_hi}` 或 `{op_id, mode:"end"}`；返回 `202 pending` |
| POST | `/reports` | 站端回报：`{station, url?, events:[...]}`；按 `event_id` 幂等，返回 `acknowledged` |
| POST | `/messages` | 重发队列里未送达的消息；`{station?}` 可限定 |
| GET | `/inbox` | 出站消息（含状态、失败原因） |
| GET | `/events` | 已收到的全部升降/收回记录 |
| GET | `/state` | 汇总：每站最后核实高度、可新签发区间、许可剩余、未办结收回、升降记录 |
| GET | `/ops/{op_id}` | 按操作号查回原结果（含最新许可状态） |
| POST | `/redirect` | `{op_id, station, url}` 换站端地址（重启/换端口后） |
| POST | `/adjustments` | 开工调姿单（见下节）；无安全路径返回 `409 no_safe_path`，空计划立即 `200` |
| GET | `/adjustments` `/adjustments/{job_id}` | 调姿单列表 / 单张进度（计划、在途、已确认、回退） |
| POST | `/adjustments/{job_id}/abort` | `{op_id}` 值班员中止，结清在途动作后安全回退到开工姿态 |
| POST | `/adjustments/{job_id}/retry` | 等待/重试投递并接续推进；不猜结果、幂等 |
| POST | `/power-drill/start` | `{op_id, total, cradle_id?}` 普通许可与调姿单全部结清后开一轮备用供电演练，登记总电量 |
| GET | `/power-drill` | 当前进行中轮次的四桶电量核算、分站占用、待结算拨款/交还/作业 |
| GET | `/power-drill/rounds` `/power-drill/rounds/{round_id}` | 全部轮次 / 单轮完整台账 |
| POST | `/power-drill/grants` | `{op_id, station, amount, round_id?}` 给某站拨出或追加电量；拨出即占，余额不足 `409 power_insufficient` |
| POST | `/power-drill/returns` | `{op_id, station, amount?, round_id?}` 要求站交还尚未用完的电量（省略 amount=全部）；`202 pending`，交还确认入库才释放 |
| POST | `/power-drill/end` | `{op_id, round_id?}` 许可/调姿/站端电量/交还确认全部结清后结束本轮，恢复原接口用法 |
| POST | `/power-drill/retry` | `{round_id?}` 重投未送达的演练消息、逐站 `/station/sync` 催补报、推进在途作业；幂等 |
| GET | `/desk` | 本台身份（`desk_id/name/url`）与各托台当前代次/控制归属 |
| POST | `/handovers` | `{op_id, receiver_url, receiver_id?, receiver_name?, cradle_id?}` 发起整台托台交接（202） |
| GET | `/handovers` `/handovers/{id}` | 交接单列表 / 单张进度（状态、双方、清单、站端切换结果） |
| POST | `/handovers/{id}/accept` | 接收台值班员确认接收（接收台须确认） |
| POST | `/handovers/{id}/commit` | 交出台提交 cutover；确认丢失时返回 202 `unknown`，可 retry 收敛 |
| POST | `/handovers/{id}/cancel` | `{op_id, reason?}` 值班员取消未办结交接；与提交竞争只产生一个终局 |
| POST | `/handovers/{id}/retry` | 重启/丢消息后按本地状态重投当前协议消息并向对端对账，幂等 |
| POST | `/handovers/peer/offer\|accepted\|commit\|cancel`、GET `/handovers/peer/status/{id}` | 两台调度台之间的交接协议端点（幂等，可乱序/延迟/重复） |

### 现场站

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/station` | 当前高度、许可副本、事件台账、未回报事件 |
| POST | `/station/claim` | `{op_id, permit_no}` 领取许可 |
| POST | `/station/move` | `{op_id, target_h, permit_no?}` 本地升降；越界 `409 outside_license` |
| POST | `/station/sync` | 主动补推未回报事件 |
| POST | `/station/config` | `{dispatch_url?, public_url?, control_epoch?, controller_desk_id?, cradle_id?}` 运行中换地址；交接 cutover 用后三个字段切换控制代次 |
| GET | `/station/power` | 本站各演练轮的已拨/已确认交还/已实耗/当前可用余额、每笔拨款与交还台账 |
| POST | `/messages` | 接收调度台消息（签发/缩短/结束/调姿/演练 `power_round_begin|power_grant|power_return|power_round_end`），按消息号幂等 |
| GET | `/messages` `/events` | 本地入站记录 / 本地动作台账 |
| GET | `/ops/{op_id}` | 按操作号查回本地结果 |

### 主要错误码

| 码 | 含义 |
| --- | --- |
| `outside_machine_range` | 区间超出机械限位 |
| `confirmed_outside_license` | 许可区间不含该点确认高度 |
| `license_open` | 该点已有未结束许可 |
| `constraint_conflict` | 高度差约束不成立（附冲突点、限值、最坏差值） |
| `license_closed` / `stale_permit` | 许可已结束或回报已过期 |
| `outside_license`（站端） | 目标不在本地许可区间，高度不变 |
| `recall_pending` / `op_id_conflict` | 已有未办结收回 / 同一操作号内容不一致 |
| `keep_outside_license` | 保留区间不在现有许可内 |
| `no_safe_path` | 调姿目标无安全路径（附 `reason` 与冲突细节，不移动任何支点） |
| `adjustment_active` / `adjustment_failed_open` | 已有作业在跑 / 上一张失败单尚未中止回退 |
| `adjustment_frozen` | 作业期间该支点或差高限制被冻结，不能新签许可/改约束 |
| `state_space_too_large` | 参与点整数高度组合数超过十万 |
| `unknown_adjustment` | 调姿单不存在 |
| `handover_not_settled` | 交接前置不满足：仍有未结束许可或未完成/未复位的调姿单（附清单） |
| `handover_in_progress` | 该托台已有未终局交接，期间暂停新签发/调姿/配置变更 |
| `control_not_held` | 本台不是该托台当前控制台（成功交接后旧台的一切变更被拒） |
| `receiver_not_accepted` | 接收台尚未确认接收，不能提交交接 |
| `handover_terminal` / `handover_cancel_pending` | 交接已终局（须另办一次才能交回）/ 取消仲裁在途 |
| `unknown_handover` / `manifest_hash_mismatch` / `handover_conflict` | 交接单不存在 / 清单哈希不符 / 同一交接号内容冲突 |
| `stale_epoch`（站端） | 迟到消息属于更早控制代次，站端不执行、不改状态 |
| `attributed_past_period`（调度台回报回执） | 旧控制期间回报已入档归属，未改动当前高度/许可/作业 |
| `drill_not_settled` | 开轮或结束演练前置不满足：仍有未结束许可、未终态作业、待确认交还或站端未结清电量（`details.problems` 附清单） |
| `power_drill_active` | 该托台已有进行中的演练；演练期间发起/接收交接被拒，须先结清并结束演练 |
| `no_active_drill` / `power_round_ended` | 当前没有进行中的演练轮 / 指定轮次已结束，不能拨款或交还 |
| `power_insufficient`（调度台） | 本轮可立即分配余额不足（拨款额或调姿预留额）；拨款不落、调姿不开工，`details` 附 `allocatable/required/accounting` |
| `power_exhausted`（站端） | 本站该轮剩余电量不足以支付本次升降的 `|目标-当前|`；拒绝动作、高度不变（原地变化 0 不耗电） |

## 调姿作业（整体改高度）

找平后调度员可让若干**支点整体调到另一组高度**。调度台在参与点的整数联合
状态空间里用 BFS 求**动作数最少**的安全方案并实际驱动现场站执行；同样短的
方案按固定次序任选一个。

### 开工

```bash
curl -s localhost:18080/adjustments -X POST -H 'Content-Type: application/json' -d '{
  "op_id": "adj-1",
  "max_step": 1,
  "points": [
    {"support": "A", "target_h": 12},
    {"support": "B", "target_h": 12, "max_step": 2}
  ]
}'
```

- `max_step` 可全局给，也可在每个点上覆盖；必须是正整数，每个动作步长非零且不超该点上限。
- 参与点必须**已初始化、没有未结束的普通许可**，以调度台**已确认高度**开工。
- 规划在开工时一次完成并**冻结机械限位与差高限制**。未参与点只在各自既有许可的
  占用区间（开工快照）内活动，区间只会因缩短/结束而变小，因此按快照判定即覆盖
  它们任意时刻的任意高度，**无需联系这些站**；已签出但领取未确认的行程同样计入。
- 参与点机械区间内整数高度组合数超过**十万**拒绝规划；没有安全路径时返回
  `409 no_safe_path`，说明原因（`target_not_safe` / `start_not_safe` /
  `outside_machine_range` / `unreachable` 等），**不移动任何支点**。
- 同一时间只运行一张调姿单。作业期间参与点及与它们有**直接差高限制**的点不能
  新签普通许可（`409 adjustment_frozen`），其他点照常使用原接口；未参与点仍可在
  原许可内自行升降。

### 执行与“一次只有一个动作在途”

每个动作是一条 `adj_move` 消息（带作业内单调 `cmd_seq`），现场站在本地持久、
幂等执行：同一指令号重送回放原结果、**绝不重复升降**；更晚动作已受理时旧动作
判 `stale`；步长越界、机械越界、开工高度不符都拒绝并保持原地，回报 `adj_reject`。

调度台只有在某动作的持久确认（`adj_move` 事件）入账后才推进下一个动作，因此
任何时刻至多一个动作可能在途。现场站不可达或确认丢失时只能**等待和重试**
（`POST /adjustments/{job_id}/retry` 或 `POST /messages`），不靠超时猜结果。
双方重启后凭各自库里的作业/指令/事件台账接着执行。

### 查询进度

`GET /adjustments/{job_id}` 的 `steps` 给出每个动作的 `phase`（`forward`/
`rollback`）与 `state`：

- `planned`：还在计划里、未发出；
- `inflight`：已发出、**结果未知**（调度台不猜）；
- `confirmed`：现场站已持久完成并确认；
- `canceled` / `rejected`：中止时未开始而取消 / 站端拒绝。

`counts` 汇总四类数量，`confirmed_heights` 是按确认动作推演出的当前姿态，
`back_at_start` 表示是否已回到开工姿态，`status` 为
`executing / aborting / rolling_back / failed / completed / aborted`。

### 中止与安全回退

```bash
curl -s localhost:18080/adjustments/A-xxxx/abort -X POST \
     -H 'Content-Type: application/json' -d '{"op_id": "abort-1"}'
```

受理后不再发新的前进动作；**已发出或可能已发出的在途动作仍按实际结果结清**。
结清后把已确认的前进动作**逆序回放**回开工姿态（回退走的都是经过的安全状态，
沿用同样的步长与安全边界），所有参与点都确认回到开工高度后才结束中止（`aborted`）
并解除占用。回退期间同样一次只有一个动作在途。站端拒绝会让作业进入 `failed`
并保持冻结，值班员中止后按同一回退流程收场。作业结束后普通许可按**最后确认的
作业高度**办理。

## 备用供电演练（库房停电演练）

库房停电演练时，同一台托台的各支点共用一组备用电池；现场站与调度台之间的网络
也可能中断。系统在原有许可/调姿/交接体系上增加**按轮次（round）隔离的电量账**：
仍然只模拟升降与耗电，不接设备。演练是调度台库内的一等业务对象，与既有状态机
共用同一套 SQLite 事务、消息队列、`event_id` 去重与操作号幂等机制。

### 生命周期与前置

1. **开轮** `POST /power-drill/start {op_id, total}`：仅当当前控制台掌握该托台、
   没有未终局交接，且**所有普通许可都已结清**（无 `issued/active/closing/shortened`
   许可）、**所有调姿单都已终态**（无 `executing/aborting/rolling_back/failed`）时
   才能开启；否则 `409 drill_not_settled` 并列出未结清单。`total` 为正整数总电量，
   轮次号 `PD-<digest>` 由台号/托台/操作号确定，同一 `op_id` 重放返回同一轮。
   开轮时向各站入队一条 `power_round_begin`（含 `round_id/total`），站端据此建立
   本轮本地账并把该轮置为当前演练轮；消息丢失可由 `/messages` 或
   `/power-drill/retry` 重投。
2. **拨款/追加** `POST /power-drill/grants {op_id, station, amount}`：从调度台
   **可立即分配余额**拨给指定站，可对同一站多次追加。拨款在调度台事务内落账，
   **拨出即计入该站占用**（即使拨款消息还没送到站、站已断线）；余额不足返回
   `409 power_insufficient`，拨款操作不生效。拨款消息 `power_grant` 经既有队列
   投递，站端按消息号幂等入账并增加本地额度。
3. **交还** `POST /power-drill/returns {op_id, station, amount?}`：调度台要求站端
   交还尚未用完的电量（`amount` 省略或为 0 表示全部；给定时是期望上限）。
   站端在本地事务内按**受理瞬间实际未用电量**
   `已拨 − 已确认交还 − 本轮升降实耗` 确定 `returned = min(请求量, 实际未用)`，
   写入交还台账、扣减本地余额，并产生 `power_return_ack` 事件经 `/reports` 回报。
   调度台只有在该确认事件**持久入库**后才把交还单从 `pending` 置为 `accepted`、
   把相应电量放回可分配余额。**交还请求未送达、确认丢失、站断线、或站端“升回原
   高度”都不会提前恢复可分配电量**——升回原高度的反向动作照样按变化量耗电，
   不存在返还。
4. **结束** `POST /power-drill/end {op_id}`：要求普通许可全部 closed、调姿全部
   终态、没有 `pending` 交还、且分站占用合计为 0（即每站拨款都已转化为“已确认
   实耗”或“已确认交还”，含未回报实耗被交还量覆盖后仍需补报入账的情形）。
   满足后本轮 `ended`，向各站广播 `power_round_end` 清除站端演练上下文，
   原接口用法（升降只受行程许可约束）恢复；此后才能办理整台托台交接。
   演练期间 `POST /handovers`、接收台 `accept/commit` 都会被
   `409 power_drill_active` 拒绝；演练中 `GET /state`、`/licenses`、
   `/adjustments` 等原有查询照常可用。

### 电量计费与四桶核算

- 每次**实际升降**的整数耗电 = `|to_h − from_h|`：原地（变化 0）不耗电，
  反向升降照常耗电。普通升降在**站端受理时**同时校验原行程许可区间与本站该轮
  剩余额度，越界或许可非法仍返回原有错误码，电量不足返回
  `409 power_exhausted`（高度不变）。
- 调度台对每条首次入档的升降事件（普通 `move` 与调姿 `adj_move`）写一条
  `power_energy_charges`，唯一键 `(station, event_id)` 与 `station_logs` 去重
  同源；同一操作号重放、报告重发、进程重启都不会二次扣费。
- `GET /power-drill` 的 `accounting` 严格满足守恒：

```
total = allocatable(可立即分配)
      + confirmed_consumed(已确认实耗：普通 + 调姿)
      + occupied_at_stations(仍在站端占用：拨款 − 已确认交还 − 已确认普通实耗)
      + occupied_by_jobs(作业预留仍占用：预留 − 作业已确认实耗，未释放部分)
```

  视图还给出 `stations[]`（每站 granted/returned/consumed/held 与拨款、交还
  明细）、`jobs[]`（预留/实耗/剩余占用/是否释放）以及 `pending`：
  `grants`（消息尚未送达的拨款）、`returns`（等待生效确认的交还）、
  `jobs`（未终态作业）。`GET /supports/{code}` 的 `power` 字段与
  `GET /station/power` 分别给出调度台侧与站端侧的分站账。

### 调姿单的电量预留（安全规则不变）

调姿仍走原有 BFS 最少动作、区间安全、串行在途、中止逆序回退全套规则；演练轮
进行中，开工额外过一道电量闸门：

- 设所选正向方案各动作绝对变化量之和为 `F`（走到终点的用量）。
- 开工预留 `required = 2F`：`F` 覆盖走到终点；另一个 `F` 覆盖“任意时刻中止、
  结清可能已执行的在途动作后，把已确认前进动作逆序回放”的最坏回退耗量
  （已执行前缀 `P ≤ F`，前进+回退分支峰值 `2P ≤ 2F`）。
- 预留只从调度台 `allocatable` 中扣，**不挪用各站普通拨款额度**；
  `required > allocatable` 时返回 `409 power_insufficient`，**不开工、不落作业**
  （同操作号重放同一结论）。
- 开工后作业预留是受保护占用：新的普通拨款只能使用预留之外的余额。作业动作的
  实耗在确认事件入账时从该预留中扣记本轮；作业成功完工或中止并确认回到开工
  姿态后，预留中未实耗的部分立即释放回 `allocatable`，**实耗仍记在本轮**。
- 未开演练轮时调姿行为与旧版本完全一致（不做任何电量约束），既有测试不受影响。

### 可靠性：重启、乱序、确认丢失

- 调度台与站端各自的电量表都在自己的 SQLite 库；轮次、拨款、交还、扣费、
  作业预留全部持久化。双方进程重启后凭库内台账与既有消息/指令队列继续，
  `POST /power-drill/retry`、`POST /messages`、站端 `/station/sync`、
  `POST /adjustments/{id}/retry` 都是幂等收敛手段，不靠超时猜结果。
- 所有演练操作走 `op_log` 操作号簿（同一 `op_id` + 同内容回放原结果，
  内容冲突 `409 op_id_conflict`）；站端消息身份带代次与类型前缀，
  拨款/交还消息按消息号幂等；扣费按 `(station, event_id)` 唯一。
- 每条扣费/返还都带 `round_id`：即使旧轮迟到事件与新一轮并存，也只计入它
  所属轮次，**不会把前一轮扣费记入新一轮**。

### HTTP 走查

```bash
# 1) 前置：普通许可与调姿已结清（全新登记的托台天然满足）
curl -s localhost:18080/power-drill/start -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"drill-1", "total":10}'
RID=$(curl -s localhost:18080/power-drill | python3 -c 'import sys,json;print(json.load(sys.stdin)["drill"]["round_id"])')

# 2) 给 A 拨 10（A 已有有效行程许可并领取）
curl -s localhost:18080/power-drill/grants -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"grant-A", "station":"A", "amount":10}'
# 断线的 A 站凭本地额度继续微调（站端直接受理，离线可反复调）
curl -s localhost:18081/station/move -X POST -H 'Content-Type: application/json' \
     -d '{"op_id":"offline-1","target_h":12,"permit_no":"P-A-..."}'

# 3) 要求 A 交还全部未用；确认回来前该 8（示例）仍占在 A
curl -s localhost:18080/power-drill/returns -X POST -H 'Content-Type: application/json' \
     -d '{"op_id":"return-A","station":"A"}'
curl -s localhost:18080/power-drill            # 看 accounting/pending.returns
# 确认丢失时，给 B 拨同一笔会被拒：
curl -s localhost:18080/power-drill/grants -X POST -H 'Content-Type: application/json' \
     -d '{"op_id":"grant-B-blocked","station":"B","amount":8}'   # 409 power_insufficient
# 恢复链路后催补报/重发，交还确认入库，8 才回到 allocatable：
curl -s localhost:18080/power-drill/retry -X POST -H 'Content-Type: application/json' -d '{}'
curl -s localhost:18081/station/sync -X POST -H 'Content-Type: application/json' -d '{}'
curl -s localhost:18080/power-drill/grants -X POST -H 'Content-Type: application/json' \
     -d '{"op_id":"grant-B","station":"B","amount":8}'

# 4) 演练中开调姿：电量闸门自动预留 2F（见上）
curl -s localhost:18080/adjustments -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"adj-drill", "max_step":1,
  "points":[{"support":"A","target_h":14}]}'
# 中止后系统结清在途动作并逆序回退；作业终态后余量自动回到本轮可分配余额

# 5) 结清所有普通许可（end 确认）与作业后结束演练，再办交接
curl -s localhost:18080/power-drill/end -X POST -H 'Content-Type: application/json' \
     -d '{"op_id":"end-drill-1"}'
```

### 两个必演场景（自动化测试与一键演示）

- **交还确认丢失，其他站不能花同一笔电**：
  `tests/test_power_drill.py::test_lost_return_ack_keeps_energy_locked_until_confirmation`
  用 `FaultRelay` 丢弃携带 `power_return_ack` 的 `/reports` 请求：A 已本地交还 8、
  余额为 0，但调度台 `allocatable=0`、交还单 `pending`，给 B 拨 8 得到
  `409 power_insufficient`；解除丢弃并 `/station/sync` 后确认入库，`allocatable=8`，
  B 随即拿到并花掉这 8。`python3 -m leveling.power_demo` 场景一现场打印全过程。
- **调姿动作已执行但回报未到，仍用预留电量完成中止回退**：
  `tests/test_power_drill.py::test_adjustment_abort_with_lost_report_uses_reserved_energy`
  （演示场景二）：总电量 6、方案 F=2 预留 4；第一条动作在 A 站持久执行
  12→13 后确认丢失，调度台视角预留完整、未扣费；中止并恢复链路后，逆序回退
  13→12 的耗电从预留中支付，作业 `aborted` 且 `back_at_start`，本轮实耗 2、
  可分配回到 4；更大的方案因预留 16 > 余额 4 被拒不开工。
- 真进程重启收敛见 `tests/test_power_cross_process.py`：CLI 起调度台+站，
  两边各重启一次后，轮次/拨款/交还台账不丢、重放不重复返还、已交还份额不可再花。

## 整台托台控制权交接（双调度台）

库房找平后的托台要交给装车区调度台继续操作。系统支持把**整台托台**（一组支点 +
差高约束 + 各现场站地址）在两台各自持有独立 SQLite 库的调度台之间交接；
**现场站沿用原进程和原数据库，不重新登记、不 reinit、不重置**。全程只模拟操作。

### 拓扑与代次（epoch）

- 每个调度台库里有 `cradles`（托台）与 `handovers`（交接单）表；托台有单调的
  `epoch`（控制代次）和 `i_control`（本台是否当前控制者）。初始控制台为 epoch 1；
  每成功交接一次 epoch +1（首次 A→B 确立 epoch 2，交回 A 确立 epoch 3，依此类推）。
- 交接清单 `manifest` 是新台的唯一配置来源：每个支点的**交接时确认高度、机械限位
  `[machine_lo, machine_hi]`、站址**，以及全部**差高约束 `(a,b,max_diff)`**，
  另带每站在旧台台账中的事件游标与清单哈希。新台据此继续签发普通许可、运行调姿。
- epoch 随每条调度台→站消息（`issue/release/end/adj_move` 的 `epoch/cradle_id/
  controller_desk_id`）和每个站端事件/回报流动。站端配置里保存 `control_epoch`；
  调度台回报入口按代次判定：
  - 当前控制者收到**本代次**事件 → 走原有许可/调姿状态机；
  - 更早代次的迟到回报 → 仍写入 `station_logs`（带 `control_epoch`，可在
    `GET /events`、`GET /state` 中按代次查询），回执
    `attributed_past_period`，**不改高度、不复活许可、不动作业**；
  - 站端收到 `epoch < control_epoch` 的迟到指令 → 直接 `stale_epoch`，不执行；
    同号许可在新代次被重新授权时按代次重建副本（旧台账保留在站端 events/messages
    与旧台库中）。
- 各台操作号（`op_id`）只在各自 `op_log` 内唯一，**两台可以用相同操作号**；
  站端线消息身份带代次前缀（`e<epoch>:<kind>:<op_id>`，调姿单号也带代次），
  因此不会在共享站台账里撞键；旧台已办操作永远能在**原台** `GET /ops/{op_id}` 查回。

### 交接状态机与“唯一终局”

交接单在交侧状态：`requested → accepted → committing → committed | canceled`
（取消时经过 `canceling`；提交确认未知时停在 `committing`）；在接收侧：
`offered → accepted → committed | canceled`。

1. **发起**：交出台 `POST /handovers`，先做前置检查——该托台所有许可必须是
   `closed/released`（即所有已签出许可都确认结束），所有调姿单必须终态
   （`completed` 或 `aborted` 确认复位；`failed` 须先中止回退）。不满足返回
   `409 handover_not_settled` 并列出未结许可/作业。落单后把 `offer`（含清单）
   推给接收台 `/handovers/peer/offer`，接收台落 `offered`。
2. **确认接收**：接收台值班员 `POST /handovers/{id}/accept`（接收台须确认），
   落 `accepted` 并回调交侧 `peer/accepted`；回调丢失时交侧 `retry` 重发 offer，
   接收台在 offer 响应里回放当前 `accepted`，同样收敛。
3. **提交 cutover**：交侧 `POST /handovers/{id}/commit`，把清单与新 epoch 发给
   接收台 `peer/commit`。接收台在**一个事务**内把清单装入自己的
   `equipment/constraints/station_runtime`、置自己为控制者、交接单 `committed`；
   提交后逐站调用 `/station/config`（切 `dispatch_url` 为本台、写 `control_epoch`）
   并 `/station/sync` 排空旧台账（旧代次事件被归档隔离）。站掉线只记录
   `activation` 失败项，可由 `POST /handovers/{id}/retry` 重切，不回滚交接。
4. **收敛**：交侧按 commit 响应（或 retry 重投，接收台按交接号幂等回放）置
   `committed`，并把自己的托台行改为 `i_control=0`。此后只有接收台能对该托台
   签发/收回/调姿/改配置；旧台所有变更返回 `409 control_not_held`，消息重发队列
   也跳过该托台（响应里的 `fenced`）。成功后旧台可以关机。
5. **取消竞争**：值班员 `POST /handovers/{id}/cancel`。取消与提交在接收台的
   同一把服务锁 + 事务上按到达顺序 CAS 仲裁，**只有一个终局**：
   - 接收台已 `committed` → 取消回执 `state=committed / cancel_accepted=false`，
     交侧收敛 `committed`（取消失败，交接成功）；
   - 接收台先 `canceled` → 迟到的 commit 得到 `canceled / commit_accepted=false`
     且不安装配置，交侧收敛 `canceled`，托台仍由交出台控制，可立即继续操作。
   - 提交响应/取消响应丢失时状态为“结果未知”，`retry` 幂等重投并对账，绝不靠超时猜。
6. **交回**：`committed/canceled` 都是终局，不能在原单上逆转；把托台交回原台
   必须由当前控制台用**新操作号另办一张交接**（epoch 再 +1）。

### HTTP 走查（两台调度台 + 两个现场站）

```bash
# 起两台调度台（各自库文件、稳定台号与对外 URL）
python3 -m leveling.cli dispatch --database data/d1.sqlite3 --port 18080 \
  --desk-id DESK-WAREHOUSE --desk-name 库房调度台 --public-url http://127.0.0.1:18080
python3 -m leveling.cli dispatch --database data/d2.sqlite3 --port 18090 \
  --desk-id DESK-LOADING --desk-name 装车区调度台 --public-url http://127.0.0.1:18090
# 现场站仍用原进程/原库（示例 A/B），启动方式不变
python3 -m leveling.cli station --database data/station-A.sqlite3 --port 18081 \
  --public-url http://127.0.0.1:18081
```

```bash
# d1 登记托台（一次性；交接本身不需要再登记）
curl -s localhost:18080/supports -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"init",
  "supports":[
    {"code":"A","machine_lo":0,"machine_hi":20,"initial_h":10,"url":"http://127.0.0.1:18081"},
    {"code":"B","machine_lo":0,"machine_hi":20,"initial_h":10,"url":"http://127.0.0.1:18082"}],
  "constraints":[{"a":"A","b":"B","max_diff":6}]}'

# 交接前把许可/作业结清（示例：结束 A 的许可）
curl -s localhost:18080/licenses/P-A-xxxx -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"end-a","mode":"end"}'
curl -s localhost:18080/ops/end-a        # 等到 status=accepted

# 1) d1 指定 d2 为接收台
curl -s localhost:18080/handovers -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"ho-1","receiver_url":"http://127.0.0.1:18090",
  "receiver_id":"DESK-LOADING","receiver_name":"装车区调度台"}'
# -> 202，记下手交接单 HO-xxxxxxxxxxxx

# 2) d2 查看到要约并由值班员确认接收
curl -s localhost:18090/handovers/HO-xxxxxxxxxxxx
curl -s localhost:18090/handovers/HO-xxxxxxxxxxxx/accept -X POST \
  -H 'Content-Type: application/json' -d '{"op_id":"accept-1"}'

# 3) d1 提交；若响应丢失，循环 retry 直到双方 committed
curl -s localhost:18080/handovers/HO-xxxxxxxxxxxx/commit -X POST \
  -H 'Content-Type: application/json' -d '{"op_id":"commit-1"}'
curl -s localhost:18080/handovers/HO-xxxxxxxxxxxx/retry -X POST -d '{}'
curl -s localhost:18090/handovers/HO-xxxxxxxxxxxx      # state=committed, epoch=2

# 4) 旧台可关机；d2 直接指挥原站（站端地址来自清单，回报地址已切到 d2）
curl -s localhost:18090/licenses -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"load-L1","support":"A","lo":10,"hi":12}'
curl -s localhost:18081/station/claim -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"claim-1","permit_no":"P-A-..."}'
curl -s localhost:18081/station/move -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"move-1","target_h":12,"permit_no":"P-A-..."}'
curl -s localhost:18090/adjustments -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"adj-load","max_step":1,"points":[{"support":"A","target_h":13}]}'

# 5) 交回原台：d1 用同库重启后，由 d2 另办一张交接（epoch=3）
curl -s localhost:18090/handovers -X POST -H 'Content-Type: application/json' -d '{
  "op_id":"ho-back","receiver_url":"http://127.0.0.1:18080",
  "receiver_id":"DESK-WAREHOUSE"}'
curl -s localhost:18080/handovers/HO-yyyy/accept -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"accept-back"}'
curl -s localhost:18090/handovers/HO-yyyy/commit -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"commit-back"}'

# 6) 值班员取消未办结交接（竞争恢复用）
curl -s localhost:18080/handovers/HO-zzz/cancel -X POST -H 'Content-Type: application/json' \
  -d '{"op_id":"cancel-1","reason":"调度员改期"}'
```

双方与现场站重启后：`GET /handovers/{id}` 查进度、`POST /handovers/{id}/retry`
续推；交接协议消息按 `msg_id/handover_id` 幂等，乱序到达时状态 CAS 保证收敛。

### 交接测试与演示

- `python3 -m leveling.handover_demo`：进程内双台 + 两站，演完整主线，含用故障中继
  丢弃提交确认、取消竞争仲裁、交回后迟到消息隔离（约 5 秒）。
- `tests/test_handover.py`（9 个用例）：前置结清与暂停闸门、完整 cutover 后旧台
  关机新台指挥许可+调姿、确认丢失 retry 收敛、提交/取消双向竞争、交回与迟到
  回报/指令代次隔离、双台重启收敛、相同操作号。
- `tests/test_handover_cross_process.py`：真起 5 个 CLI 进程（两调度台 + A/B 站），
  杀掉旧台进程后新台完成许可往返与调姿，旧台同库重启查账，再交回并验证迟到消息。
- `tests/handover_harness.py`：双台夹具与 `FaultRelay`（可丢请求/丢响应，确定性
  制造确认丢失与竞争）。

## 演练场景（`python -m leveling.demo`）

1. **失联微调**：A 领取 [5,15] 后链路全断，本地面板把高度 10 → 8 → 6 → 12；
   调度台仍只看到核实高度 10，并按 [5,15] 占用行程（B 申请 [4,16] 被拒）。
   恢复后 A 补报，核实高度更新为 12。
2. **收回未确认**：A 再次失联时要求结束许可；未办结前占用仍是 [5,15]，
   B 申请侵入性的 [5,16] 被 `constraint_conflict` 拒绝，而不越界的 [9,11] 可即时办成。
3. **确认后释放**：A 恢复并回报结束，调度台收到持久确认后把 A 按 12 处理、
   释放全部行程；B 原先被拒的申请换成 [6,10] 即可获准，无需暂停其他站。

备用供电演练（停电/断网 + 有限电池电量）另有一键演示
`python3 -m leveling.power_demo`，完整规则见下文
「备用供电演练（库房停电演练）」。

## 测试

```
tests/test_model.py          区间最坏差值的纯函数测试
tests/test_issuance.py       机械限位、确认高度、区间式高度差、幂等
tests/test_station.py        本地合法性、离线微调、缩短/结束确认、重启、迟到回报
tests/test_recall.py         收回确认的持久语义、重发、调度台重启、旧消息不复活行程
tests/test_protocol.py       只起调度台，模拟不守规矩/不可靠的站（乱序、越界、伪造确认）
tests/test_idempotency.py    站端消息重送去重与本地受理顺序
tests/test_state_view.py     调度台能看到的关键状态
tests/test_cross_process.py  真起 CLI 进程，验证独立库文件与进程重启
tests/test_planner.py        调姿规划器：最短动作、交错移动、区间安全、无解说明
tests/test_adjustment.py     调姿端到端：串行执行、冻结、失联中止回退、重启、幂等
tests/test_handover.py       双调度台交接：前置结清、暂停闸门、cutover、确认丢失、
                             取消竞争、交回、代次隔离、重启收敛、相同操作号
tests/test_handover_cross_process.py  真 CLI 进程：旧台关机后新台指挥站端、交回与迟到消息
tests/test_power_drill.py    备用供电演练：开轮结清前置、四桶守恒、站端额度闸门、
                             交还确认丢失锁电、调姿 2F 预留与丢报中止回退、
                             多站独立、交接闸门、调度台重启幂等
tests/test_power_cross_process.py  真 CLI 进程：演练台账在调度台/站端双双重启后收敛
tests/handover_harness.py    交接测试夹具（双台各自 SQLite + 故障中继 FaultRelay）
tests/harness.py             单调度台+多站进程内 HTTP 夹具（独立 SQLite 文件）
```

## 文件结构

```
leveling/
  model.py            区间数学与输入校验
  planner.py          调姿最短安全路径规划（整数联合状态空间 BFS，纯函数）
  store.py            SQLite 连接/事务
  ops.py              操作号幂等簿
  dispatch_store.py   调度台表结构与区间判定（含调姿单/步骤表）
  dispatch.py         调度台服务（含调姿状态机、中止回退）
  station_store.py    现场站表结构（含调姿指令台账、控制代次列）
  station.py          现场站服务（含 adj_move 本地持久幂等执行、epoch 代次闸门）
  handover_store.py   交接表结构/迁移：desk_meta、cradles、handovers、handover_msgs
  handover.py         交接控制器：双方协议状态机、清单装台、站端切换、控制闸门与代次隔离
  power_store.py      备用供电演练表结构（双方库）与四桶守恒/站端余额纯计算
  power.py            演练控制器：开轮/拨款/交还/结束/重试路由、核算视图、
                      事件扣费与调姿预留/释放钩子、交接演练闸门
  power_demo.py       备用供电演练一键演示（丢交还确认 + 丢调姿回报回退，含故障中继）
  handover_demo.py    双调度台交接一键演示（含丢确认/取消竞争/交回迟到消息）
  demo.py             三场景演示
  cli.py / web.py / client.py / repump.py
```

每个进程只打开自己的库；两库之间没有任何直接读写。调度台锁内完成“读区间—判冲突—
落许可—入队”整段事务，因此并发签发不会互相穿插。
