# 文物运输找平演练后端

一套只做请求模拟、不接设备的 Python + SQLite 后端。台面有多个支点，每个支点由
一个**独立进程**的现场站控制；现场站与调度台**各用自己的数据库文件**，两者只通过
HTTP 交换消息。

- 调度台：登记支点与高度差约束，签发/收回许可，投递消息，汇总各站回报。
- 现场站：只凭本地记录判断升降是否合法，离线也能反复微调，恢复后补报。

## 快速开始

```bash
python3 --version          # 需要 3.10+（仅用标准库）
python3 -m unittest discover -s tests   # 50 个测试，约 90 秒
python3 -m leveling.demo                # 一键演示三个场景，约 2 秒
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

### 现场站

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/station` | 当前高度、许可副本、事件台账、未回报事件 |
| POST | `/station/claim` | `{op_id, permit_no}` 领取许可 |
| POST | `/station/move` | `{op_id, target_h, permit_no?}` 本地升降；越界 `409 outside_license` |
| POST | `/station/sync` | 主动补推未回报事件 |
| POST | `/station/config` | `{dispatch_url?, public_url?}` 运行中换地址 |
| POST | `/messages` | 接收调度台消息（签发/缩短/结束），按消息号幂等 |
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

## 演练场景（`python -m leveling.demo`）

1. **失联微调**：A 领取 [5,15] 后链路全断，本地面板把高度 10 → 8 → 6 → 12；
   调度台仍只看到核实高度 10，并按 [5,15] 占用行程（B 申请 [4,16] 被拒）。
   恢复后 A 补报，核实高度更新为 12。
2. **收回未确认**：A 再次失联时要求结束许可；未办结前占用仍是 [5,15]，
   B 申请侵入性的 [5,16] 被 `constraint_conflict` 拒绝，而不越界的 [9,11] 可即时办成。
3. **确认后释放**：A 恢复并回报结束，调度台收到持久确认后把 A 按 12 处理、
   释放全部行程；B 原先被拒的申请换成 [6,10] 即可获准，无需暂停其他站。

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
  station_store.py    现场站表结构（含调姿指令台账）
  station.py          现场站服务（含 adj_move 本地持久幂等执行）
  demo.py             三场景演示
  cli.py / web.py / client.py / repump.py
```

每个进程只打开自己的库；两库之间没有任何直接读写。调度台锁内完成“读区间—判冲突—
落许可—入队”整段事务，因此并发签发不会互相穿插。
