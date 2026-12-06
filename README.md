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
```

## 文件结构

```
leveling/
  model.py            区间数学与输入校验
  store.py            SQLite 连接/事务
  ops.py              操作号幂等簿
  dispatch_store.py   调度台表结构与区间判定
  dispatch.py         调度台服务
  station_store.py    现场站表结构
  station.py          现场站服务
  demo.py             三场景演示
  cli.py / web.py / client.py / repump.py
```

每个进程只打开自己的库；两库之间没有任何直接读写。调度台锁内完成“读区间—判冲突—
落许可—入队”整段事务，因此并发签发不会互相穿插。
