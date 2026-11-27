# 图块传输 API（UDP 中继 + 隧道降档自适应 + 首次超时诊断）

隧道上限调小后超限 UDP 包会被静默丢弃。本系统让测绘终端把正在传的图块送完：
发送端按确认情况自动把 UDP 载荷上限从 1200 字节降到 600 字节，只重传尚未确认的部分；
接收端按原字节位置重组，重叠只计一次；传输成功后才开放原图块下载。

传完后值班员可用图块 ID 复盘**第一次等回执超时**：上传时开启诊断，即可查首次超时的
字节范围、每次实际发包（含原次记录）、回执归属/迟到标记，以及中继对那次发包的逐包处理
记录，并据此区分**数据包超限被丢**与**确认包被丢**；中继证据不足时明确报“无法判定”。

## 拓扑

```
客户端 --HTTP--> api(8000) --UDP--> relay(9999) --UDP--> receiver(UDP 9000)
                     ^                              |
                     |________ ACK _________________|
                 receiver HTTP 9001（状态/下载）   relay HTTP 9100（/stats,/diagnostics）
```

- **api**（`app/api_main.py`）：FastAPI。接收上传（≤32 KiB），后台线程按停等协议经中继分段发送（`app/sender.py`），并汇总发送侧诊断与中继记录。
- **relay**（`app/relay.py`）：UDP 中继。静默丢弃超限数据包；转发指定数量后降档；可按 tile 丢弃/延迟指定 seq 的一份确认；内存记录逐包处理动作。
- **receiver**（`app/receiver_main.py`）：UDP 重组（`app/intervals.py` 区间合并去重）+ FastAPI 查询/下载。
- **diagnostics**（`app/diagnostics.py`）：纯内存诊断模型与“中继证据 → 原因判定”纯函数，不依赖 FastAPI。

## 协议

- 数据包：`magic(4) | tile_id(16) | offset(4) | total(4) | seq(4) | payload`，头部 32 字节；UDP 载荷上限（1200/600）含头部，故每档数据片分别为 1168 / 568 字节。
- 确认包：`magic(4) | tile_id(16) | offset(4) | length(4) | seq(4)`，32 字节，回执刚写入的字节区间。
- **诊断不新增/修改任何 UDP 字段**，报文长度与上面完全一致（有测试断言 1168+32=1200、568+32=600）。
- 发送端规则：同一段连续 2 次超时（默认 0.5 s）→ 降到 600 字节档，**只对未确认区间重新分段**（seq 继续递增）；600 档下同一段再连续 2 次超时 → 传输失败。诊断钩子不参与这些判断；诊断对象抛错会被吞掉，中继诊断 HTTP 不可达时传输与降档照旧。
- 接收端规则：按 offset 写入缓冲区，区间合并统计不重复字节；重复/重叠段照收照 ACK，但只计一次。

## 运行

### Docker Compose（推荐）

默认混合演示（转发 3 个包后 1200→600，丢 seq=9 的一份 ACK）：

```bash
docker compose up --build
```

两类丢包的隔离场景与迟到回执场景（各自独立的 override 文件）：

```bash
# 一、数据包超限被丢：中继初始上限就是 600，首发 1200 档必被丢
docker compose -f docker-compose.yml -f docker-compose.oversize.yml up --build

# 二、确认包被丢：不降档，只丢 seq=0 的第一份 ACK（每个 tile 一次）
docker compose -f docker-compose.yml -f docker-compose.ackdrop.yml up --build

# 附、迟到的原次回执：seq=0 的首份 ACK 被延迟 700ms 再转发
docker compose -f docker-compose.yml -f docker-compose.lateack.yml up --build
```

> 同一中继上“丢/延迟指定 seq 的一份”默认按 **tile 作用域**各执行一次，因此重复上传也能复现；
> 设 `RELAY_DROP_ACK_SCOPE=global` / `RELAY_DELAY_ACK_SCOPE=global` 可恢复成整个中继只动作一次。

### 本地（无 Docker）

```bash
pip install -r requirements.txt
UDP_PORT=9000 uvicorn app.receiver_main:app --port 9001 &
RELAY_TARGET_HOST=127.0.0.1 RELAY_DOWNGRADE_AFTER=3 RELAY_DROP_ACK_SEQ=9 python -m app.relay &
RELAY_HOST=127.0.0.1 RECEIVER_URL=http://127.0.0.1:9001 \
  RELAY_DIAG_URL=http://127.0.0.1:9100 \
  uvicorn app.api_main:app --port 8000 &
```

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/tiles[?diagnostics=1]` | 上传图块（原始字节，≤32 KiB，超出 413，空 400），返回 `tile_id` 与 `diagnosis_url`。诊断默认开启，显式 `?diagnostics=0/false` 关闭；也认 `diag`/`debug` 等参数名与 `X-Diagnostics` 头 |
| GET | `/tiles/{id}/status[?diagnostics=1]` | `send_limit`、状态、超时/降档计数、接收端 `unique_bytes`/`duplicate_bytes`/区间；带参时内嵌 `diagnosis` |
| GET | `/tiles/{id}/diagnosis` | **首次超时诊断**（等价路径 `/tiles/{id}/diagnostics`、`/tiles/{id}/diagnose`、`/diagnosis/{id}`、`/diagnostics/{id}`，以及 `/diagnostics?tile_id=`） |
| GET | `/tiles/{id}/download` | `state=done` 才开放，否则 409 |
| GET | `/health` | 健康检查 |

接收端（9001）：`GET /tiles/{id}/status`、`GET /tiles/{id}/download`（不完整 409）。
中继（9100）：

- `GET /stats`：转发/丢弃计数、当前生效上限、配置；
- `GET /diagnostics?tile_id={id}`（别名 `/events`、`/packets`，以及 `/tiles/{id}/diagnostics`）：逐包处理记录，每条含 `direction(data|ack)`、`action(forwarded|dropped_oversize|dropped_ack)`、`tile_id/seq/offset/length/datagram_size/relay_limit/ts`，延迟转发的 ACK 还带 `delayed/delay_ms`。

### diagnosis 响应怎么读

- `first_timeout`：第一次超时的 `seq/offset/length/end/byte_range([start,end))/datagram_size/tier_limit/sent_at/timed_out_at`。根上也平铺了 `offset/length/byte_range/range_header`。
- `verdict`（别名 `cause/root_cause`）：
  - `data_dropped_oversize` —— 中继记录显示那次发包因 `len(datagram) > relay_limit` 被丢（`loss_type="oversize"`，布尔 `oversize=true`）；
  - `ack_dropped` —— 数据包 `forwarded`，但配对 ACK 被中继 `dropped_ack`（布尔 `ack_dropped=true`）；
  - `undetermined` —— 中继诊断不可达、找不到匹配记录，或记录显示数据/ACK 都已转发但发送端仍超时（可能迟到或中继之后丢失），证据不足（`reason` 给具体原因，`evidence` 给中文证据链）；
  - `no_timeout` —— 根本没发生超时。
- `relay_handling.data_packet` / `relay_handling.ack_packet`：按 tile+seq+字节区间以及“同一键第 n 次实际发包 ↔ 中继第 n 条记录”配对出的**那次发包**的中继处理。
- `attempts[]`：每次**实际 `sendto`** 一条（重发是新 attempt，seq 可相同），原次记录在重发成功后仍保留；只有真正闭合该次等待的 ACK 才会把该 attempt 置 `acked`，原次超时不会被后续成功改写。
- `acks[]`：`attributed_attempt` 按实际发包归属（停等下即收到 ACK 时在等的那次发包；传完后到的归原次）。三个时间标记分开表达，避免“重发的准时回执”和“迟到的原次回执”混淆：
  - `late=true`（同义 `is_late`/`received_after_first_timeout`）：该同区间回执在**原次首次超时之后**才到（纯时间事实，因此重发后即时拿到的回执也可能带它）；
  - `on_time_for_attempt=true`：回执在**它所归属的那次实际发包**自己的等待窗口内到达（重发的成功回执仍为 true，体现“回执按实际发包归属”）；
  - `stale_late=true`（同义 `late_duplicate`）：`late` 且已不能推进当前段，是典型的“首次超时后才到的原次回执/重复回执”；传完后收集到的这种回执还带 `post_completion=true`。
- `timeout_diagnoses[]`：每次超时一条并各自带判定 —— 默认混合场景里可用它再定位到后面的 `ack_dropped`。
- `counts`、`relay_events[]`、`relay_available/relay_error`。

## API 排查示例（两类丢包）

仓库提供可直接运行的脚本（自动上传、轮询、jq 解读、下载校验）：

```bash
./examples/diagnose_losses.sh       # 默认 compose：一次传输里看到两类丢包
./examples/diagnose_oversize.sh     # 隔离场景一：数据包超限被丢
./examples/diagnose_ack_drop.sh     # 隔离场景二：确认包被丢
./examples/diagnose_late_ack.sh     # 附加：迟到的原次回执
```

脚本认 `API_URL` 环境变量（默认 `http://localhost:8000`）。等价手工命令：

### ① 数据包超限被丢

```bash
TILE_ID=$(curl -sf -X POST --data-binary @tile.bin \
  "$API/tiles?diagnostics=1" | jq -r .tile_id)
curl -sf "$API/tiles/$TILE_ID/diagnosis" | jq '{
  verdict, label_zh,
  range: .first_timeout.byte_range,
  size: .first_timeout.datagram_size,
  relay_action: .relay_handling.data_packet.action,
  relay_limit: .relay_handling.data_packet.relay_limit,
  evidence}'
# {
#   "verdict": "data_dropped_oversize",
#   "label_zh": "数据包超限被丢",
#   "range": [0, 1168],
#   "size": 1200,
#   "relay_action": "dropped_oversize",
#   "relay_limit": 600,
#   "evidence": ["中继对该数据包的处理：dropped_oversize",
#                "UDP 报文 1200 字节 > 中继当前上限 600 字节"]
# }
```

### ② 确认包被丢

```bash
curl -sf "$API/tiles/$TILE_ID/diagnosis" | jq '{
  verdict, label_zh,
  range: .first_timeout.byte_range,
  data_action: .relay_handling.data_packet.action,   # "forwarded"
  ack_action: .relay_handling.ack_packet.action,     # "dropped_ack"
  evidence}'
# 同段两次实际发包与回执归属：
curl -sf "$API/tiles/$TILE_ID/diagnosis" \
  | jq -c '(.first_timeout.seq) as $s | .attempts[] | select(.seq==$s)
           | {attempt, status, ack_to: .ack.attributed_attempt}'
# {"attempt":1,"status":"timeout","ack_to":null}
# {"attempt":2,"status":"acked",  "ack_to":2}
```

证据不足时（例如 api 取不到中继诊断）：

```json
{"verdict":"undetermined","undetermined":true,
 "reason":"relay_diagnostics_unavailable",
 "evidence":["中继诊断接口不可用，缺少中继处理记录"]}
```

### 迟到的原次回执

```bash
curl -sf "$API/tiles/$TILE_ID/diagnosis" \
  | jq '.stale_late_acks[] | {seq, late, stale_late, attributed_attempt, post_completion}'
# {"seq":0,"late":true,"stale_late":true,"attributed_attempt":1,"post_completion":true}
```

## 示例：降档后取回原件

```bash
./examples/retrieve_after_downgrade.sh
```

脚本流程：生成 8 KiB 图块 → 上传 → 轮询状态（可见 `send_limit` 由 1200 降为 600）→ 查看中继统计 → 下载并 `sha256sum`/`cmp` 校验。等价手工命令：

```bash
TILE_ID=$(curl -sf -X POST --data-binary @tile.bin http://localhost:8000/tiles | jq -r .tile_id)
curl -s http://localhost:8000/tiles/$TILE_ID/status | jq .   # 等到 state=done
curl -sf http://localhost:8000/tiles/$TILE_ID/download -o out.bin && cmp tile.bin out.bin
```

## 配置（环境变量）

**api**：`RELAY_HOST`/`RELAY_PORT`（中继 UDP 地址）、`RELAY_DIAG_URL`（中继 HTTP，默认 `http://$RELAY_HOST:9100`，也认 `RELAY_STATS_URL`）、`RECEIVER_URL`、`SEND_TIMEOUT_SEC`（默认 0.5）、`LATE_ACK_DRAIN_SEC`（传完后继续收集迟到回执的秒数，仅诊断，默认 1.0；compose 设 2）。

**relay**：`RELAY_MAX_PAYLOAD`（初始上限 1200）、`RELAY_DOWNGRADE_AFTER`（转发 N 个数据包后降档，<0 关闭）、`RELAY_MAX_PAYLOAD_AFTER`（600）、`RELAY_DROP_ACK_SEQ`（丢弃指定 seq 的一份确认，<0 关闭）、`RELAY_DROP_ACK_SCOPE`（`tile` 默认 / `global`）、`RELAY_DELAY_ACK_SEQ` + `RELAY_DELAY_ACK_MS`（迟到回执注入，默认关闭/700ms）+ `RELAY_DELAY_ACK_SCOPE`、`RELAY_STATS_PORT`、`RELAY_EVENTS_MAX`（内存环形记录上限，默认 10000）。

**receiver**：`UDP_PORT`（默认 9000）。

## 内存与可靠性边界

- 诊断记录**只在内存**：api 侧每个 tile 的 attempt/ack/timeout（`DiagnosticHub` 最多保留 512 个 tile），relay 侧有界 `deque`（默认 10000 条）。不写磁盘、不进 UDP 报文；进程重启即清空。
- 诊断是旁路：所有发送侧钩子经 `SafeDiagnostics` 吞异常；中继 HTTP 1.5s 超时/不可达只让结论变 `undetermined`，不影响发送线程。
- 时钟说明：判定主要靠 seq+字节区间+同键次序配对，不依赖 api/relay 机器时钟一致；时间戳仅用于“是否在本进程首次超时之后到达”的本机判断与展示。

## 自测与实测结果

单元/集成测试（Python 3.11，`python3 -m pytest tests/ -q`）：

```
24 passed
```

其中新增 `tests/test_diagnostics.py` 16 项，覆盖开关解析、首次超时区间、原次记录保留、
回执实际归属/迟到/stale/传完后归属、三类判定（oversize/ack_dropped/undetermined/no_timeout）、
报文长度不增加、真实 UDP 套接字下的超限/丢 ACK/按 tile 重复复现、诊断对象抛错不影响传输、
以及 FastAPI TestClient 下的 `/diagnosis` 全路径、别名、409（关闭诊断）、404 与中继 HTTP
不可用时仍传完且报 `undetermined`。原有 8 个 interval/protocol 测试保持通过。

另用真实常驻 uvicorn/relay 进程（与 compose 相同环境变量、独立端口）跑通四个端到端脚本，实测：

- 默认混合 8 KiB：`state=done timeouts=3`，首次超时 `seq=3 offset=3504 length=1168`
  → `data_dropped_oversize`（relay：1200B > limit 600）；`timeout_diagnoses` 第 3 条
  `seq=9 offset=4072 length=568 → ack_dropped`（data forwarded / ack dropped）；
  `attempts=15 relay_events=28`，下载 cmp 一致。
- oversize 隔离（2400B）：首次超时 `[0,1168)`，两次 `dropped_oversize` 后降 600 档传完，cmp 一致。
- ackdrop 隔离（1000B）：`seq=0` 两次 attempt `timeout→acked`，成功 ACK 归属 attempt 2，
  中继 `ack action=dropped_ack`；同一中继连续两次上传均复现（tile 作用域）。
- late 隔离（20000B，延迟 700ms）：查到 `stale_late_acks` 中
  `seq=0 attributed_attempt=1 post_completion=true`，中继记录
  `action=forwarded delayed=true delay_ms=700`；cmp 一致。
- 边界：32 KiB 满额 `done` 且字节校验一致（57 attempts，含降档重分段）；空 body→400、33 KiB→413 不变。
- `docker compose config` 及三个 `-f` override 合并均用 Docker Compose v2.40.0 校验 **VALID**。

## 限制与未完成项

- 本沙箱没有 docker daemon，镜像未在这里实际 `docker build`/`compose up`；已用 compose v2.40.0
  做配置校验，并用同环境变量的本机真实进程 + 进程内 UDP/HTTP 拓扑完成等价端到端自测。
- 状态与诊断全部在内存：api/receiver/relay 重启即丢失，未做持久化与断点续传；诊断 hub/事件有容量上限。
- relay 只记录最近一个发送端 UDP 地址，多客户端并发经同一中继会互相抢回包地址（演示为单传输场景设计）。
- 停等协议（一次一段），未做滑动窗口/拥塞控制；32 KiB 量级下足够。
- “超时后到达的 ACK 物理上是原次回执还是重发回执”在线缆上无法区分（同 seq 同区间）：
  系统按实际等待中的 attempt 归属，并用 `late`/`stale_late` + 中继延迟/丢弃记录给出可审计结论，
  不做无证据的唯一指认。
- 无鉴权、无 TLS，仅限可信内网；上传内容类型不校验（按字节流处理）。
