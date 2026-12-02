# rpc_transport —— 单连接多路复用 RPC 传输层

纯 Python 标准库实现的 RPC 传输层：**一条真实的本地 TCP 连接（`127.0.0.1` 临时端口）上同时复用普通响应、流式数据与取消/流控/保活控制帧**，并对部分写入、交叉取消、双账记账与缓冲水位做了完整处理和可执行验证。

- 运行环境：Python 3.11（仅标准库，无第三方依赖），Linux / WSL2 实测。
- 验收脚本：`python3 verify_scenario.py` → 退出码 `0`，**40/40 检查全部通过**，报告写入 `verify_report.txt`。
- 单元/集成测试：`python3 -m unittest discover -s tests -v` → **36 个测试全部通过**（已连续 5 轮无波动、无线程异常栈）。

---

## 1. 需求与交付对照

| 原始要求 | 实现位置 | 验证方式 |
| --- | --- | --- |
| 同一连接复用普通响应、流式数据、取消控制帧 | `rpc_transport/transport.py`（调度/分发）、`rpc_transport/rpc.py`（RPC 语义） | S1 单连接上 3 条流 + 3 次 unary 交错；单元测试 `test_unary_and_stream_multiplex_on_one_connection` |
| 能实际通过本地套接字收发 | 全部走 `socket` + 真实 loopback TCP；测试用 `127.0.0.1:0` 临时端口 | 全部端到端测试与 `verify_scenario.py` |
| 流控窗口耗尽时仍留出控制帧通道 | 独立 `_ctrl` 控制队列，调度器在数据 RR 非空时仍优先取控制帧（突发上限内） | S1 中 A/C 信用耗尽（`credit=0`）时 CANCEL→ACK 仅 ~1.2ms；`test_control_burst_cap_then_one_data_frame` |
| 高优先级小帧不能长期饿死正文 | `CONTROL_BURST_MAX=4`：连续 4 个控制帧后强制插入 1 个数据帧；数据侧跨流 round-robin | 白盒调度序列 `CTRL×4 → DATA → CTRL×2`；RR 公平序列 `1,2,1,2,1,2` |
| 处理部分写入 | `framing.write_all` 记忆体视图循环 + 短写计数 + EAGAIN/`poll` 重试；`on_sent/on_partial` 实时回调 | `FakeSocket` 确定性记账测试；真实 TCP 慢排空测试；S2 实测 3 次短写 / 5963 短字节 / 39 次 syscall |
| 已发帧与待发帧交叉取消 | `_handle_remote_cancel`：清空 per-stream outbox 并记 `dropped`；`st.inflight` 单独记 `cancelled_inflight`；晚到数据记 `late_data`；ACK 时清空 inbox 记 `discarded_at_ack` | 白盒 `test_remote_cancel_drains_pending_and_counts_inflight`；S2 实测 `25 = 10 written + 15 dropped`，另有 `inflight_cross=1` |
| 完整包与请求字节分别记账 | `ledger.Ledger` 两套独立账本：帧/线字节账 vs 调用方请求体字节账 | `test_packet_book_and_request_byte_book_are_separate`；S1 客户端/服务端 `request_bytes = 195` 双向相等 |
| 对端停止读数据再恢复 | 应用层停读（消费者 gate，S1）与传输层停读（`Connection.pause_reads()` 在读线程帧边界停车，S2） | S1 C 恢复后首块 0.1ms、200 块 68.4ms；S2 恢复后 B 首块 0.4ms、24 块 952ms |
| 检查取消回执何时到达 | `Stream.ack_at/cancel_sent_at` 时间戳 + `write_order()` 写日志（带相对 `t0` 时间与 partial 数） | S1 ACK 延迟 1.24ms、ACK 帧在 CANCEL 处理后 0.72ms 写入；S2 恢复后 ACK 741.7ms（阈值 2000ms） |
| 各路何时恢复 | 每条流独立序号/时间线与消费者线程记录 | S1 B 120/120、C 200/200；S2 B 24/24 有序 |
| 缓冲峰值是否超限 | 1kHz 采样线程 + Ledger 锁保护的实时水位/峰值/越限计数，每场景配置上限 | S1 上限 48KiB：客户端峰值 24576B(50%)、服务端 20610B(42%)，越限 0；S2 上限 512KiB：24576B(4.7%)、193149B(36.8%)，越限 0 |

---

## 2. 快速运行

```bash
# 验收场景（两个场景、40 项断言；产出 verify_report.txt，全过退出码 0）
python3 verify_scenario.py
echo $?          # 0

# 单元 + 真实套接字集成测试（36 个，约 4 秒）
python3 -m unittest discover -s tests -v

# 只跑某个测试类
python3 -m unittest tests.test_transport.TestSchedulerWhiteBox -v
```

仅依赖 Python 标准库（`socket / threading / queue / struct / select / collections / time / unittest`），无需 `pip install`。

---

## 3. 目录结构

```
/workspace
├── rpc_transport/
│   ├── __init__.py      # 公共导出
│   ├── framing.py       # 二进制帧编解码、read_frame 精确重组、write_all 部分写循环、套接字选项
│   ├── ledger.py        # 线程安全账本：完整包/线字节、请求字节、部分写、取消交叉计数、缓冲水位
│   ├── transport.py     # Connection / Stream / ReadGate / FrameItem：读线程、写线程、优先级调度、
│   │                    #   信用流控、CANCEL/CANCEL_ACK、WINDOW_UPDATE、PING/PONG、交叉取消语义
│   └── rpc.py           # RpcServer / RpcClient / ServerStream / ClientStream：RPC 信封、unary 与流式调用
├── tests/
│   ├── __init__.py
│   └── test_transport.py  # 36 个测试：编解码/部分写/账本/gate/调度白盒/取消白盒/端到端/流控/停读恢复
├── verify_scenario.py   # 可执行验收场景（Tee 同时写 stdout 与 verify_report.txt）
└── verify_report.txt    # 最近一次 40/40 验收报告
```

---

## 4. 线协议

所有多路上的流量都是同一种二进制帧。小端序、**固定 13 字节头**（`struct.Struct("<HBBBII")`，`<` 前缀禁止对齐填充）：

| 偏移 | 长度 | 字段 | 说明 |
| --- | --- | --- | --- |
| 0 | 2 | magic | `0x5250`（小端线上字节为 `50 52`） |
| 2 | 1 | version | `1` |
| 3 | 1 | type | 帧类型，见下表 |
| 4 | 1 | flags | bit0 `FLAG_END=0x01`（方向结束）；bit1 `FLAG_STREAM=0x02`（REQUEST 期望流式响应） |
| 5 | 4 | stream_id | u32；`0` 表示连接级控制（PING/PONG） |
| 9 | 4 | payload_len | u32；默认单帧载荷上限 64KiB（验收场景用 16/32KiB） |
| 13 | N | payload | 帧载荷 |

帧类型：

| 值 | 名称 | 方向/用途 |
| --- | --- | --- |
| 1 | HELLO | 握手保留 |
| 2 | REQUEST | RPC 请求（载荷为 RPC 信封） |
| 3 | RESPONSE | unary 响应（RPC 信封） |
| 4 | DATA | 流式数据（RPC 流的分块） |
| 5 | CANCEL | 取消某流；载荷首字节为 reason（0 用户 / 1 超时 / 2 关闭） |
| 6 | CANCEL_ACK | 取消回执；载荷首字节为状态：`0=ACK_OK`、`1=ACK_UNKNOWN`、`2=ACK_ALREADY_DONE` |
| 7 | WINDOW_UPDATE | 信用归还；载荷为 u32 消费字节数 |
| 8 / 9 | PING / PONG | 保活；服务端收到 PING 立即在控制 lane 回 PONG（原样携带 sid/载荷） |
| 10 | ERROR | 流式处理器异常（载荷：u8 状态 + UTF-8 消息） |

RPC 信封（`rpc.py`）：请求 = `u16 方法名长度 + UTF-8 方法名 + 调用方请求体`；响应 = `u8 状态 + 响应体`（状态非 0 时客户端抛 `RpcError`）。

帧是最小复用单位：一帧的字节由 `write_all` 连续写出，**控制帧绝不会插入某个数据帧内部**；调度器再用载荷上限 + 突发上限限制队头阻塞。

---

## 5. 线程模型与关键机制

每个 `Connection` 拥有：

- **一个读线程**：循环顶部先过 `ReadGate.wait_open()`（仅在帧边界停车），随后 `read_frame` 做精确重组（阻塞/非阻塞套接字均可；EAGAIN 时用 `select.poll` 等 POLLIN），解码后 `ledger.record_read` 并分发：控制帧直接处理，数据帧投入对应 `Stream.inbox`（无界 `queue.Queue`）。读线程绝不执行应用代码，因此应用处理器阻塞不会卡住连接。
- **一个写线程**：唯一的 `send` 执行者，循环从调度器取 `FrameItem`，调用 `write_all` 整帧写出，成功后记账并更新 per-stream `frames_written`。
- **一把 `threading.Condition`（`_cv`）**：保护队列、信用、生命周期；信用等待在条件变量上释放锁并以 0.1s 粒度唤醒。
- 服务端另有 `rpc-accept` 线程与每个 RPC 调用一个的处理器线程（daemon）。

### 5.1 优先级调度与防饿死（`Connection._pick_next_item`）

- `_ctrl`：控制帧双端队列（CANCEL / CANCEL_ACK / WINDOW_UPDATE / PING / PONG），始终是高优先级 lane。
- `_rr`：有待发数据的 stream id 环形队列；每流一个 `outbox`。
- 取帧规则：
  1. 控制队列非空且（本控制突发计数 `< CONTROL_BURST_MAX(=4)` **或** 数据 RR 为空）→ 取控制帧，突发计数 +1；
  2. 否则走 `_pick_data_locked`：RR 队首流取一个 outbox 帧；该流仍有积压则 `rotate(-1)` 轮转到队尾（跨流公平），取到数据帧后突发计数清零；
  3. 突发达上限但当前没有可发数据时，仍可取控制帧（不闲置）；
  4. 全部为空时 `_cv.wait(0.1)`。
- 效果：窗口耗尽、数据 lane 全堵时，CANCEL/CANCEL_ACK/WINDOW_UPDATE 随时可走；控制帧洪峰最多连续 4 个，第 5 个选择点强制让给一帧正文，正文不会被长期饿死。

### 5.2 信用流控

- 每条流初始信用 = 连接 `initial_window`（默认 16384）。`send_data` 入队前在 `_cv` 上等待 `send_credit >= 载荷长度`（取消/关闭会立即唤醒并抛 `StreamCancelled`），入队时扣减。
- 接收侧应用每从 `Stream.read_chunk` 取走一个字节块，就调用 `Connection._on_app_consumed(sid, n)`：缓冲水位 −n，并在控制 lane 入队一个 `WINDOW_UPDATE(n)`；对端读分发后 `send_credit += inc` 并 `notify_all`，阻塞的发送处理器继续。
- 信用以**应用实际消费**为准，而不是以内核接收为准——对端停止读应用时，窗口必然耗尽并把反压传到发送方。

### 5.3 部分写入

`framing.write_all(sock, data, on_sent, on_partial)` 用 `memoryview` 维护发送位置循环 `send`：

- 每次成功 `send(n)`：`syscalls += 1`，`on_sent(n)` 驱动缓冲水位实时下降；
- `n < 本次 offered`：`partial_events += 1` 并**立即**回调 `on_partial(offered - n)`（writer 同步把 `partial_write_events/bytes` 记入账本），随后从断点继续；
- `EAGAIN/EWOULDBLOCK`：`select.poll()` 等 POLLOUT（含 POLLERR/HUP/NVAL 检查）后重试，帧位置不丢；
- `n <= 0` 或其他 OSError / 轮询失败：转 `ConnectionClosed`，连接走 `_fail_connection` 干净拆除。
- 一帧只有在全部字节写出后才由 writer 调 `ledger.record_written` 计入“完整包”账。

### 5.4 交叉取消语义与守恒

取消发生时，一帧可能处于三种位置，分别记账：

1. **仍在 per-stream `outbox`（待发）**：`_handle_remote_cancel` 在 `_cv` 下逐帧弹出丢弃，`Stream.frames_dropped/bytes_dropped` 与全局 `cancelled_pending_frames/bytes` 同步增加，缓冲水位按整包长度回减，并把 sid 移出 `_rr`；
2. **已被 writer 取走、正在 `write_all`（在发/已发）**：`st.inflight` 非空时记 `Stream.cancelled_inflight` 与全局 `cancelled_inflight_frames/bytes`（该帧会写完——帧内不可交错——随后正常计入 `frames_written`）；
3. **取消后才到达的数据**：客户端一旦发起过取消（`st.cancel_sent`），后续该 sid 的 DATA 一律不投递，记 `late_data_frames/bytes`；若带 FLAG_END 仍放 `_END` 标记。
4. **CANCEL_ACK 到达时**：把已在 inbox 中排队的字节块全部清空，记 `discarded_at_ack_frames/bytes` 并平衡水位，然后放入 `_CANCELLED` 终止标记。

服务端处理完 CANCEL 后，把 `CANCEL_ACK(ACK_OK)` 放入高优先级 `_ctrl`（若 writer 正卡在某帧的部分写中，回执在该帧写完后的下一个调度点立即发出），并给该流 inbox 放终止标记；被信用等待阻塞的处理器由 `notify_all` 唤醒并收到 `StreamCancelled`。

**Per-stream 守恒不变量**（测试与场景均断言）：

```
frames_enqueued == frames_written + frames_dropped
```

### 5.5 两本账与缓冲水位

`Ledger` 全部计数器线程安全（内部锁），`snapshot()` 可取快照，`summary_line()` 输出完整对账行：

- **完整包账**：`frames_written/read`（一帧整包穿越套接字边界才计）、按类型细分 control/data/request/response 帧数、`wire_bytes_* = 13×帧数 + 载荷字节`、`data_bytes_*`；
- **请求字节账**：`request_bytes_written/read` 只记 RPC 调用方传入的请求体长度（`RpcClient.call/open_stream` 记发送侧，`RpcServer._on_request` 解码信封后记接收侧），与帧头/方法名/信封字节完全分开；
- **部分写账**：`write_syscalls / partial_write_events / partial_write_bytes`；
- **取消交叉账**：`cancelled_pending_*`、`cancelled_inflight_*`、`late_data_*`、`discarded_at_ack_*`、`frames_unknown_stream`；
- **实时缓冲水位**：`buffer_bytes`（本进程用户态缓冲中拥有的字节：入队 +整包、每次 send 成功 −n、应用消费 −载荷、丢帧/ACK 清空 −相应量；负值钳零），`peak_buffer_bytes` 全时峰值，`set_buffer_limit` 后每次越限调整累加 `buffer_overrun_events`。验收脚本另起 1kHz 采样线程独立记录峰值做交叉印证。

---

## 6. API 示例

### 服务端

```python
from rpc_transport import RpcServer

server = RpcServer(host="127.0.0.1", port=0,
                    conn_kwargs=dict(initial_window=16 * 1024,
                                      max_payload=64 * 1024))

def echo(body: bytes) -> bytes:
    return body[::-1]

def bulk(body: bytes, stream):
    for i in range(200):
        stream.send(make_chunk(i))      # 受信用窗口反压；对端不读会阻塞
    stream.end()                         # 自动发 DATA+FLAG_END

server.register_unary("echo", echo)
server.register_stream("bulk", bulk)
server.start()
print(server.port)                       # 临时端口

# ... 运行 ...
server.close()                           # 关监听 + 关闭所有连接并 join 线程
```

### 客户端

```python
from rpc_transport import RpcClient, StreamCancelled

client = RpcClient.connect("127.0.0.1", server.port)

# 普通一元调用：一个 REQUEST(+END) / 一个 RESPONSE
reply = client.call("echo", b"hello", timeout=5)

# 流式调用：REQUEST 带 FLAG_STREAM，随后读若干 DATA 直到 None(END)
cs = client.open_stream("bulk", b"")
try:
    data = cs.read_all(timeout=15)       # 或循环 read_chunk
except StreamCancelled:
    pass

# 取消：CANCEL 走控制 lane；wait_ack 等回执；stream.ack_at 为回执时间戳
cs.cancel()
cs.wait_ack(timeout=5)
cs.stream.ack_latency()                  # ack_at - cancel_sent_at（秒）

# 测试钩子：让本端读线程在帧边界停住 / 恢复（模拟“对端停止读数据”）
client.conn.pause_reads()
...
client.conn.resume_reads()               # 返回恢复时刻 perf_counter

client.close()
```

也可以直接使用底层 `Connection(sock, ...)` / `conn.create_stream(sid)` / `Stream.send/read_chunk/cancel`，白盒测试即采用 `start_threads=False` + `socketpair` 直接驱动调度与取消处理。

---

## 7. 验证结果（本机实测）

### 7.1 `verify_scenario.py`：40/40 通过，退出码 0

最近一次运行（`verify_report.txt`，Python 3.11.2）关键证据：

**场景 1 —— 应用层停读 + 窗口耗尽 + 控制通道 + 多路复用（21/21）**

- 配置：`window=8KiB, chunk=2KiB`；A/C 各消费 8 块后停读，`window-exhausted`（两侧 `credit=0`，11ms 内观测到）；B 全程不停，发 120 块；C 停后恢复发 200 块。
- A 在窗口耗尽状态下取消：`CANCEL_ACK` 延迟 **1.24ms**（阈值 1000ms）；写日志显示 ACK 帧在服务端处理完 CANCEL 后 **0.72ms** 即写入控制 lane（多次重复运行该值为 0.24–0.72ms）。
- 停流期间 3 次 64B unary echo 延迟 `[2.4, 1.0, 0.9]ms`，证明普通响应与控制帧不受堵死的数据流影响。
- B 有序收齐 **120/120**（245760B）；C 恢复后首块 **0.1ms**、200 块全量排空 **68.4ms**；A 消费者在恢复后 0.1ms 收到 `StreamCancelled`。
- 守恒：A `13 == 13+0`、B `121 == 121+0`、C `201 == 201+0`（帧数含 END）。
- 双账：客户端 `request_bytes_written=195`（3 个 1B 流请求 + 3×64B unary 请求体），服务端 `request_bytes_read=195`；两侧完整包各 339。
- 水位（上限 48KiB）：客户端峰值 **24576B（50.0%）**、服务端 **20610B（41.9%）**，`overruns=0`；1kHz 采样独立峰值 20480B / 18549B 同量级。

**场景 2 —— 套接字层停读 + 真实部分写 + 交叉取消 + 恢复（19/19）**

- 配置：`window=128KiB, chunk=4096, N=24/路, max_payload=32KiB, SO_SNDBUF/SO_RCVBUF=16KiB`；客户端在读流打开前 `pause_reads()`，两路 A2/B2 各发 24 块 + END（每路 25 帧 / 98304B，信用窗口足以让处理器一次性全部入队）。
- 停读 ~0.22s 即建立真实反压：`partial_events=1, partial_bytes=104, syscalls=16`，A outbox=15、B outbox=18；此时取消 A2，服务端在 **0.25ms** 内处理 CANCEL（其 writer 正被套接字反压阻塞，读线程仍正常分发控制帧）。
- 暂停驻留 300ms 后 `resume_reads()`：A2 的 CANCEL_ACK 在恢复后 **741.7ms** 到达（阈值 2000ms；历史重复 532–774ms）；幸存路 B2 恢复后首块 **0.4ms**、24/24 有序（98304B）全量排空 **952ms**（阈值 10000ms；历史 547–1190ms）。
- 交叉取消实账（本次运行）：A2 `enq=25 = written=10 + dropped_pending=15`，且 `inflight_cross=1`（即 1 帧正处于 writer 在发位置被取消交叉）；服务端账本 `cancelled_pending=15f/57344B`、`cancelled_inflight=1f/4096B`；客户端对取消后晚到数据记 `late=9f/36864B`。B2 `25 == 25+0`。
- 部分写累计：**3 次短 send、5963 短字节、39 次 send 系统调用**（历史运行 partial 事件 1–3 次），证明部分写循环在真实 TCP 上被实际执行而非仅模拟。
- 水位（上限 512KiB）：客户端峰值 **24576B（4.69%）**、服务端 **193149B（36.84%）**，`overruns=0`；采样器峰值 4130B / 164386B 与账本一致。
- 写顺序日志中可直接看到 A2 的 `ACK`（type=6, sid=1）位于反压数据帧之后、由控制 lane 发出（`ack_index=17/36`）。

稳定性：场景脚本在调参后曾连续 4 次普通运行 + 多次复跑全部 `40/40`；测试套件在加入后连续 5 轮 `36/36 OK`，并专门修复了关闭竞态下 poll 注册负 fd 打印线程栈的问题（`framing._wait_ready` 现把 fd 消失/ poll 失败统一翻译为 `ConnectionClosed`）。

### 7.2 单元测试覆盖（36 个）

- 编解码：头布局/小端、9 种类型与多种 sid/载荷矩阵（含 70KB）、坏 magic/坏版本/超长载荷/截断帧、`socketpair` 上一字节一帧且读端非阻塞（EAGAIN→poll）重组；
- `write_all`：FakeSocket 3 字节短写的精确 syscall/partial/短字节账（`[7,4,1]`）、1 字节切片的 99 次短写与 4950 短字节、EAGAIN 两次后经真实 fd 的 poll 重试成功、真实 loopback TCP 128KB + 16KiB 缓冲慢排空的字节完整性；
- 账本：水位峰值/越限/钳零、两本账分离、取消计数器与摘要；
- `ReadGate`：暂停阻塞、resume/close 释放；
- 调度白盒：突发序列 `[PING×4, DATA, PING×2]`、无数据 RR 时控制帧不被截断（10 连）、双流 RR `1,2,1,2,1,2`、关闭后取帧返回 None；
- 取消白盒：2 个 outbox 帧丢弃 + 1 个 inflight 交叉的全部计数、唯一 CANCEL_ACK 内容、`_CANCELLED` 标记、RR 移除；未知 sid 回 `ACK_UNKNOWN`；
- 端到端：unary echo/处理器异常→`RpcError`、未知方法、有序流、流处理器异常→ERROR 帧 `StreamError`、unary 与 100 块流同连接交错、请求字节双向相等、关闭后四个线程均在 join 超时内退出；
- 流控：4KiB 窗口下恰好入队 4 个 1024 块后处理器阻塞，消费后 WU 恢复至 21 帧写完；
- 停读恢复：打开流前 `pause_reads()`，0.5s 内至多派发 1 帧，恢复后 16 块序号全齐；
- 取消集成：信用耗尽阻塞中的处理器被 CANCEL 唤醒并置 `StreamCancelled`、ACK 状态与客户端读异常、ACK 时丢弃计数；深度积压取消 + 幸存兄弟 lane 的完整守恒与真实部分写断言。

---

## 8. 环境注意事项（WSL2 内核缓冲调参）

在本机 WSL2 内核（`6.6.87.2-microsoft-standard-WSL2`）上做原始套接字对照实验发现：把 `SO_SNDBUF/SO_RCVBUF` 显式设为 **4096** 时，内核实际生效约 8192 字节，并触发明显的延迟 ACK / 窗口节奏（约每批 200ms 量级，8KiB 帧批量时出现 ~0.8s 级间隔），与本库代码无关（无库代码的 raw socket 复现同样出现）。设为 **16384**（生效约 32KiB）仍能稳定制造真实短写与反压，而恢复时间回到亚秒~1 秒量级；默认缓冲（数十~数百 KiB）下数据毫秒级排空但不易触发短写。

因此验收场景 S2 选择 `16384` 缓冲 + 4096 块 + 128KiB 信用窗口的组合：既确定性地 exercise 了部分写与待发积压交叉取消，又保证恢复时序断言有充足余量。单元测试中的真实 TCP 慢排空测试同样使用 16KiB/128KB 组合并带 25s 排空 deadline；确定性的部分写逻辑由 FakeSocket 测试不依赖内核行为。

---

## 9. 设计边界

- 面向本机/可信网络的传输层：未实现 TLS、认证与跨主机重连；`RpcServer` 绑定 `127.0.0.1`（也可传其他地址）。
- 单连接内流的复用基于 sid；sid 由客户端从 1 起按奇数递增分配，服务端请求沿用帧中 sid。
- 所有线程为 daemon，`close()` 会 shutdown+close 套接字并 join 读写线程（默认 3s）；进程退出不依赖显式关闭。
- 未做 git 提交（按要求保持工作区现状）。
