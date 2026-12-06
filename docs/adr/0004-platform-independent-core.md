# ADR 0004 平台无关的核心 crate 与模拟部署

状态为已采纳。

## 决策

仓库根是只含工作区清单的 cargo workspace，成员都在 `crates/` 下，目录名等于包名。工作区由两个 crate 组成，依赖只从 `phantasm` 指向 `phantasm-core`。[核心 crate](../../crates/phantasm-core/src/lib.rs) · [服务端 crate](../../crates/phantasm/src/lib.rs)

| crate | 位置 | 内容 | 平台 |
|---|---|---|---|
| `phantasm-core` | `crates/phantasm-core` | 核的词汇（`cores`）、槽位表（`slots`）、VLL（`vll`）、engine（`engine`）、RESP 协议层（`redis`） | 任意，含 `wasm32-unknown-unknown` |
| `phantasm` | `crates/phantasm` | io_uring runtime（`runtime`）、网络（`net`）、服务层（`server`）、分配器（`alloc`）、配置与两个可执行文件 | Linux |

`phantasm-core` 是确定性的状态机：输入是连接上到达的字节、别的核发来的消息与注入的时钟读数，输出是回复的字节与发往别的核的消息。它不读时钟，不建线程，不做 I/O。平台能力经三个契约注入：

| 契约 | 含义 | 服务端的实现 | 模拟的实现 |
|---|---|---|---|
| `cores::Mailbox` | 发往别的核的消息 | `runtime::mailbox::CoreMailbox` | `cores::SimulatedMailbox` |
| `engine::PhysicalClock` | 排序键的物理时间 | 各核共用起点的单调时钟 | `engine::ManualClock` |
| `redis::ReplySink` | 回复写到哪里 | 连接的输出缓冲 | 调用方的缓冲 |

## 模拟部署

模拟部署是 `phantasm-core` 的公开接口：同一线程上的 N 个核，各有一个 engine 与一个手动的物理时钟，共用一个模拟的网络，消息由驱动方逐条投递。[模拟的网络](../../crates/phantasm-core/src/cores/simulated.rs) · [模拟部署](../../crates/phantasm-core/src/engine/simulated.rs)

| 接口 | 含义 |
|---|---|
| `cores::SimulatedNetwork` | 每个（发送核，接收核）一条 FIFO 通道，驱动方选择下一条投递的消息 |
| `engine::simulated::Cores` | 一组核：engine、时钟与网络，投递与静止的判定 |
| `engine::Message::observe` | 消息的种类（`MessageKind`）与所属单元的身份（`UnitTag`） |
| `engine::Engine::needs_sweep`、`is_quiescent` | 本核的 VLL 需要扫描；本核没有在途的工作 |
| `engine::Engine::registrations` | 本 shard 的 VLL 里在途的登记，按排序键升序：所属单元、排序键、是否已授予 |
| `vll::Vll::entries`、`occupied`、`sweep_cursor` | VLL 的队列、桶的占用与挂起的扫描的游标 |

这些接口只读取或驱动 engine 已有的状态转移，对服务端的构建没有运行时代价。

## 观察

站点在状态转移的关键位置调用观察者。观察者有两个实现，由 `phantasm-core` 的 `observe` 特性选择：[观察](../../crates/phantasm-core/src/engine/observe/mod.rs)

| 构建 | 观察者 | 行为 |
|---|---|---|
| 开启 `observe`，或者 `phantasm-core` 自己的测试构建 | `recording` | 事件按执行的次序写进本线程的记录器（`Recorder`），事件的词汇是 `Event` 与 `EventKind` |
| 其余构建 | `silent` | 零大小类型，方法都是空操作 |

工作区里的 crate 都不开启 `observe`：确定性模拟与 engine 的测试在 `phantasm-core` 的测试构建里取得记录。因此工作区里任何 cargo 命令构建的服务端与基准都使用 `silent`。`observe` 供工作区之外需要事件的使用者开启。

## 不变量的检查

VLL 不变量的检查及其记账只存在于 `phantasm-core` 的测试构建。`engine::simulated::deliver` 在测试构建里每次投递之后检查接收方的不变量，其余构建只投递。

## 守护

- `just check` 以 `observe` 特性对 `wasm32-unknown-unknown` 检查 `phantasm-core`。
- `just lint` 分别在开启与不开启 `observe` 时检查 `phantasm-core`。
- 借着 engine 的类型（`Outcomes`、`Submitted`）只在 `phantasm-core` 内可见，它们的 `await_holding_invalid_type` 配置在 `crates/phantasm-core/clippy.toml`。
