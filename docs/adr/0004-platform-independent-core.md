# ADR 0004 平台无关的核心 crate 与模拟部署

状态为已采纳。

## 决策

仓库根是只含工作区清单的 cargo workspace，成员都在 `crates/` 下，目录名等于包名。依赖只从表里靠后的 crate 指向靠前的 crate。[核心 crate](../../crates/phantasm-core/src/lib.rs) · [runtime crate](../../crates/phantasm-runtime/src/lib.rs) · [服务端 crate](../../crates/phantasm/src/lib.rs)

| crate | 内容 | 依赖的工作区 crate | 平台 |
|---|---|---|---|
| `phantasm-slots` | 代数槽位表与穿过它的双向链表 | 无 | 任意，含 `wasm32-unknown-unknown` |
| `phantasm-cores` | 核的词汇：核号、核间邮箱的契约、同一线程上模拟的核间网络 | 无 | 任意，含 `wasm32-unknown-unknown` |
| `phantasm-spsc` | 分段的无锁单生产者单消费者通道 | 无 | 任意 |
| `phantasm-core` | VLL（`vll`）、engine（`engine`）、RESP 协议层（`redis`） | `phantasm-slots`、`phantasm-cores` | 任意，含 `wasm32-unknown-unknown` |
| `phantasm-runtime` | io_uring runtime：事件循环、核组、核间邮箱（`mailbox`）、TCP socket（`net`） | `phantasm-slots`、`phantasm-cores`、`phantasm-spsc` | Linux |
| `phantasm-metrics` | 共享内存指标段：布局、写入端与只读快照读取器 | `phantasm-core`、`phantasm-cores` | Linux |
| `phantasm` | 服务层（`server`）、分配器（`alloc`）、配置与服务端的可执行文件 | `phantasm-core`、`phantasm-cores`、`phantasm-runtime`、`phantasm-metrics` | Linux |
| `phantasm-stat` | 指标查看器的可执行文件 | `phantasm-metrics` | Linux |

`phantasm-runtime` 不依赖 `phantasm-core`：runtime 只认识核号、邮箱的契约与槽位表。`phantasm-metrics` 不依赖 `phantasm-runtime`：写入端收下的是扁平的样本（`CoreSample`）与部署参数（`Deployment`）；各层的快照到样本的映射在 `phantasm` 的 `server::sample`，配置到部署参数的映射在 `config`。

`phantasm-core` 是确定性的状态机：输入是连接上到达的字节、别的核发来的消息与注入的时钟读数，输出是回复的字节与发往别的核的消息。它不读时钟，不建线程，不做 I/O。平台能力经三个契约注入：

| 契约 | 含义 | 服务端的实现 | 模拟的实现 |
|---|---|---|---|
| `phantasm_cores::Mailbox` | 发往别的核的消息 | `phantasm_runtime::mailbox::CoreMailbox` | `phantasm_cores::SimulatedMailbox` |
| `engine::PhysicalClock` | 排序键的物理时间 | 各核共用起点的单调时钟 | `engine::ManualClock` |
| `redis::ReplySink` | 回复写到哪里 | 连接的输出缓冲 | 调用方的缓冲 |

## 模拟部署

模拟部署是 `phantasm-core` 的公开接口：同一线程上的 N 个核，各有一个 engine 与一个手动的物理时钟，共用一个模拟的网络，消息由驱动方逐条投递。[模拟的网络](../../crates/phantasm-cores/src/simulated.rs) · [模拟部署](../../crates/phantasm-core/src/engine/simulated.rs)

| 接口 | 含义 |
|---|---|
| `phantasm_cores::SimulatedNetwork` | 每个（发送核，接收核）一条 FIFO 通道，驱动方选择下一条投递的消息 |
| `engine::simulated::Cores` | 一组核：engine、时钟与网络，投递与静止的判定 |
| `engine::Message::observe` | 消息的种类（`MessageKind`）与所属单元的身份（`UnitTag`） |
| `engine::Engine::needs_sweep`、`is_quiescent` | 本核的 VLL 需要扫描；本核没有在途的工作 |
| `engine::Engine::registrations` | 本 shard 的 VLL 里在途的登记，按排序键升序：所属单元、排序键、是否已授予 |
| `vll::Vll::entries`、`occupied`、`sweep_cursor` | VLL 的队列、桶的占用与挂起的扫描的游标 |

这些接口只读取或驱动 engine 已有的状态转移，对服务端的构建没有运行时代价。

## 跨 crate 的测试手段

别的 crate 的测试用到的手段是所在 crate 的公开接口，由同一份构建提供。它们只读取或驱动已有的状态，对服务端的构建没有运行时代价。

| 接口 | 含义 |
|---|---|
| `phantasm_runtime::EventLoop::new` | 不在任何核组里的事件循环 |
| `phantasm_runtime::testing::spin_until`、`eventually` | 在事件循环里等条件成立 |
| `phantasm_runtime::executor::run_ready_tasks` | 在事件循环之外执行本线程就绪的任务 |
| `phantasm_runtime::uring::tracked_operation_count` | 本线程的 reactor 登记的操作数 |
| `phantasm_slots::List::iter`、`check` | 链表从队首到队尾的遍历；两个方向的链接一致 |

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

- `just check` 以 `observe` 特性对 `wasm32-unknown-unknown` 检查 `phantasm-core`，连同它依赖的 `phantasm-slots` 与 `phantasm-cores`。
- `just lint` 分别在开启与不开启 `observe` 时检查 `phantasm-core`。
- 借着 engine 的类型（`Outcomes`、`Submitted`）只在 `phantasm-core` 内可见，它们的 `await_holding_invalid_type` 配置在 `crates/phantasm-core/clippy.toml`。
