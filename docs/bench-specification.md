# Phantasm 性能基准规范

本规范定义 Phantasm 的性能基准测试体系，给出试验空间的正交分解、负载契约、配置矩阵、观测指标、裁剪规则和执行规程。

## 模型

一次基准试验是一个确定性的映射，由输入负载与运行配置共同决定输出指标向量：

$$\text{Benchmark}: \quad \mathcal{W} \times \mathcal{C} \longrightarrow \mathcal{M}$$

- **负载空间 $\mathcal{W}$（Workload）**：客户端施加的请求流特征，决定被测系统的工作内容。
- **配置空间 $\mathcal{C}$（Configuration）**：服务端参数与硬件拓扑，决定被测系统的运行边界。
- **指标向量 $\mathcal{M}$（Metric）**：单次试验全量采集的外部表现、内部计数器差值与硬件资源消耗。

$\mathcal{W}$ 与 $\mathcal{C}$ 是自变量，试验总次数等于所选子集的乘积 $|\mathcal{W}' \times \mathcal{C}'|$。$\mathcal{M}$ 是零扰动观测的因变量，在每次试验中全量采集，边际试验次数为零。调用栈采样或动态探针（如 `perf record` 或 eBPF）会改变指令路径，归入专用的剖析配置，与常规性能试验隔离运行。

负载定义分为两层，职责相互独立：

- **领域契约层（Domain Contract）**：参数仅由外部业务特征与硬件物理常数（CPU 缓存容量、内存页大小、网络最大传输单元 MTU）决定。该层独立于内部代码常量，用于跨提交回归检验、架构演进对比与跨系统（如 Redis、Dragonfly）横向评测。
- **机制哨兵层（Mechanism Sentinel）**：参数直接锚定当前架构决策记录（architecture decision record，ADR）与模块导出的常量边界，取阈值两侧配对测试。该层随内部常量同步演进，用于守护特定快路径并量化内部机制的边界开销。

---

## 负载空间 $\mathcal{W}$

### 领域契约层

领域契约负载由五个正交子轴构成：协议语义、载荷量级、数据集状态、访问分布和施压模型。

**（1）协议语义（`Semantic`）**

按命令在服务端引发的状态转移与跨核协调范围划分：

| 标识 | 命令形态 | 覆盖的领域语义 |
|---|---|---|
| `NoKey` | `PING`、`HELLO 3` | 纯传输与 RESP3（Redis serialization protocol v3，Redis 序列化协议第 3 版）帧编解码 |
| `PointRead` | `GET` | 单键共享只读查询 |
| `PointWrite` | `SET`、`DEL`、`RPUSH`、`LPOP` | 单键独占状态修改与列表头尾操作 |
| `FanoutRead` | `MGET`（10 键、80 键）、只读 `MULTI`/`EXEC` | 多键原子快照读取 |
| `AtomicWrite` | `MSET`（10 键、50 键）、读写 `MULTI`/`EXEC` | 多键可串行化原子写入 |
| `BlockingQueue` | 生产者 `RPUSH` + 消费者 `BLPOP` | 空队列阻塞挂起、元素到达唤醒与超时取消 |

**（2）载荷量级（`Payload`）**

按硬件缓存行与网络传输单元的自然数量级划分：

| 标识 | 键长 | 值长 | 硬件与传输特征 |
|---|---|---|---|
| `Tiny` | 16 B | 16 B | 单个 CPU 缓存行（64 B）可容纳完整键值 |
| `Medium` | 24 B | 256 B～1 KiB | 典型结构化会话或缓存记录，单包可装入多个请求或响应 |
| `MixedVar` | 16 B～80 B | 16 B～512 B 均匀随机 | 变长键值覆盖写，持续触发内存分配器不同尺寸档的分配与回收 |
| `Large` | 24 B | 64 KiB | 跨越单个 TCP 段与常规内核接收缓冲块，吞吐受内存拷贝与网络带宽主导 |

**（3）数据集状态（`Dataset`）**

按工作集相对 CPU 缓存层级的驻留位置，以及键生命周期演化模式划分：

| 标识 | 总数据量或键数 | 存储演化特征 |
|---|---|---|
| `CacheHot` | $\le 1\text{ MiB}$（约 $10^2 \sim 10^4$ 键） | 完整驻留 L1/L2 缓存，剥离主存访问延迟，凸显指令路径与并发控制开销 |
| `DramSteady` | $1\text{ GiB} \sim 8\text{ GiB}$（$10^6 \sim 10^7$ 键） | 远超末级缓存（last-level cache，LLC），键总数恒定，反映主存随机访问下的稳态表现 |
| `Grow` | 空库连续写入至 $10^7$ 新键 | 键空间单调膨胀，持续触发索引结构扩容与新内存页映射 |
| `Churn` | 预热 $10^6$ 键后，在 $3 \times 10^6$ 键域执行 1:1 `SET` 与 `DEL` | 键高频增删，持续经历槽位回收、墓碑清理、局部扩容与分配器页回收 |

**（4）访问分布（`Distribution`）**

按并发请求在键空间上的重叠概率划分：

- `Uniform`：全键域均匀随机采样，并发请求冲突概率最低。
- `Zipfian`：幂律偏斜分布（偏斜系数 $s = 0.99$），少数热点键聚集读写流量，检验局部排队与非冲突请求放行能力。
- `ContendedSet`：高并发多键请求集中读写同一极小键集（如 11 个键上的 11 键 `MSET`），制造持续的多分片交叉锁竞争。

**（5）施压模型（`Traffic`）**

按客户端并发度与请求发送节奏划分：

- **闭环延迟探针（`Probe`）**：单连接或极低并发（$C = 1$）、无流水线（$P = 1$），测量无排队干扰的单次往返延迟。
- **定率在线服务（`Paced`）**：中等至高连接数（$C \in \{200, 2,000\}$）、流水线深度 $P \in \{1, 10\}$，按饱和吞吐的 50% 与 80% 恒定速率发压，测量真实排队下的分位延迟。
- **闭环吞吐饱和（`Saturate`）**：多连接（$C \in \{32, 200, 2,000\}$）配合流水线（$P \in \{10, 32, 100\}$）全速发压，测量服务端吞吐上限。

### 机制哨兵层

机制哨兵直接引用内部模块常量，在进程内基准（各 crate 的 `benches/`）或定向端到端基准中成对检验快慢路径切换点：

| 守护模块与参考文档 | 边界常量 | 对照组设计 | 检验目标 |
|---|---|---|---|
| 紧凑字节表示（[ADR 0002](adr/0002-extendible-hash-store.md)） | `KEY_INLINE_CAPACITY`（22 B）、`VALUE_INLINE_CAPACITY`（30 B） | `INLINE` 与 `INLINE + 1`；堆切片等长覆盖与变长覆盖 | 核对短键值内联零分配收益，确认等长覆盖原地复用生效 |
| 可扩展哈希表（[ADR 0002](adr/0002-extendible-hash-store.md)） | 单段上限 14,336 槽位；活键比阈值 50%（7,168）与 75%（10,752） | `D = 0` 单段直通与 `D > 0` 目录寻址；三种活键比例下的段满处置 | 核对目录寻址额外开销，约束单段分裂与墓碑清理的最大单步停顿 |
| 帧解析与单元内联（`wire`、`vocabulary`） | `INLINE_ARGUMENT_CAPACITY`（4）、`Unit` 内联操作数（2） | 参数数 $\le 4$ 与 $> 4$；单元操作数 $\le 2$ 与 $> 2$ | 确认常规单键命令零临时容器分配，批量命令一次分配到位 |
| 接收缓冲与轮询让出（`server`、`uring`） | `max_frames_per_poll`（64）、`provided_buffer_size`（16 KiB） | 流水线深度 $P = 32$（原地定界）与 $P = 128$（第 64 帧让出拷入 `UnprocessedInput`） | 量化深流水线跨轮让出引发的额外内存拷贝成本 |
| VLL 准入与续扫（[ADR 0003](adr/0003-resumable-sweep.md)、`crates/phantasm-core/benches/vll.rs`） | `BUCKET_BITS`（16）、`SWEEP_BUDGET`（128） | `access`、`admit`、`advance`、`depart`、`grants_at_tail` 单步耗时；队列深度 $\le 128$ 与 $> 128$（挂起游标续扫） | 守护单线程 VLL 核心原语开销与超预算游标续扫吞吐 |

---

## 配置空间 $\mathcal{C}$

运行配置由四个正交维度组成，对应 `ServerConfig` 与宿主机资源分配：

| 配置维度 | 参数或环境控制 | 标准取值集合 | 评测目标 |
|---|---|---|---|
| **核数阶梯（`cores`）** | `--cores N` + 物理核绑定 | $N \in \{1, 2, 4, 8, 16, 32, 64\}$ | $N = 1$ 为无 VLL、无核间通信的单线程基线；$N > 1$ 测量同 NUMA（non-uniform memory access，非统一内存访问）节点内及跨 Socket 的扩展比 |
| **键放置亲和性（`placement`）** | 客户端路由策略 | `Local`（仅访问本连接所在核的键）、`Random`（全键域无感知访问）、`Tagged`（以 `{tag}` 将多键聚簇到单核） | 分离每核独立执行上限与核间邮箱、`IORING_OP_MSG_RING` 唤醒及跨核内存释放的代价 |
| **VLL 桶位数（`vll_bucket_bits`）** | `ServerConfig::vll_bucket_bits` | 缺省 `16`（每分片 65,536 桶）、高碰撞对照 `10`（1,024 桶） | 量化桶哈希假冲突对排队率与扫描频率的影响 |
| **I/O 缓冲与水位（`io_limits`）** | `--buffer-count`、`--buffer-size`、`global_output`、`limits.output` | 缺省池（每核 $256 \times 16\text{ KiB}$）与高带宽池；缺省输出水位（单连接 $256\text{ KiB} / 64\text{ KiB}$） | 验证高连接数或大载荷下接收缓冲池耗尽与输出水位停读的边界 |

### 结构有效性约束

以下组合在结构上等价或恒定退化，在生成试验计划时直接剪枝：

1. `cores = 1` 时，`placement` 的全部取值与 `vll_bucket_bits` 的全部取值均坍缩为同一执行状态，仅运行一组默认配置。
2. `Semantic = NoKey` 时，请求停留在协议层返回，`Dataset`、`Distribution`、`placement` 和 `vll_bucket_bits` 均无作用，仅按 `cores` 与 `Traffic` 组合运行。
3. `Distribution = ContendedSet` 依赖小基数热点键集，仅与 `Dataset = CacheHot` 组合。

---

## 指标向量 $\mathcal{M}$

每次试验在测量窗口开始时刻 $t_0$ 与结束时刻 $t_1$ 各采集一次服务端共享内存指标快照（`phantasm-stat --json`）与操作系统进程统计，连同压测客户端输出共同构成三维指标向量。常规试验期间日志级别固定为 `warn` 或 `error`，保持热路径零日志开销。

### 客户端黑盒指标

客户端指标反映端到端服务质量：

| 指标名称 | 单位 | 定义与判读准则 |
|---|---|---|
| `throughput_ops_sec` | ops/s | 测量窗口内完成的命令总数除以窗口时长；多键命令同时折算键操作吞吐 `keys_sec` |
| `bandwidth_mb_sec` | MiB/s | 应用层有效读写字节速率，评估大载荷下的内存拷贝与套接字吞吐上限 |
| `latency_p50_us` | µs | 中位数往返延迟，表征无排队常态下的热路径耗时与固定跨核往返延迟（round-trip time，RTT） |
| `latency_p99_us`、`latency_p999_us` | µs | 高分位尾延迟，表征段分裂、VLL 锁等待、核间唤醒延迟与事件循环大轮次的影响 |
| `latency_max_us` | µs | 测量窗口内的最坏单次延迟，捕捉偶发停顿尖峰 |
| `unblock_latency_p99_us` | µs | 仅 `BlockingQueue` 采集：从生产者发出 `RPUSH` 到阻塞消费者收到元素的唤醒延迟 |
| `run_spread_pct` | % | 重复运行中 $(\max - \min) / \text{median} \times 100\%$，度量试验可重复性与环境噪声 |

### 服务端白盒诊断指标

白盒指标由 $t_1$ 与 $t_0$ 两次 `ClusterSnapshot` 的计数器差值 $\Delta$ 或窗口内采样极值计算得出，用于将外部吞吐或延迟变化精确定位到内部子系统：

| 子系统 | 导出指标与计算公式 | 物理含义与回归信号 |
|---|---|---|
| **单元路径分流** | `local_fast_ratio` $= \Delta\text{units\_local\_fast} / \Delta\text{units\_total}$<br/>`local_contended_ratio` $= \Delta\text{units\_local\_contended} / \Delta\text{units\_total}$<br/>`remote_single_ratio`、`multi_shard_ratio` | 核实流量按预期落入本核同步快路径、本核冲突排队、远端单分片或跨分片协议 |
| **VLL 准入与对齐** | `vll_queue_rate` $= \Delta\text{vll\_admitted\_queued} / (\Delta\text{vll\_admitted\_granted} + \Delta\text{vll\_admitted\_queued})$<br/>`anchor_rate` $= \Delta\text{vll\_anchored} / \Delta\text{units\_multi\_shard}$<br/>`advance_per_multi_unit` $= \Delta\text{vll\_advanced} / \Delta\text{units\_multi\_shard}$<br/>`realignment_rate` $= \Delta\text{vll\_realignments} / \Delta\text{units\_multi\_shard}$ | 度量分片锁排队比例、跨分片单元遇到后缀已授予冲突时顺延锚定（`anchored`）的比例，以及协调者收敛最大锚定键时驱动落后分片前移对齐（`Advance` / `realignments`）的频率 |
| **选择性竞争分析（SCA）** | `sweeps_rate` $= \Delta\text{vll\_sweeps} / (t_1 - t_0)$<br/>`sweep_yield` $= \Delta\text{vll\_sweep\_granted} / \Delta\text{vll\_sweep\_scanned}$<br/>`$\Delta\text{vll\_sweep\_budget\_exhausted}$`、`vll_sweep_max_scanned` | 评估扫描任务唤醒频率、每次扫描解锁的有效产出比，以及 128 项预算耗尽触发挂起续扫的频次 |
| **核间邮箱与负载均衡** | 峰值 `mailbox_inbound_depth`、`mailbox_outbound_segments`<br/>`core_skew` $= \max_i(\Delta\text{commands}_i) / \text{mean}_i(\Delta\text{commands}_i)$ | 识别核间通道积压、突发段分配膨胀与热点分片引起的单核瓶颈 |
| **I/O 环与事件循环** | `$\Delta\text{provided\_buffers\_enobufs\_total}$`、峰值 `output_buffer_bytes`<br/>`avg_busy_per_round_us` $= \Delta\text{busy\_nanos} / \Delta\text{rounds} / 10^3$<br/>峰值 `event_loop_max_round_us` | `enobufs > 0` 指示接收缓冲池欠配；`max_round_us` 升高直接对应单核长轮次停顿引起的尾延迟毛刺 |
| **协议异常基线** | `$\Delta\text{commands\_rejected\_total}$`、`$\Delta\text{wrongtype\_errors\_total}$` | 常规性能基准中二者恒等于 `0`；大于 `0` 即表明压测负载存在非法命令或键类型污染 |

### 硬件与系统资源指标

资源指标由操作系统接口与硬件性能监控单元（performance monitoring unit，PMU）给出：

- **单操作 CPU 成本（`cpu_ns_per_op`）**：进程在测量窗口内消耗的用户态与内核态 CPU 总时间除以总完成命令数，即 $\Delta(\text{utime} + \text{stime}) / \Delta\text{commands}$。
- **微架构效率（按需挂接 `perf stat`）**：每操作指令数（`instructions / op`）、每周期指令数（instructions per cycle，IPC）、末级缓存缺失率（`LLC-load-misses / op`）和分支预测失误率。
- **单键内存足迹（`bytes_per_key`）**：稳态装填完成后 $(\text{RSS}_{\text{loaded}} - \text{RSS}_{\text{idle}}) / \text{shard\_keys}$，以及 `Churn` 负载结束后的驻留集大小（resident set size，RSS）留存比，检验内存碎片与分配器页回收效率。

---

## 标准基准套件与裁剪矩阵

为将试验复杂度从 $|\mathcal{W}| \times |\mathcal{C}|$ 乘积收敛为线性规模 $|\mathcal{W}_0| + |\mathcal{C}_0|$，标准套件采用**正交锚点十字裁剪**，分为核心回归套件、扩展扫描套件与组件微基准套件三组。

### 核心回归套件（Core Suite）

核心套件固定配置为单核基线（`cores = 1`）与四核标准部署（`cores = 4, placement = Random`），遍历 10 个正交负载基向量。每个用例改变一个主导负载特征，并给出可直接复用的 `redis-benchmarks-specification`（简称 RBS）上游规格名称：

| 编号 | 用例名称 | 负载坐标（语义 / 载荷 / 数据集 / 分布 / 施压） | 对应的 RBS 规格或构造方式 | 主导检验路径 |
|---|---|---|---|---|
| `B01` | `wire-ping` | `NoKey` / — / — / — / `Saturate(C=200, P=10)` | `memtier_benchmark-nokeys-connection-ping-pipeline-10` | io_uring 收发、帧切分与 `Outbox` 批次冲刷上限 |
| `B02` | `kv-point-tiny` | `PointRead` + `PointWrite` / `Tiny(10B)` / `DramSteady(1M)` / `Uniform` / `Probe(1,1)` & `Saturate(100,32)` | `memtier_benchmark-1Mkeys-string-get-10B`（含 `-pipeline-50`）与同规模 `SET` | 内联键值快路径、单核峰值吞吐与单跳跨核延迟 |
| `B03` | `kv-mixed-1k` | 1:1 `SET`+`GET` / `Medium(1KiB)` / `DramSteady(1M)` / `Uniform` / `Saturate(200,10)` | `memtier_benchmark-1Mkeys-string-setget200c-1KiB-pipeline-10` | 堆分配键值读写、等长原地复用与跨核值释放 |
| `B04` | `kv-varlen-zipf` | 9:1 `GET`+`SET` / `MixedVar(10B..600B)` / `DramSteady(100K..1M)` / `Zipfian` / `Paced` & `Saturate` | `memtier_benchmark-playbook-session-caching-string-100k-sessions` 与 `...-get-mixed-embstr-raw-pipeline-100-randomdata` | 变长堆分配回收、内联与堆分支混跑及热点分片排队 |
| `B05` | `kv-large-64k` | `PointRead` / `Large(64KiB)` / `DramSteady(25K)` / `Uniform` / `Probe(1,1)` & `Saturate(32,10)` | `memtier_benchmark-25Kkeys-string-get-64KiB` | 跨块接收、大响应编码带宽与输出水位背压 |
| `B06` | `store-grow-churn` | `PointWrite` / `Tiny(10B..32B)` / `Grow(0->10M)` & `Churn(1M/3M)` / `Uniform` / `Saturate(100,1)` | `memtier_benchmark-10Mkeys-string-set-grow-10B` 与 `...-string-key-churn-rehash-32B` | `ExtendibleMap` 目录翻倍、单段分裂与墓碑三级清理尾延迟 |
| `B07` | `multi-mget-fanout` | `FanoutRead(10, 80)` / `Medium(100B)` / `DramSteady(5M..10M)` / `Uniform` / `Saturate(200,10)` | `memtier_benchmark-5Mkeys-string-mget-100B-10keys-pipeline-10` 与 `...-10Mkeys-string-mget-80keys-100B-multitenant-tagged` | 跨分片只读 1 RTT 预读、单向 `Depart` 与长 `{tag}` 键路由 |
| `B08` | `multi-mset-uncontended` | `AtomicWrite(10)` / `Medium(100B)` / `DramSteady(1M..10M)` / `Uniform` / `Saturate(200,1)` | `memtier_benchmark-1Mkeys-load-string-mset-10-keys-with-100B-values` | 无冲突跨分片两阶段加锁（two-phase locking，2PL）两往返吞吐 |
| `B09` | `multi-mset-contended` | `AtomicWrite(11)` / `Tiny(12B)` / `CacheHot(11)` / `ContendedSet` / `Saturate(50,10)` | `memtier_benchmark-11keys-mset-overwrite-11-pairs-12B-pipeline-10-50_conns` | 极端跨分片冲突下的队尾顺延锚定、`Advance` 前移对齐与游标续扫 |
| `B10` | `list-push-blpop` | `PointWrite(RPUSH)` & `BlockingQueue` / `Tiny(10B..32B)` / `CacheHot` / `ContendedSet` / `1P + 100C` | `memtier_benchmark-10Kkeys-load-list-rpush-bulkload-pipeline-50` 及将 `...-Nclients-blpop-1key-rotated-pipeline-1` 生产者改为 `RPUSH` | 批量列表追加、等待者挂起与跨核 `HandedOff` 唤醒延迟 |

### 扩展与调优扫描套件（Scaling Suite）

在发布版本或改动核心运行时、邮箱、分配器与 VLL 协议时，固定选取 `B02`、`B03`、`B07`、`B08` 和 `B09` 五条基向量，沿配置轴执行三项扫描：

1. **多核扩展阶梯**：固定 `placement ∈ {Local, Random}`，扫描 `cores ∈ {1, 2, 4, 8, 16, 32, 64}`，绘制理想本核线性加速曲线与全随机跨核扩展曲线。
2. **连接规模阶梯**：固定 `cores ∈ {8, 64}`，扫描客户端连接数 $C \in \{1, 32, 200, 2,000, 5,200\}$，检验每核连接名额、轮询公平性与尾延迟拐点。
3. **饱和度-延迟曲线（Throughput-Latency Curve）**：固定 `cores ∈ {8, 64}` 与匹配的饱和连接数，从 20% 峰值吞吐按 15% 步长递增发压速率直至饱和，定位满足 `p99 <= 1 ms` 服务等级目标的最大可用吞吐。

### 组件微基准套件（Micro-bench Suite）

在进程内直接测量核心数据结构与子系统的单步成本：

- `crates/phantasm-core/benches/vll.rs`：测量 `Vll::access`、队尾 `admit`、队首 `depart` 和 `grants_at_tail` 的单次纳秒耗时。
- `crates/phantasm/benches/kv_load.rs`：受控进程内客户端线程，对比 `PHANTASM_CORES` 与 `PHANTASM_KEYS ∈ {local, random}` 下的批次往返延迟与吞吐。

---

## 执行规程与有效性判据

### 软硬件环境隔离

1. **CPU 拓扑与核隔离**：服务端与压测客户端绑定在互不重叠的物理核集合上，避开同一物理核的超线程兄弟核；跨 Socket 机器优先将客户端与服务端置于同一 NUMA 节点，评估跨 NUMA 扩展时显式记录拓扑。
2. **频率与电源管理**：Linux 宿主机将 CPU 调频策略设为 `performance`，禁用透明大页动态合并抖动，锁定套接字缓冲区上限与文件描述符限额（`ulimit -n` 高于最大连接数的两倍）。
3. **协议与客户端约定**：Phantasm 唯一支持 RESP3，运行 `memtier_benchmark` 等外部压测工具时显式指定 `--protocol resp3`，并确保压测端线程自身的 CPU 利用率低于 80%，保证瓶颈位于服务端。

### 测量窗口与统计要求

1. **预热与稳态**：含预热数据集的用例先以流水线批量写满目标键数，校验 `phantasm-stat` 报告的 `shard_keys` 等于预期键空间规模；正式测量前执行至少 5 秒的负载预热，待内存页分配与分支预测进入稳态后再开始计时。
2. **重复次数与聚合**：微基准测量窗口至少 3 秒，端到端基准单次测量窗口为 30 秒～180 秒；每个试验点至少独立重复运行 $R = 3$ 次（发版基线 $R = 5$ 次），主指标统一取各次运行的**中位数（median）**。
3. **无效试验剔除**：单次运行若满足以下任一条件，整次结果判为无效并中止导出：
   - $\Delta\text{commands\_rejected\_total} > 0$ 或 $\Delta\text{wrongtype\_errors\_total} > 0$；
   - 任一核槽位的 `interrupted == true` 或 `process_alive == false`；
   - 重复运行的 `run_spread_pct > 5%`（高竞争用例 `B09` 放宽至 `8%`），此时须排查宿主机背景噪声后重测。

### 回归判定准则

同一硬件平台上对比候选提交与基线提交时，同时满足以下条件方可判定无性能退化：

- **吞吐门禁**：`B01`～`B10` 任一用例的中位数 `throughput_ops_sec` 下降幅度不超过 3%（且大于两倍 `run_spread_pct` 时记为显著退化）。
- **延迟门禁**：`Probe` 与 `Paced` 模式下的 `latency_p50_us` 上升不超过 5%，`latency_p99_us` 上升不超过 10%。
- **白盒不变量门禁**：`Local` 放置下的 `local_fast_ratio` 保持 100%；常规负载下的 $\Delta\text{provided\_buffers\_enobufs\_total} == 0$；单键稳态内存开销 `bytes_per_key` 增长不超过 2%。
