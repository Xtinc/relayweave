# RelayWeave 系统架构与详细设计

本文描述 RelayWeave 1.1.0 的进程分工、控制协议、选路与数据转发。生命周期与所有权核对日期为 2026-12-24。附录 A 列出控制命令和报文示例，附录 B 按执行域索引源码，附录 C 记录所有权与排空约束，附录 D、E 保留演进记录和历史测量。示例配置中的取值与省略字段时的默认值分别列出。

| 文档 | 职责范围 |
|---|---|
| **本文** | 系统原理、协议、执行域、生命周期、工程取舍与验证依据。 |
| **[证书制作与部署](证书制作与部署.md)** | 证书签发与压缩包制作、文件部署、凭据轮换及认证排障。 |
| **[RelayWeave 打包与安装](RelayWeave打包与安装.md)** | 软件构建与打包、依赖、协议升级、安装和服务管理。 |
| **[HTTP 与 SOCKS5 代理](SOCKS5代理设计.md)** | 入口协商、域名解析、上游建连、请求边界与 UDP 关联隔离。 |

---

## 1. 系统上下文与架构总览

### 1.1 设计目标与核心职责

RelayWeave 在 Consumer Agent 的本地监听端口和 Producer Agent 的目标服务之间建立中继。两端可以接入同一个 Node，也可以借助最多 8 个 Node 组成的路径跨区域转发。Agent 可同时发布和消费服务。

1. **控制与业务分离**。Agent 与 Node、节点与 Master 通过 mTLS 交换 CBOR 控制消息。NodeLink 在接入完成后使用 32 字节二进制帧头转发业务，复用载荷缓冲。
2. **四种业务协议**。TCP/TLS 保留双向半关闭，UDP/DTLS 保留报文边界并支持按路径 MTU 协商分片。TLS 和 DTLS 在两端 Agent 之间加密。
3. **执行域与所有权**。项目使用独立版 Asio 和 C++20 协程。Node 有四个单线程执行域，Agent 有两个。跨域操作通过投递和有界通道协调，共享计数器与索引按访问方式使用原子操作或互斥锁。
4. **路径选择**。Agent 为新会话优先检查配置路径，必要时按 ICMP 测量、带宽余量与中继惩罚选路。存量会话保持原路径。
5. **流控与调度**。多跳 TCP/TLS 使用逐跳信用窗口和按流交错的公平队列。UDP 队列满时丢包，保留健康的 Flow。

---

### 1.2 部署角色与网络拓扑

RelayWeave 体系包含以下核心进程角色与拓扑层级：

```mermaid
flowchart TB
    subgraph cluster["RelayWeave 集群"]
        M["Master：成员管理与路径事务"]
        A["Slave：入口 Node"]
        B["Slave：中继 Node"]
        C["Slave：出口 Node"]
        M <-->|"集群控制 mTLS"| A
        M <-->|"集群控制 mTLS"| B
        M <-->|"集群控制 mTLS"| C
        A <-->|"按需 TCP/UDP NodeLink"| B
        B <-->|"按需 TCP/UDP NodeLink"| C
    end
    App["本地客户端"] <--> Consumer["Consumer Agent"]
    Consumer -.->|"主控 Node：mTLS 信令，可代转入口请求"| M
    Consumer <-->|"业务数据接入"| A
    Producer["Producer Agent"] -.->|"mTLS 控制与服务注册"| C
    C <-->|"业务数据接入"| Producer
    Producer <--> Target["目标服务"]
```

#### 进程角色定义

1. **RelayNode (Master)**：
   - 集群控制协调中心。管理节点接入（`ClusterJoin`）、生成集群授权纪元（`Epoch`）、维护单调递增的成员版本（`version`）、下发全局成员列表（`TopologyMembers`）。
   - 路径事务协调者：负责全路径 Flow 的两阶段安装与授权事务（`FlowPrepare` -> `FlowCommit`），维护 8 节点位图状态。
   - 控制信令交换机：在集群节点间路由定向控制单播（Unicast）和全网广播（Broadcast）。
   - 同时具备普通 RelayNode 的全部数据面与业务接入承载能力。
2. **RelayNode (Slave)**：
   - 业务边缘与核心骨干节点。主动向 Master 发起集群长连接并维持心跳。
   - 暴露公共接入端口：向 Agent 提供控制连接、TCP/TLS/UDP/DTLS 业务接入端口。
   - 建立并维护与相邻节点的共享数据传输管道（`NodeLink`），执行高性能二进制分帧转发、逐跳信用流控与 FairQueue 调度。
   - 由 `NodeSession` 提供公共状态和取消操作，`SingleSession`、`MultiSession` 各自运行完整的建立、转发和收尾流程。
3. **RelayAgent (Consumer 客户端代理)**：
   - 部署在客户端侧（如办公终端、边缘采集机）。
   - 拥有本地监听转发器（`Forwarder`），将本地端口（如 `127.0.0.1:10022`）映射为远端集群服务名（如 `service: prod-ssh`）。
   - 与主控 Node 保持控制长连接，按配置查询服务位置与拓扑快照，基于链路成本自主计算最优入口与中继路径，发起建连并桥接流量。
4. **RelayAgent (Producer 服务端代理)**：
   - 部署在目标业务服务器侧或同网段跳板机上。
   - 配置并导出本地真实服务（如 `target_host: 127.0.0.1` 和 `target_port: 22`），向主控 Node 发起 `ServiceRegister` 注册服务条目。
   - 监听 Node 派发的 `RelayOffer` 请求，与真实业务服务建连，并反向连接 Node 数据端口完成流量对接。
5. **RelayDashboard**：
   - 独立的集群可视化与监控面板，通过控制通道查询 Node 运行指标、拓扑快照、近期事件与流量统计。部署方式见 [Dashboard 说明](../dashboard/README.md)。
6. **RelayWeave Proxy**：
   - 独立运行的应用代理。可直接接受客户端连接，也可作为 Producer 的普通 TCP/TLS 服务目标。Proxy 自行解析域名并连接上游，不参与集群控制或选路。
   - [代理示例](../proxy/proxy.example.json)在回环地址监听 SOCKS5 11080 和 HTTP 11081。SOCKS5 UDP 使用单独的动态端口，发布 TCP 入口不会自动转发 UDP 数据。

---

### 1.3 核心实体与概念模型

系统内运行着若干高度解耦且生命周期明确的核心实体：

| 实体名称 | 作用域与归属 | 生命周期与核心职责 |
|---|---|---|
| **Service** | Node 本机注册表 | Producer 注册服务名和协议，目标地址只保留在 Producer。服务名在同一 Node 内唯一，跨节点通过查询发现。 |
| **NodeSession** | Node 进程内 (`control_io`) | 代表 Node 上的一次中继业务会话实例。基类持有公共状态与数据任务；SingleSession、MultiSession 各自以完整 run 负责建立、错误处理和关闭，并提供对应的消息匹配、鉴权和状态报告。 |
| **AgentSession** | Agent 进程内 (`transfer_io`) | 代表 Agent 端一次具体的客户端业务连接。持有本地 socket 与远端 Node 数据 socket，负责首帧认证（`RelayAttach`）、全双工流拷贝以及半关闭收尾。 |
| **Flow** | 跨节点逻辑通道 | 跨越 2～8 个节点的端到端数据传输流，由 64 位 `flow_id` 与集群纪元 `epoch` 唯一标识。在两端挂接 `FlowStream` 或 `FlowDatagram`，在中间跳挂接相邻的 `NodeLink`。 |
| **NodeLink** | 两相邻 Node 间物理通道 | 两个相邻 RelayNode 之间基于 TCP 或 UDP 建立的长生命周期物理传输链路。复用承载该链路上的所有并发 Flow，负责固定二进制分帧、心跳保活、信用合并与公平排队。 |
| **Epoch** | 集群授权纪元 | 64 位无符号整数。Master 启动时生成非零随机值，在该 Master 生命周期内保持不变。成员变更递增独立的 `version`；Flow 授权校验 Epoch、Master、路径成员及其地址，防止失效路径继续承载流量。 |

---

### 1.4 网络接口与端口划分

下表列出 Node 的端口分工。集群控制端口只在 Master 监听，其余入口由两种角色共同提供。

| 示例端口 | 传输 | 配置项 | 对端与协议 |
|---|---|---|---|
| 18443 | TCP/mTLS | `control.port` | Agent 控制通道，4 字节长度前缀 + CBOR 控制帧。 |
| 18444 | TCP | `tcp.port` | TCP/TLS 共用的数据入口；Node 发送 32 字节连接编号，Agent 经控制 mTLS 授权绑定后传输业务。 |
| 18445 | UDP | `udp.port` | Agent 先用独立 CBOR `relay.attach` 报文接入；业务报文携带 8 字节 `session_id`。 |
| 18447 | TCP/mTLS | `cluster.control_port` | Master 监听集群控制；Slave 使用 `cluster.address` 和此端口连接 Master。 |
| 18448 | 普通 TCP/UDP | `cluster.tcp_port` / `cluster.udp_port` | NodeLink；TCP 先交换 CBOR `link.attach` / `link.attached`，后续使用二进制帧；UDP 还带 8 字节 link ID。 |

Node 与 Agent 使用公共 `protocol/NodeAddress` 选择网络地址。Node 根级配置 `network_ports`，
内部采用 `std::array<Entry, 4>` 加有效数量，保存 1～4 个唯一且非空的标签与地址，必须包含 `default`：

```json
{
  "network_ports": [
    {"label": "default", "address": "203.0.113.10"},
    {"label": "vpc-a", "address": "192.168.1.10"},
    {"label": "lo:host-a", "address": "127.0.0.1"}
  ]
}
```

全部条目从配置读取，不内置 `lo`。`default` 支持主机名或有效单播 IPv4，其余地址必须为有效单播 IPv4。
地址有效性在构造或解码时校验，序列化和查询不重复校验；主机名交由现有 resolver 解析，不另行实现 DNS 名称规则。
Agent 只缓存按自身标签选定的地址；Dashboard 只校验展示所需的报文结构，不重复 Node 的地址校验。
不同标签可以对应同一地址；回环标签由部署者限定到具体机器，不同机器不能共享回环标签。
条目按标签排序，配置顺序不影响集合身份。输入标签精确匹配，未命中时使用 `default`。

NodeLink 与 Node 间探测从双方共同的非 `default` 标签中按字典序选取第一个，没有共同标签时使用 `default`。
建链两端根据成员元数据复核选择结果。Agent 根级配置单个 `network_label`，缺省为 `default`，
用同一标签选择每个 Node 的探测和 TCP/TLS/UDP/DTLS 接入地址，服务方与访问方分别选择。
内网连接失败不自动回退公网，也不迁移存量会话。
UDP 沿用单一监听 socket 和系统的回包源地址选择；多地址部署需保证回包源地址与 Agent 选择的目的地址一致。
同网段多个本地地址使用通配监听时，需相应配置监听地址或系统路由，标签组件不改变 UDP 源地址选择。

成员宣告、拓扑、服务定位、节点识别与业务接入通知统一携带 `network_ports` 数组，
地址或标签变化时关闭涉及的旧 NodeLink 及 Flow；Flow Prepare 的成员快照保存完整地址集合。
Agent 在所选地址变化时更新探测目标并清除路径缓存；已知节点以最新拓扑地址为准，
服务发现和主控地址仅补充拓扑尚未包含的节点。现有直连会话继续运行，新连接使用新的宣告。
首次 Agent 控制连接仍由 `server.host:port` 引导；Slave 连接 Master 仍使用 `cluster.address:control_port`。
旧 `control.advertise_address`、`cluster.label` / `label_address` 及单地址宣告均明确拒绝，Node/Agent/Dashboard 必须配套升级。

监听配置保持不变：TCP 使用 `tcp.address` 与 `cluster.tcp_port`，UDP 使用 `udp.address`
与 `cluster.udp_port`。混合部署应使监听覆盖两类入口，例如监听 `0.0.0.0`，并确保实际
路由和 NAT 后的 UDP 源地址符合公布地址。标签信息随集群成员协议传输，Node 应统一升级，
新版本拒绝缺少标签元数据的旧集群消息。控制通道和 NodeLink 端口配置不变。

---

### 1.5 核心设计原则与架构约束

为了在多云与跨地域复杂网络下兼顾极致性能与工程可控性，RelayWeave 在系统设计与协议实现中遵循以下核心原则与运行约束：

1. **数据面与控制面分离**：
   - 业务载荷在数据面上流转时，不进入 JSON、CBOR 或动态反射序列化框架，采用定长二进制帧头 `LnkFrameHeader` 与 `DatagramHeader` 通过显式大端编解码进行封装。
   - 接入握手阶段的 `RelayAttach` 等信令通过轻量 CBOR 控制帧进行交换，兼顾灵活性与解析效率。
2. **有界中继跳数与位图状态追踪**：
   - 一条 Flow 路径包含的节点数限制在 **2 到 8 个节点**之间（`[2, max_flow_nodes]`，其中 `max_flow_nodes = 8`）。
   - Master 使用单字节无符号整数（`uint8_t`）按位（`1 << node_index`）跟踪各节点在 `FlowPrepare`、`FlowCommit`、`FlowClose` 阶段的确认应答，通过 `O(1)` 位操作更新事务确认进度。
3. **事件驱动的 Flow 生命周期管理**：
   - Flow 路径在两阶段提交成功后持续有效，直至显式关闭或授权失效，不依赖周期性的心跳续租机制。
   - Flow 触发释放的典型事件包括：Agent 主动释放或主控断开；Master 纪元变化、路径节点离线或地址变化导致授权失效；承载 Flow 的物理 NodeLink 异常中断；业务数据传输完成（双向 FIN/EOF）、会话取消或进程停机触发显式关闭。
4. **端到端半关闭语义完整传递**：
   - TCP 与 TLS 业务在中继路径上完全保留标准 BSD Socket 的双向半关闭（Half-Close）能力。
   - TCP 写半关闭沿路径传递为对向 EOF 或 Flow `Fin` 帧；TLS 两端 Agent 用加密零长度业务帧传递单向 FIN，双向业务排空并完成 TLS 关闭后才向 Node 传递 TCP EOF。
   - Proxy、Agent 和 Node 的流式转发在首次转发 FIN 后开始计算空闲时间。反向数据转发会刷新期限，第二个 FIN 正常结束转发，连续 1 分钟无转发进展则取消并回收会话。
5. **UDP 拥塞保护与端到端分片**：
   - UDP 业务在队列满时采取尾丢弃策略，丢包保护健康流而不主动关闭 Flow。
   - 多跳 UDP 的 Flow 收发队列各容纳 132 包，NodeLink 共享 UDP 发送队列容纳 132 个业务包，另留 4 个控制帧位置。每片 500 字节时，65,467 字节的 UDP 报文需 131 片，DTLS 加密后四条记录各需 33 片。发送时不等待凑齐分片。
   - 单节点最大载荷 65,499 字节（`65507 - 8`），多节点最大载荷 65,467 字节（`65507 - 8 - 32`）。超出上限的数据报在入口直接丢弃。协商分片后，由发送 Agent 按方向切片，接收 Agent 重组。中继节点沿用已有数据报队列，逐片转发。


## 2. 节点架构与执行域模型

### 2.1 RelayNode 部件拓扑与四大独立执行域

RelayNode 采用经典的无共享（Shared-Nothing）事件驱动并发模型。为了消除高并发转发时的跨线程锁争用，RelayNode 将进程的核心执行逻辑划分为 **4 个独立且各由单个线程驱动的 Asio 执行域（`io_context`）**：

```mermaid
flowchart TB
    subgraph ctl["control_io：一个线程"]
        Registry["RegistryMgr / NodeControl / NodeMetrics"]
        Topology["Topology / ClusterMgr"]
        Manager["NodeLinkMgr / NodeSession"]
        Listeners["Agent 控制监听 / Master 集群控制监听"]
    end
    subgraph tcp["transfer_tcp_io：一个线程"]
        Pipeline["StreamPipeline / relay_tcp"]
    end
    subgraph udp["transfer_udp_io：一个线程"]
        Datagram["DatagramMgr：会话解复用与地址绑定"]
    end
    subgraph data["cluster_data_io：一个线程"]
        Flow["FlowProtocol：FlowState / 信用流控"]
        Link["LnkChannel：NodeLink / FairQueue"]
        Flow <--> Link
    end
    Manager -.->|"post / co_spawn"| Pipeline
    Manager -.->|"post / co_spawn"| Datagram
    Manager -.->|"post / 事件通道"| Flow
    Pipeline <-->|"FlowStream 有界跨域通道"| Flow
    Datagram <-->|"FlowDatagram 有界跨域通道"| Flow
```

#### 四大执行域详细职责

1. **`control_io`（控制执行域）**：
   - **驱动线程**：单线程运行。
   - **托管组件**：`RegistryMgr`、`Topology`、`NodeControl`、`NodeMetrics`、`NodeLinkMgr`（控制事务状态机）、`ClusterMgr`、`NodeSession` 容器。
   - **职责范围**：处理来自 Agent 的控制长连接（端口 18443）；Master 节点的集群控制监听（端口 18447）；服务注册与发现；拓扑测量数据聚合与快照生成；Flow 路径安装（`FlowPrepare` / `FlowCommit`）事务驱动；业务会话协调（`SingleSession` / `MultiSession`）。
2. **`transfer_tcp_io`（TCP/TLS 传输执行域）**：
   - **驱动线程**：单线程运行，使用普通调度，Linux 线程名为 `node-tcp`。
   - **托管组件**：唯一的 `StreamPipeline`。
   - **职责范围**：监听 TCP/TLS 共用数据端口（18444）；发送临时连接编号并等待控制授权绑定；负责 Agent 侧客户端 socket 与本地 `FlowStream` 端口之间全双工异步流式数据拷贝（`xfr_channel.h` 中的转发函数）。
3. **`transfer_udp_io`（UDP 传输执行域）**：
   - **驱动线程**：单线程运行，使用普通调度，Linux 线程名为 `node-udp`。
   - **托管组件**：`DatagramMgr`。
   - **职责范围**：独占监听公网 UDP 业务单端口（18445）；基于 8 字节 `DatagramHeader` 执行数据报解复用；维护客户端远端反射地址（Endpoint Mapping）；与本地 `FlowDatagram` 端口执行异步报文收发。
   - **收包流程**：`receive_datagram()` 统一完成会话查找、业务校验、转发和计数；多节点数据直接提交给 Flow，单节点数据改写对端 session 头后等待 UDP 发送。未命中会话的报文交给同步 `handle_attach()` 验证 ticket 并绑定来源。单节点发送前复制目的地址并保留流量统计对象，发送完成后不再访问可能已删除的 relay 条目；不增加逐包处理协程或转发结果对象。
4. **`cluster_data_io`（专网数据链路执行域）**：
   - **驱动线程**：单线程运行。
   - **托管组件**：`FlowProtocol`、`LnkChannel`、`std::pmr::synchronized_pool_resource` 载荷池。
   - **职责范围**：管理节点间物理 `NodeLink`（TCP/UDP 端口 18448）；执行 32 字节二进制定长帧头（`LnkFrameHeader`）封装与解包；运行 `FlowStream` / `FlowDatagram` 内部状态机；执行逐跳信用计数与返还计算；驱动 `FairQueue` 发送调度。

#### 对象所有权图谱与依赖生命周期

`main` 直接构造 `RelayNode`，所有工作线程退出后再销毁它。`RelayNode` 禁止拷贝和移动。`ClusterMgr` 和 `NodeSession` 通过 `RelayNode&` 访问节点，节点自身的异步任务借用 `this`。

`main` 加载配置并初始化 TLS 上下文后，把配置移交给 `RelayNode`。节点按值持有一份 `const NodeConfig`，先于固定模块构造，晚于这些模块析构。各执行域在运行期间只读配置。节点身份、地址和网口列表由加载器校验。集群收到的入群请求仍逐条检查远端身份和网口信息。

| 模块 | 配置来源 |
|---|---|
| `RegistryMgr` | 引用 `control`，读取服务总量和单会话注册上限。 |
| `StreamPipeline`、`DatagramMgr` | 分别引用 `tcp` 和 `datagram`，读取监听参数、容量和流量限制。 |
| `ClusterMgr` | 引用完整配置，使用 `cluster`、`channel` 和 `control.max_connections`。主节点的 `ClusterSession` 借用所属管理器，使用它的房间、通道配置、黑名单和节点日志。 |
| `Topology`、`NodeControl`、`NodeLinkMgr` | 引用 `cluster`。`NodeLinkMgr` 构造协议对象时还读取 TCP 和 UDP 监听地址。 |

`NodeMetrics` 只接收带宽数值。解析后的监听端点、集群当前成员和探测结果由对应模块管理。Agent 控制连接和集群控制连接的 `TLSChannel` 都借用本节点的 `config_.channel`。

`RelayNode` 按值持有全部固定模块，模块之间通过引用访问。`RelayNode::start()` 统一检查一次性启动。监听器、集群管理和拓扑模块由节点按顺序启动。启动中途失败时，节点进入 `Stopping`，主线程仍调用 `stop()`，让已经启动的任务完成收尾。`StreamPipeline` 和 `DatagramMgr` 借用同一个 `RelayIdAllocator`。节点按声明顺序构造模块，按相反的顺序析构。需要在查找表移除后继续执行独立 I/O、跨域关闭或处理后续回调的对象可以使用 `shared_ptr`。

```mermaid
flowchart TD
    Main["main"] --> Root["RelayNode"]
    Root --> Config["const NodeConfig"]
    Root --> Registry["NodeJournal / RegistryMgr / RelayIdAllocator"]
    Root --> Control["NodeControl"]
    Root --> Metrics["NodeMetrics"]
    Root --> Topology["Topology"]
    Root --> Cluster["ClusterMgr"]
    Root --> Manager["NodeLinkMgr"]
    Manager --> Protocol["FlowProtocol 值成员"]
    Protocol --> Link["LnkChannel / NodeLink"]
    Protocol --> Flows["FlowState / PMR 载荷池"]
    Root --> Pipelines["StreamPipeline / DatagramMgr"]
    Root --> Sessions["NodeSessionList：unique_ptr NodeSession"]
    Sessions --> Mode["SingleSession / MultiSession：具体会话与差异状态"]
    Sessions --> DataTask["SessionTransfer 值成员，按需启动一次"]
    DataTask -. "RelayTransport& 借用" .-> Pipelines
```

- **构造与析构次序**：成员声明顺序严格遵循依赖顺序。底层服务（如 `RegistryMgr`、`Topology`、`ClusterMgr`）优先声明，借用其引用的管理器（如 `NodeLinkMgr`、`NodeControl`）后声明。停机时先排空借用方的任务，再由 C++ 逆序析构释放依赖组件。
- **跨执行域通信协作**：
  - 各执行域内部的状态变量（如 `FlowState`、`NodeLink`、`NodeSession`）仅在其所属的单线程 `io_context` 上串行读写，杜绝锁争用；跨域共享的 `RelayIdAllocator`、服务访问者集合与同步 PMR 池分别使用内部同步机制。
  - 跨域信令触发：使用 `asio::post(target_executor, ...)` 或 `asio::dispatch`。
  - 跨域流式数据传递：使用 Asio 实验性并发通道 `asio::experimental::concurrent_channel`，其内部实现保证了不同执行域之间线程安全的数据推送与非阻塞等待。

RelayNode 在业务消息入口完成字段解析：`RelayRequest` 用于建立及 open 重试，取消和拒绝直接传递命令、来源与原因，`PeerEvent` 用于 peer 事件，attach 沿用 `RelayAttach`。NodeSession 接收这些普通值类型，不再读取入站 JSON。NodeSession 基类保存公共身份、期限、进度和停止原因；两个具体类各自的 run 主持完整根控制生命周期，SingleSession、MultiSession 是 Node 独占持有的具体会话，自身保存差异状态并运行业务，不再持有模式 variant 或 Router 回指。Single 直接保存 AttachPair，Multi 直接保存 AttachInfo。数据阶段直接调用 SessionTransfer；JSON 只在输入、输出边界出现，不作为内部请求镜像。

NodeSession 由 Node 会话容器独占持有，根协程完成处理器只借用会话地址；具体会话的 run 排空控制子协程、数据任务与 Flow 后才从容器删除它。代理的 ProxySession 使用同样的独占模型。NodeLink 待认证 socket 由握手协程的 unique_ptr 独占，accepting_ 只是停机时用于关闭 socket 的借用索引；握手结束先撤销索引，再销毁或移交 socket。远端 Flow 请求由 NodeLinkMgr 的 pending_opens_ 按值持有，open_flow 的非 Master 分支只借用容器条目；应答和失效处理更新结果并唤醒等待，不提前删除，等待退出时由同一清理范围移除条目。

AgentSession 保留共享所有权：除会话主协程之外，共享 UDP 监听任务还会独立等待向该会话发送数据，Forwarder 可能在会话主协程完成时先移除注册表中的条目。`NodeLinkMgr` 按值持有唯一的 `FlowProtocol`，协议禁止拷贝和移动。`FlowState` 持有端口，端口通过 `FlowProtocol&` 借用协议。跨域关闭和重置命令持有端口并校验其身份。协议主动关闭时，只通知端口清理本地队列。排队载荷只延长 PMR 资源寿命，不延长整个协议或 Node 寿命。完整的持有者、释放时点及审计依据见附录 C.2。

#### 配对状态与跨域准备

配对对象使用普通继承，共享基类均不依赖具体 Flow 类型：

```mermaid
classDiagram
    RelayPair <|-- LocalRelayPair
    RelayPair <|-- RemoteRelayPair
    LocalRelayPair <|-- StreamLocalPair
    LocalRelayPair <|-- DatagramLocalPair
    RemoteRelayPair <|-- StreamRemotePair
    RemoteRelayPair <|-- DatagramRemotePair
```

图中的 Stream/Datagram 类型分别是两个管理器在各自 .cpp 中定义的私有 `LocalPair` / `RemotePair`；头文件只保留前置声明。`RelayPair` 统一接入事件、closed/active、限速和计数绑定，提供虚析构与 `close()`；`LocalRelayPair` 实现双端接入等待、准备、独立激活及访问者回收，prepare 不开启转发或登记访问者；`RemoteRelayPair` 实现单端接入等待、驱动 Flow 绑定、绑定后关闭检查、计数绑定、激活与方向计数。具体派生类持有 socket、UDP session/source 和各自的 Flow 端口，覆盖 `close()`，远端类型另覆盖受保护的 `bind_flow()`。公共准备流程不依赖具体 Flow 类型，也不使用模板或统一 Flow 适配接口。

StreamPipeline 与 DatagramMgr 实现 `RelayTransport`，负责容量、ID、配对表及 UDP 来源绑定。每个 `NodeSession` 直接持有一个禁止拷贝和移动的 `SessionTransfer`，构造时按协议选择传输管理器并初始化跨线程通道。进入绑定阶段时调用 `start(Setup)`，多节点入口此时已经取得开流结果。控制侧保留建立期限，完整的 `Setup` 移入数据协程。协程借用传输管理器，按单节点或多节点调用 `install_local_pair()` 或 `install_remote_pair()` 获取凭据，再以同一个 UUID 依次调用 `prepare_pair()`、`activate_pair()`、`run_pair()` 和 `close_pair()`。

准备时，TCP/TLS 消费控制授权并绑定 socket，UDP 等待共享监听器确认来源。多节点端点在这一阶段跨一次 `cluster_data_io` 绑定 Flow。管理器在挂起的准备和转发操作期间持有配对对象。准备完成后直接返回 UDP 双向载荷预算，单节点取两端交集，多节点返回本端预算，流式连接返回零值。

控制面与数据任务通过有界 `concurrent_channel` 交换接入授权、继续通知与阶段事件。SessionTransfer 通过 `Event` 交付阶段通知。`running_` 只表示已启动的数据任务仍待完成确认。NodeSession 等待 Installed 后通知 Agent；TCP/TLS attach 经身份与 ticket 校验后提交给同一数据任务的授权入口，每个角色只授权一次，相同连接编号的重放幂等，冲突接入拒绝。流式管理器在该任务的 prepare 调用内等待授权、greeting 写完成及 socket 绑定；UDP 继续由共享接收循环验证 attach 并通知配对。Prepared 后 NodeSession 完成 peer 协调，发送继续通知并等待 Activated，随后才发送 `relay.ready`。ready 提交后再发送下一次继续通知以启动转发。数据任务按固定顺序执行，不另用命令载荷决定下一步；激活前在数据域再次检查原始建立期限。Finished 表示转发结束，端点仍保留到 NodeSession 完成 peer finished 协调并发起关闭。

阶段事件通道容量为 5，对应 Installed、Prepared、Activated、Finished、Stopped 各一次；授权通道容量为 2，每个角色成功提交至多一次；继续通知通道容量为 1，控制流程等待当前阶段确认后才推进下一步。授权去重记录和 `running_` 仅在 control_io 上读写，实际配对资源只在数据执行器上操作。

关闭时管理器先移除查找关联及 UDP bindings，再调用具体配对对象的 `close()`，最后释放 ID。具体类关闭 Flow/socket 或唤醒 UDP 结束事件，公共类负责关闭标记、接入唤醒与本地访问者回收。绑定期间关闭时，管理器协程仍持有对象；晚返回的 Flow 先交给具体配对对象持有，公共 prepare 检查 closed 后再次通过虚 close 回收它并抛出异常。因此具体 close 即使已标记 closed 也会关闭新交付的资源，本地访问者则通过清除已有 active 状态保证只回收一次。

安装、准备与激活事件的等待沿用会话原始绝对建立期限，重复消息不刷新期限。超时、控制断线或 peer/Flow 关闭使 NodeSession 退出阶段等待，会话一旦记录 `close_reason_`，公共授权入口就拒绝后续 attach。只有会话根协程调用 `SessionTransfer::stop()`，外部取消只请求根协程退出。若数据任务仍在运行，stop 在控制域直接调用 `cancellation_.emit()`。启动时通过 `bind_executor` 将完成处理器绑定到控制域，Asio 1.38.2 的 `co_spawn` 会将取消信号转交给数据执行器，中断授权等待、greeting 等待、Flow 绑定或转发 I/O。数据任务不借用 NodeSession；任务按引用借用管理器，多节点任务还按引用借用 `FlowProtocol`，Node 保证先排空会话再停止它们。取消转交只保留 Asio 内部信号，完成处理器借用 `SessionTransfer`。资源清理和 run() 返回后，由唯一的标准 co_spawn 完成处理器在控制域确认 Stopped，任务入口前取消也会收到确认；不使用手工完成闩锁或额外结束事件。NodeSession 在根任务的统一收尾路径禁用取消并等待完成，才能释放业务实例；不再维护独立的 binding_roles_/bindings_done_。异常通过通道原生 `std::exception_ptr` 完成参数传递，由 use_awaitable 自动抛出。Installed 事件用 `AttachResult` 携带单端或双端凭据，Prepared 事件用独立的 `UdpLimits` 字段携带预算。控制侧实际等待 activate 或 transfer 时才发送对应的继续通知。流式 socket 可能已有数据，因此必须等控制侧提交 Ready 后再开始转发。stop 独立负责取消与排空。Node 将接入、绑定与 peer 就绪协调统一记为 `prepare` 阶段，独立的 Flow、控制断线等诊断阶段继续保留。

单跳和多跳每个端点的数据生命周期均只有一个启动点。控制面仍需接收必要的阶段确认，跨线程通知并未消失；改造消除的是分散的跨域协程调用、attach 完成回调和控制面绑定任务记账。实际逐包转发不经过这些阶段通道。状态归属与验收依据分别见附录 C.1、E.1。

---

### 2.2 RelayAgent 部件拓扑与双执行域

`main` 直接构造 `RelayAgent`。它按值持有 `AgentRouting`、`NodeConnection`、`Forwarder` 和 `AgentControl`。这五个对象都禁止拷贝和移动，模块间通过引用借用。`NodeConnection` 按值持有解析器、连接套接字和重试定时器，以 `shared_ptr<TLSChannel>` 持有当前主控通道，直接向 `AgentControl` 报告主控就绪、消息和断开事件。主控失效时先清理旧连接的业务状态，再对旧通道调用 `disconnect()` 并释放管理器的强引用。重连退避可以和旧通道的 TLS 收尾重叠，每次重连创建独立通道。`ServerRoute` 对选定的通道保留弱引用，`AgentSession::attach()` 取得探测执行器后立即释放临时强引用。

`RelayAgent` 持有一份只读的 `AgentConfig`，先于所有模块构造，在线程退出、模块析构后释放。`AgentRouting` 直接引用这份配置来读取网络标签和路径节点数上限。路径节点数和 UDP 空闲超时的取值范围在加载配置时检查。每次连接或重连创建的 `TLSChannel` 都借用同一份 `AgentConfig::channel`。监听器借用对应的 `AgentForwardConfig`。服务索引和 Producer 会话借用对应的 `AgentServiceConfig`，业务 TLS 上下文由 `Forwarder` 持有。控制域和传输域各自维护请求号序列，共用跳过零值的分配逻辑。

```mermaid
flowchart TB
    subgraph ctl["control_io：一个线程"]
        Connection["NodeConnection：主控长连接"]
        Control["AgentControl：注册 / 发现 / 周期查询"]
        Routing["AgentRouting：探测 / 图计算 / 路径缓存"]
        Control <--> Connection
        Control <--> Routing
    end
    subgraph xfr["transfer_io：一个线程"]
        Forward["Forwarder：TCP 与 UDP 本地监听"]
        Session["AgentSession：建连 / 接入 / 双向桥接"]
        Forward --> Session
    end
    Session -.->|"RelayAgent::select_relay"| Control
    Control -.->|"路径、Epoch、主控回复路由"| Session
    Control -.->|"转交控制通知"| Forward
```

#### 双执行域职责

Agent 和 Node 工作线程保留普通调度策略，仅通过 `set_current_thread_name()` 设置 Linux 线程名；Agent 使用 `agent-control` / `agent-transfer`，Node 使用 `node-control` / `node-tcp` / `node-udp` / `node-data`。

1. **`control_io`（控制执行域）**：
   - 托管 `NodeConnection`：维护与主控 RelayNode 的安全 mTLS 控制通道（端口 18443），执行重连与心跳。
   - 托管 `AgentControl`：负责服务注册（`ServiceRegister`）；发起服务查询（`ServiceLookup`）；获取集群拓扑快照并更新探测目标。
   - 托管 `AgentRouting`：维护链路质量度量，执行有节点数约束的最短路径计算并管理本地候选路径缓存。
2. **`transfer_io`（传输执行域）**：
   - 托管 `Forwarder`：管理配置文件声明的所有本地监听器（`forwards`）。
   - 托管 `AgentSession`：每个进入的流式客户端连接或 UDP 客户端关联实例化一个 `AgentSession`，驱动数据传输与生命周期管理。

#### 跨域协作：`select_relay` 异步调用链

当本地客户端连接进入 `Forwarder`（运行在 `transfer_io`）时，选路与接入流程如下：
1. `Forwarder` 为客户端创建 `AgentSession`。会话在 `transfer_io` 上调用 `RelayAgent::select_relay()`，传入服务、目的节点、建立期限和配置路径。
2. `RelayAgent` 用 `co_spawn` 在 `control_io` 上运行 `AgentControl::select_relay()`。
   - `AgentControl` 检查服务位置（`service_locations_`）与请求期限；服务位置由服务发现循环预先查询并更新。
   - 确定目的 Node 后，调用 `AgentRouting::select_path()` 在图模型中计算到达目标 Node 的最佳路径及逻辑入口节点。
   - 使用直接持有的 `NodeConnection`，将逻辑入口记录在回复路由中，由主控 Node 代转控制请求。
3. 选路结果（包含路径列表、Epoch、逻辑入口与主控路由）打包返回给 `transfer_io`。
4. `AgentSession` 在 `transfer_io` 上提交开流请求，收到接入凭据后建立数据连接，等待业务就绪。

---

Consumer 提交 `relay.open` 后，AgentSession 每次被唤醒都检查端点、取消原因和原始截止时间。只有获得端点且未取消、未超时才能进入接入阶段。`attach_stream()` 完成 TCP/TLS 载体连接、读取连接编号并提交控制授权，`attach_udp()` 完成 UDP 连接、路径 MTU 探测并生成接入报文。`attach()` 统一等待 Ready，UDP 在等待期间每隔 500 毫秒重发接入报文，始终受原始截止时间限制。

AgentSession 用 `optional<RelayEndpoint>` 表示尚未获得或已获得的接入端点。端点保存地址、端口、uuid 和 ticket。安装前校验可选的 `flow_id`，UDP 另校验 `session_id`，直接生成报文头并按是否经过多跳设置载荷上限。会话只保留转发需要的结果。Forwarder 使用端点完成消息分派和去重，ServiceKey 和 RelaySelection 保存服务协议、选路及 epoch。

业务会话使用一个固定的 `relay.open_timeout_ms` 截止时间，覆盖选路、Node 信令、数据接入、TLS/DTLS 认证和服务确认。阶段限制只用于 DNS/TCP 连接（`server.connect_timeout_ms`）和实际 TLS/DTLS 握手（`channel.handshake_timeout_ms`），取其与剩余建立预算的较小值。读取连接编号、发送 UDP attach、TLS/DTLS 服务名和确认消息均直接使用原始建立截止时间，不为每次协议收发重新套用 connect timeout；宣布业务 Ready 前统一检查取消与总期限。

TLS 复制结束后，`finish_tls()` 用一个 `channel.disconnect_timeout_ms` 截止时间完成 close_notify、载体写半关闭和 EOF 校验，各步不续期。传输阶段不套用建立期限；Consumer UDP 的双向空闲回收、控制通道的心跳失联判定、Node 未绑定 socket 的准入期限和多跳 Finished 收尾分别保护不同资源，独立保留。

UDP 本地 forward 按 `(forward_id, 客户端 IP, 客户端端口)` 查找独立关联。每个监听器的 `clients` 把客户端 endpoint 映射到 `relays_` 有序表中对应条目的只读迭代器。插入其他会话不影响该迭代器。注销时先删除客户端索引，再删除会话条目。监听器在调用 `AgentSession::send_local_datagram()` 前复制会话的 `shared_ptr`，使挂起的发送可以安全完成。会话负责维护首包和活动时间，回包通过 `Forwarder::send_local_reply()` 使用原监听器和会话固定的客户端地址。不同客户端复用现有协议分别建立 Node session / Flow，Producer 为每个会话创建独立目标 socket；回包不会再根据最后一次本地发送者选择地址。

首包到来且服务可用、共享容量与建立并发允许时，先保存一份实际长度的 `optional<BytesBuf>` 首包并同步安装索引，再异步开始选路和 attach。建立过程中后续报文直接丢弃，不覆盖首包或延长绝对建立期限；零长度首包也会被保存。attach 返回并收到 ready 后按最终路径的载荷上限检查首包，超长则丢弃，否则发送；缓存保持到异步发送完成，随后清空并开放正常本地转发。本地收发保留原始报文边界，中继段按 §5.1.4 协商分片。首包不自动重放，未准入客户端没有额外等待表。没有预建会话池、自动重建或逐客户端重试定时器；新报文可在旧关联排空后重新触发建立。

Agent 在创建会话前检查 1000 个共享会话额度。建立、运行和关闭中的会话都占用额度，直到任务排空。所有 UDP forward 另共享 100 个 Consumer UDP 建立额度，达到上限时丢弃新客户端报文，不排队。Forwarder 在传输域启动这类会话时增加计数，在标记 Ready 时同步释放，建立失败则在排空时释放。每个会话至多保存一份首包（最大 65499 字节），释放任务时清空首包与 endpoint 索引。

Forwarder 的空闲回收任务只遍历各 UDP 监听器的 `clients`，检查周期为 idle timeout 与 1 秒的较小值。每次扫描耗时为 O(F + U)，F 为 UDP 监听器数，U 为 Consumer UDP 关联数。只有就绪、未取消且已完成首包处理的关联才参与超时判断。合法出站业务报文成功发送、通过长度/session 校验的入站业务报文更新活动时间，空包也算活动；建立期间丢弃、超长或无效报文不续期。默认空闲 60 秒后通过现有 cancel 链路释放两端会话、目标 socket、Node 配对和 Flow。服务下线、服务所在 Node 改变或主控断开时取消原关联；重复的同位置通知不重建会话。关联索引在任务排空后按 endpoint 和 request ID 同时匹配删除，迟到通知不会复活已关闭会话，也不把用过的会话换绑给其他客户端。

### 2.3 核心辅助与状态管理组件

#### 2.3.1 DualIndexMap 与服务归属

`RelayNode` 接受控制连接时先检查会话容量，再在同一轮 `control_io` 中调用 `RegistryMgr::add`。注册表生成非零随机 ID 并直接尝试插入，只有 ID 冲突才重试。会话任务持有连接，注册表保存弱引用。

`DualIndexMap` 以服务名为唯一主键，以所属会话 ID 为副键。`try_emplace` 在有序主表中定位一次。已有记录直接返回，`RegistryMgr` 比较所属会话和协议，二者一致时即使满额也允许重试。全局满额时传入零配额，仅允许查找。新服务通过副键分组检查会话配额后才创建流量记录，并复用主表插入位置。

副索引用 `std::unordered_map` 按会话保存主表迭代器。插入失败时容器回滚新增记录和空分组。断开时 `erase_secondary` 批量注销本会话的服务。设本机共有 `S` 个服务，该会话拥有 `K` 个。名称查找为 `O(log S)`，分组配额检查平均为 `O(1)`，整组注销平均为 `O(K)`。目录和流量报告按名称有序遍历。

#### 2.3.2 LRUCache 路由与查询缓存

`protocol/inc/lru_cache.h` 提供了基于哈希表与双向链表组合的模板化 `LRUCache<Key, Value>`：
- 用于 Agent 端的路径计算结果缓存（`AgentRouting`），以目的节点为键，容量为 16，TTL 为 15 秒。
- Proxy 分别缓存进程内的解析结果、单个 UDP 关联的域名选址和允许回包的目标端点。各缓存有独立容量和期限，见[代理容量与配置](SOCKS5代理设计.md#容量与配置)。
- 容量和 TTL 必须为正。每次命中元素提升至表头，容量溢出时淘汰表尾最久未访问的条目；过期条目在查询时移除，命中不延长 TTL。
- 哈希查询与普通更新平均具备 `O(1)` 时间复杂度。

#### 2.3.3 AsyncEvent 结构化无竞争异步事件

在 C++20 协程编程中，多个协程往往需要等待某一个异步操作完成（例如：多个等待特定 Flow 安装完毕的协程；或者优雅停机时等待所有后台任务排空的协程）。

`protocol/inc/async_event.h` 封装了 `AsyncEvent`：
- **多等待者安全挂起**：内部维护挂起协程队列，支持任意数量的协程并发执行 `co_await event.wait()`。
- **一次性广播通知语义**：调用 `event.notify_all()` 唤醒全部等待协程，后续 `wait()` 立即返回成功；等待被取消时返回 `false`。
- **无锁化设计**：完全与所在执行器的事件循环协同工作，消除了传统多线程条件变量的互斥锁竞争。

其语义是**同执行域的一次性广播锁存器**：先通知后等待仍成功，重复通知幂等，取消只影响相应等待者。事件必须覆盖全部等待操作的寿命；不得将其用于逐包确认、重复脉冲或跨线程直接访问。

真正挂起的等待者各持有一个容量为 1 的原生 Asio channel。私有 `ChannelTraits` 将其后备容器配置为 `std::list`，避免当前 Asio 与标准库组合下空 `deque` 的额外分配；通知值使用内嵌首值，不为此创建链表节点。广播完成后释放等待者 vector 的容量，恢复与独立取消仍遵循原生 channel 调度，不同步调用等待协程。独立取消使用 `std::erase` 注销，单次为 `O(W)`，大量分别取消仍可能累计 `O(W²)`；相关取舍和同条件测量见附录 E.4。


### 2.4 Proxy 进程与会话生命周期

`relayweave-proxy` 在主线程运行一个 `io_context`。两个 Asio 后台解析线程执行系统解析，完成处理回到同一个代理执行器。HTTP 与 SOCKS5 共用连接上限、解析服务和停机流程。

```mermaid
flowchart LR
    Server["ProxyServer"] -->|"按入口接受连接"| Session["ProxySession"]
    Session --> HTTP["HTTP 协商"]
    Session --> SOCKS["SOCKS5 协商"]
    HTTP -->|"普通请求"| Forward["单次请求与响应"]
    HTTP -->|"CONNECT"| Tunnel["relay_tcp 双向转发"]
    SOCKS -->|"CONNECT"| Tunnel
    SOCKS -->|"UDP ASSOCIATE"| UDP["Socks5UdpAssociation"]
    Session -.->|"TCP 目标"| DNS["ProxyResolver"]
    UDP -.->|"来源核验与目标解析"| DNS
```

`ProxyServer` 先绑定所有配置的监听器，成功后才启动接收任务。每次接入分配一个会话名额，覆盖协商、建连、转发和取消排空。收到 SIGINT 或 SIGTERM 时，`stop()` 关闭监听器，取消重试与会话 I/O。会话完成处理器归还名额，主线程等待 `io.run()` 返回。系统解析调用可能延迟退出。

[HTTP 与 SOCKS5 代理设计](SOCKS5代理设计.md)详述各阶段期限、双栈连接、请求体处理和 UDP 来源校验。

---

## 3. 控制面：集群编排与路径事务

### 3.1 集群拓扑与成员管理 (ClusterMgr)

RelayWeave 集群采用以 **Master 为协调核心、Slave 通过 Master 交换信令** 的星形控制拓扑，数据链路由各节点两两按需直连。集群控制逻辑由 `node/src/cluster_mgr.cpp` 中的 `ClusterMgr` 统一负责，运行在 `control_io` 执行域。

```mermaid
flowchart TB
    M["Master：ClusterRoom 控制分发"]
    M <-->|"mTLS"| A["Slave A"]
    M <-->|"mTLS"| B["Slave B"]
    M <-->|"mTLS"| C["Slave C"]
    A <-->|"普通 TCP/UDP NodeLink"| B
    B <-->|"普通 TCP/UDP NodeLink"| C
```

#### 3.1.1 Master-Slave 控制拓扑与 ClusterRoom 分发模型

- **Master 角色职责**：`ClusterMgr` 以 `std::optional<ClusterRoom>` 按值持有房间，仅在 Master 上构造。房间管理本地参与者和所有远端控制会话，包括握手中的连接。本地参与者借用管理器配置中的身份和地址，房间与远端会话统一读取 `ClusterMgr::running_`。
- **Slave 接入与重连机制**：
  - Slave 启动后，由 `ClusterMgr::slave_loop()` 直接完成解析、连接、mTLS 握手、加入及接收，主动连接 Master 的集群控制端口（示例 18447）。
  - ClusterMgr 直接持有 resolver、待连接 socket、重试定时器和 joined 状态，统一使用管理器的 running 标志。Slave 通过成员 `master_channel_` 直接持有当前 `TLSChannel` 的强引用。连接中断后调用 `disconnect()` 并释放引用，随即进入 5 秒重连退避。解析和 TCP 连接各有 5 秒上限，握手与断开期限使用通道配置。
  - `ClusterMgr::stop()` 同步取消解析、连接和重试定时器，请求当前 TLS 通道断开。Slave 在握手或加入期间收到停止请求时，后续完成的操作不会重新激活连接。循环和通道随 `control_io` 自然退出。
- **结构化并发 Accept Loop**：Master 的 `accept_loop` 采用 C++20 协程并发接收传入连接。连接接入时即占用房间容量。通过 TLS 双向证书校验和 `cluster.join` 检查后才登记为成员。

#### 3.1.2 成员加入、Epoch 纪元与成员版本管理

1. **成员加入流程 (`ClusterJoin`)**：
   - Slave 建立 TLS 连接后，向 Master 发送 `cluster.join` 控制消息，携带本机的 `node_id` 与发布地址数组 `network_ports`。
   - Master 接收到请求后，检查 `node_id` 非空、长度不超过 256 字节、非保留名 `all` 且在集群内唯一；连接身份由 mTLS 证书链验证。
   - 校验通过后，Master 登记该节点，并向该 Slave 回复 `cluster.joined` 报文。
   - 随后，Master 递增成员版本 `version`，先在本机应用 `topology.members`，再广播给其他已加入节点，携带 Epoch、version、Master 标识与完整成员列表。
2. **Epoch 与成员版本**：
   - Master 启动时生成非零随机 Epoch，该进程生命周期内保持不变；节点重新接入更新成员 version。
   - 所有中继路径 Flow 的创建与交互均携带创建时的 Epoch；一旦节点收到属于旧 Epoch 的控制报文，立即判定为过期分区消息并拒绝执行。

#### 3.1.3 集群消息定向路由与广播

Master 本地出站消息由 `ClusterMgr::send()` 在入队前检查命令、参数、目标及消息大小，`ClusterRoom::deliver_local()` 消费该队列时直接路由。远端连接经 `deliver_remote()` 独立检查保留命令和路由预算。两条路径共用路由逻辑，移除 `target`，并以 Master 本机身份或已认证的远端身份覆盖 `source`。
- **定向交付（Unicast）**：源节点在消息参数中指定 `target`。Master 查表，移除 `target` 并按连接身份写入 `source`，将消息投递至目标节点的专用控制连接，用于首末节点握手（`RelayPeerOpen` / `RelayPeerReady`）等。目标可为发送者自身，包括 Master 本机。
- **全网广播（Broadcast）**：通过 `target: "all"` 分发服务/状态查询、会话解绑和成员通知。Master 一律向已加入的其他参与者投递，排除认证 source，不按业务命令分类。发布方自行完成需要的本地处理。
- **成员发布**　`ClusterRoom` 按 `node_id` 索引已入会成员，未入会连接仍计入连接容量。`publish_members()` 按索引顺序生成一份成员表，先交付本机 Master，再广播给其余成员。
- **拓扑查询**：Master 本地直接生成快照；Slave 仅向 `topology_.master_id()` 单播 `topology.query`，Master 按原 session/request 路由返回快照。尚未获知 Master 时不提交无目标查询，发现端沿用原有查询周期。该路径不增加缓存、目录或后台任务。

服务查询先查本地注册表，集群状态查询先回复本机状态，控制断开先处理本地会话。广播统一排除认证来源。Master 确认成员表只有本机时，跳过服务查询和集群状态查询的空广播。

---

### 3.2 服务目录与服务发现

RelayWeave 采用分布式的服务发现架构，服务注册在节点本地集中维护，通过集群广播或定向查询对全网透明。

#### 3.2.1 本机服务注册与注销 (RegistryMgr)

主控完成身份确认后，`AgentControl` 先发送一条 `service.register`，再在同一连接上发起服务发现。没有服务时跳过注册。Agent 最多声明 256 个服务，名称不能重复，目标地址仅保存在本地。注册不保证配置顺序，容量不足时不能依靠数组顺序决定哪些服务优先注册。

Node 先校验整批请求，再由 `RegistryMgr` 逐项裁决。每个服务可独立成功或失败，单项冲突不会中断处理。同一会话重复注册同名同协议的服务仍然成功，不重复占用容量。Node 只将本批遇到的第一项失败写入错误日志和 `NodeJournal`，用一条 `service.result` 向 Agent 列出全部失败项，未列出的服务均已注册。主控断开时 Node 注销本连接的服务并关闭相关业务。

**Producer 注册恢复**

`AgentControl` 在 `control_io` 上维护一份待注册集合，使用独立定时器处理注册超时和重试，避免探测域名解析延迟重试。每批使用新的非零 `request_id`。5 秒内未收到有效结果时，Agent 用新请求号重发未确认的整批。过期回复、重复回复以及包含重复或不匹配服务标识的结果不能确认注册。收到有效结果后，Agent 移除成功项，5 秒后批量重试可恢复的失败项。

| 失败项的 `code` | 当前主控连接上的处理 |
|---|---|
| `name_conflict` | 从该服务第一次冲突起，以 Agent 的 `channel.heartbeat_timeout_ms` 为窗口。窗口到期后再次收到冲突时，仅停止重试该服务 |
| `global_limit` | 等待全局容量释放，不限重试次数 |
| `session_limit`、`registry_stopped` | 停止当前连接的注册重试，保留已经成功的服务 |
| 未知或缺少 `code` | 记录错误，仅停止重试该项。诊断文本不参与决策 |

断开或停止时清空注册状态。主控重连并重新识别后再次提交全部服务。消费端独立轮询未解析的服务位置，注册成功时无需追加查询。纯 Producer 只探测主节点，不轮询拓扑或服务位置。

#### 3.2.2 节点地址发布与 Agent 服务发现全流程

1. **多网络地址发布 (`network_ports`)**：
   - 每个 RelayNode 配置最多四组标签与地址，并向集群和 Agent 宣告完整集合。
   - NodeLink 按双方共同标签选址，Agent 按自身 `network_label` 选址；未匹配时使用 `default`。
2. **服务发现流程 (`ServiceLookup`)**：
   - Consumer Agent 连接就绪后为配置的 forwards 查询服务；发现循环每 5 秒对未解析条目重试 `service.lookup` 并查询拓扑，得到映射后才供本地业务选择。
   - Node 先由 `RegistryMgr::has_service` 检查名称、协议和会话存活状态，建流时才取得 Producer 地址和流量记录。未命中时携带原 `session_id` 和 `request_id` 广播查询。回复按 `requester_node` 和仍在线的控制会话回送，Agent 只接受当前请求的结果。
   - 查询成功后，Node 向 Agent 返回 `service.located` 报文，包含 `request_id`、`service`、`protocol`、`node_id` 与 `network_ports`；按 Agent 标签选出的地址用于探测，不再携带未使用的控制端口。
   - 集群返回的 `topology.snapshot` 仅在认证后的 `source` 等于当前 Master 时回送给 Agent；随后继续验证 requester、会话及快照结构。
   - Consumer Agent 将发现结果记录在 `service_locations_` 映射表中，并据此更新链路探测目标。

---

### 3.3 NodeSession 会话生命周期

每当有新的中继业务请求到达 RelayNode 时，`RelayNode` 在 `control_io` 创建 SingleSession 或 MultiSession，并以 unique_ptr<NodeSession> 独占持有。两个具体类各自的 run() 直接推进业务、保留错误首因、禁用取消并完成关闭；基类只提供共同状态与公共操作，不再通过 run_session / close_session 钩子调度生命周期：

```mermaid
flowchart TD
    S["NodeSession：公共状态、取消与数据任务"] --> Single["SingleSession：两个 Agent / AttachPair"]
    S --> Multi["MultiSession：一个 Agent / AttachInfo / Flow / peer 协调"]
```

每个具体会话只有 run() 一个控制侧收尾入口：Multi 使用同控制域的原生并行组监视 Flow 关闭，并在进入收尾前排空两支；数据任务停止确认后 ingress 才释放 Flow。Single 则停止数据任务后执行原有 Agent 关闭通知。Ready 里程碑保留历史进度，close_reason_ 的存在表示会话进入结束流程，同时保存首次原因（允许空字符串），不再另存停止布尔值；正常完成原因只在根任务收尾时生成。收尾期间如果记录结束状态或发送关闭通知失败，会话暂存首个异常，等待 `SessionTransfer::stop()` 完成。多节点入口还会尝试关闭 Flow，然后才向根任务完成处理器报告异常。

RelayNode 以 (AgentPeer, request_id) 唯一标识一次单跳或多跳打开请求。相同请求在端点安装前等待原任务继续，已通知后只向 Consumer 重发原接入信息。服务、协议、路径或 epoch 冲突时返回错误。多跳会话发出终态通知后即释放请求号，端点、Flow 与会话额度仍保留到排空完成。接入按 UUID 分派，Peer 消息按 (epoch, flow_id) 分派。会话继续检查来源、角色、接入凭据和阶段。

取消必须且只能携带一个非零编号，拒绝只接受 UUID。取消和拒绝的编号与原因、peer.close 的 stage/reason 均在匹配前校验。非法 Agent 控制报文经现有异常路径关闭对应连接，非法集群报文由接收边界记录并隔离；该校验不依赖是否存在对应会话。省略原因使用原默认值，显式空原因保留。peer.open 在未命中已有会话后才解析创建所需字段，重复 open 仍可由现有身份直接消费；attach 的非法报文继续按原策略忽略。

主控代转的请求在逻辑入口 Node 解析，异常走集群隔离路径；路由层只校验投递元数据，不重复解析业务字段，也不新增跨节点关闭 Agent 连接的协议。

业务参数在组装时完成字段类型、范围校验及默认值补全。`optional` 只表达协议允许的缺省，不承载非法字段；原因和关闭阶段用已补默认值的普通字符串，会话函数无需再次解析或补缺省。

#### 3.3.1 单节点会话编排

当 Consumer Agent 与 Producer Agent 恰好接入同一个 RelayNode（或经主控代转到单个服务节点，业务请求不携带 `path`）时，SingleSession 保存两端身份并直接完成本地配对流程：

```mermaid
sequenceDiagram
    participant C as Consumer Agent
    participant N as RelayNode
    participant P as Producer Agent
    C->>N: relay.open
    N->>C: relay.opened（Consumer ticket）
    N->>P: relay.offer（Producer ticket）
    C->>N: 数据 TCP 读取编号，控制 mTLS relay.attach
    P->>N: 数据 TCP 读取编号，控制 mTLS relay.attach
    N->>N: 校验双方独立 ticket、配对并激活
    N->>C: relay.ready
    N->>P: relay.ready
    C->>P: 经 Node 双向传输
    P-->>C: 反向数据
```

1. **参数提取与分配**：为本次会话分配 Node 本地唯一的 64 位 `uuid` 及双端独立的鉴权令牌 `ticket`，设置绝对建立截止时间（默认 10s）。
2. **双端通知**：先提交 Consumer 的 `relay.opened`，再提交 Producer 的 `relay.offer`。不同控制连接上的接收顺序没有保证。
3. **数据端口接入拦截**：两端 Agent 收到信令后，分别连接共用 TCP 数据端口（18444），读取 Node 的连接编号，再经现有控制 mTLS 发送 `relay.attach` 授权绑定。UDP 仍在 18445 发送独立 CBOR attach，业务数据报另加会话头。
4. **配对与激活**：NodeSession 验证来源、角色与 ticket，数据任务完成授权绑定与准备；实际激活后控制面发送 `relay.ready`，再提交 Transfer 开始流式复制。

#### 3.3.2 多节点首末协调

当选路结果跨越多个节点（如 `path: [node-A, node-B, node-C]`）时，首节点（Ingress）与尾节点（Egress）分别创建 MultiSession，持有路径、Flow 和对端协调状态：

1. **Ingress 节点动作**：
   - 接收 Consumer Agent 的 `relay.open` 报文。
   - 调用 `NodeLinkMgr::open_flow()` 请求 Master 在集群路径上分配并安装端到端 Flow。
   - Flow 安装完成后，Ingress 节点向 Egress 节点发送集群单播 `relay.peer.open` 报文，附带 Flow ID、服务名与访问者信息；同时安装本地接入端点并向 Consumer 返回 `relay.opened`。
2. **Egress 节点动作**：
   - 收到 `relay.peer.open` 后，在本地 `RegistryMgr` 查找目标服务与 Producer Agent。
   - 向 Producer Agent 发送 `relay.offer`。
   - Producer Agent 连接 Egress 节点的数据端口并提交 `RelayAttach`。
   - Egress 节点将数据端口与 Flow 的本地末端（`FlowStream`/`FlowDatagram`）完成绑定，向 Ingress 节点回送集群单播 `relay.peer.attached`。
3. **激活屏障与数据流转**：
   - Consumer Agent 根据 `relay.opened` 连接 Ingress 数据端口并提交 `RelayAttach`。
   - Ingress 节点等待 Consumer 接入并绑定 Flow 首端，同时等待 Egress 的 `relay.peer.attached`；随后激活本地端点，向 Egress 发送 `relay.peer.ready`，向 Consumer 发送 `relay.ready`。
   - Egress 收到 `relay.peer.ready` 后激活本地端点并通知 Producer，双方数据进入多跳 Flow 管道流转。

---

### 3.4 路径安装与事务管理 (NodeLinkMgr)

`NodeLinkMgr` 是跨节点数据管道与 Flow 路径的唯一协调者与事务管理器，声明在 `node/inc/nodelink_mgr.h` 中。

#### 3.4.1 NodeLink 共享邻接连接建立与复用

任意两个物理相邻的 RelayNode 之间，至多维护一条激活的共享 TCP NodeLink 和一条 UDP NodeLink。
- **邻接键归一化**：
  `LinkKey = std::tuple<std::string, std::string, RelayProtocol>`
  规范化排序规则：`left = std::min(nodeA, nodeB)`，`right = std::max(nodeA, nodeB)`。无论从哪一端发起建链请求，均映射为唯一的 `LinkKey`。
- **Master 驱动的两阶段建链**：
  1. Master 向两端同时下发 `link.prepare`。两端各自预留监听或端口资源，完成后回复 `link.prepared`。
  2. Master 收到两端就绪后，指派发起端执行 `link.connect`。发起端主动连接接收端的 NodeLink 端口（18448）并交换 CBOR `link.attach` / `link.attached`；UDP 使用二进制 `Attach` / `Attached` 帧封装关联消息。
  3. 双向握手完成后，两端均向 Master 上报 `link.ready`，物理链路正式进入可复用就绪态。

收到已核实端点的 `link.error` 或 `link.closed` 时，Master 只向另一端发送 `link.close`。建链超时等没有明确上报端的情形仍向两端发送关闭请求。数据线程在 Link 或 Flow 异常时只上报 Error，正常关闭时只上报 Closed。

#### 3.4.2 全路径 Flow 安装事务 (两阶段提交与位图确认)

当业务需要建立一条跨越 `N` 个节点（`2 ≤ N ≤ 8`）的 Flow 时，Master 节点执行严格的两阶段安装事务：

```mermaid
sequenceDiagram
    participant M as Master
    participant A as Node 0：Ingress
    participant B as Node 1：Relay
    participant C as Node 2：Egress
    Note over M,C: 先建立或复用路径相邻 NodeLink
    par 向每个节点独立准备
        M->>A: flow.prepare
        A->>M: flow.prepared（bit 0）
    and
        M->>B: flow.prepare
        B->>M: flow.prepared（bit 1）
    and
        M->>C: flow.prepare
        C->>M: flow.prepared（bit 2）
    end
    Note over M: prepared = 0x07
    M->>A: flow.commit
    M->>B: flow.commit
    M->>C: flow.commit
    A->>M: flow.committed
    B->>M: flow.committed
    C->>M: flow.committed
    Note over M: committed = 0x07，完成事务
```

NodeLinkMgr 在 control_io 用普通 `LinkParams`、`FlowParams` 保存已解析的授权参数；MasterPath 持有阶段、阶段内复用的确认位图、结果、期限和可选远端回复目标，LocalFlow 记录本节点的 Preparing、Committed 或 Closing 状态。只有 Committed 允许出口受理新的 PeerOpen。路径、地址和 transport 在输入边界解析，成员变化校验及事务推进直接访问类型字段，不保存 JSON 镜像。跨域仍使用现有 `LinkSpec`、`FlowSpec`。Link/Flow 的入口统一校验事务信封，再分别交给本地端点命令处理或 Master 应答处理；两种角色的状态推进不交错嵌套。Prepare 是内存预留，不包含持久化。

数据面通过 `FlowProtocol::Event` 向控制面传递 Link/Flow 通知；command 直接使用已有 CtrlCommand 的对应通知值，不另设通知枚举及映射。通知负载持有 epoch、id、stage 和 reason，控制域收到后结合本地授权构造 CtrlMessage 并发送，跨域通知不构造 JSON。

控制记录按职责分为五个容器，不另建关闭中路径表或观察者表：

| 成员 | 职责与寿命 |
|---|---|
| shared_links_ / SharedLink | Master 保留的共享相邻 Link，建立后继续用于复用。 |
| paths_ / MasterPath | Master 整条路径从建立到关闭协调结束的唯一记录；Closing 仍占用容量及身份。 |
| local_links_ | 当前 Node 的 Link 授权。 |
| local_flows_ / LocalFlow | 当前 Node 的 Flow 授权，包括中间节点；按需关联一个 CloseNotice。 |
| pending_opens_ / PendingOpen | 按值拥有非 Master 入口等待建立应答的请求；open_flow 等待退出后移除。 |

open_flow 在控制域检查状态并按角色直接推进：非 Master 分支先在 pending_opens_ 原位构造请求，再发送请求，以 30 秒上限等待应答，并在退出前移除条目；发送失败也撤销条目，只有已提交但未接受的请求才补发远端关闭请求。接受结果与结果已写入分开判断：等待返回后先检查取消状态，取消后即使成功应答先于等待恢复到达，仍请求远端清理。Master 分支同步登记路径并启动或复用全部相邻 Link，随后只等待 opened；取消等待时关闭该路径，共享 Link 继续由管理器持有。构造 open_flow 的 awaitable 不读取运行状态或发起事务，实际工作在等待时开始。远端 FlowOpen 同样同步登记和启动路径，MasterPath.reply_to 保存回复目标；进入 Active 或建立失败时发布结果并取走回复目标，保证每个远端请求只应答一次。没有独立远端应答任务或应答任务计数。停机时，协议关闭事件通道，通知接收协程在 `control_io` 上自然退出。

MasterPath 正常依次经历 Linking → Preparing → Committing → Active → Closing → Released。Linking 阶段失败或取消时尚未发送 Prepare，直接答复开流失败并释放路径。进入 Preparing 后失败则经过 Closing 清理全路径。SharedLink 直接保存阶段、失败原因和完成标志，Link 身份只在 params.id 保存；生产代码不再提供单独的 Link 等待协程或完成广播事件。 共享 Link 的创建保留管理器存活、Master 角色和容量约束；路径入口已同步校验的端点、协议、epoch 和成员条件不再逐边重验。Linking 中 acknowledged 的位对应相邻边；Link 完成后在现有路径表中查找仍处于 Linking 的相关事务，直接记就绪位或关闭失败路径。所有边就绪后进入 Preparing 并清零位图，之后复用它记录各节点的 Prepare、Commit 或 Close 应答。 prepare_path 只接受调用方已确认的 Linking 事务：新建启动全程同步执行，Link 完成处理先筛选阶段，成员变化/控制失败在发布 Link 结果前已关闭路径，因此不再重复检查全局运行状态与成员快照。阶段决定接受哪种确认，诊断字符串 result.stage 不参与状态判断；没有每条边的等待协程、Edge 结果对象、聚合 channel 或完成回调。Link 完成的扫描只访问建立中的控制记录，每条路径最多七条边，不新增订阅表或反向索引。本机开流通过 opened 唤醒等待者，远端开流通过 `flow.opened` 返回结果。released 通知路径释放完成；重复关闭不刷新期限，迟到的 LinkReady、Prepare/Commit 确认均不推进 Closing。关闭超时归还身份并通过 close_error 通知主动关闭者。停机或控制失效时直接释放路径，已发出的关闭请求不再重发，也不等待确认。成员变化或控制失败时先以原始原因结束路径，再结束相关共享 Link，避免即时链路结果传播覆盖 membership/control 首因。

LocalFlow 的 CloseNotice 只保存原因及广播事件。最后一份本地授权可先删除，等待协程持有的小通知对象继续存活到恢复结束；取消某个等待不会关闭 Flow 或唤醒其他等待者。wait_flow_closed 在所有 Node（包括 Master）上统一观察本地关闭/授权失效，不等待其他节点的关闭确认。本地授权不存在或 epoch 不匹配时立即返回 flow closed，不保存历史原因。Master 的 close_flow 另行等待 MasterPath.released；本地失效、全路径释放与会话数据任务排空是三个独立完成点。


1. **第一阶段：准备（`FlowPrepare`）**：
   - Master 协调非零 64 位 `flow_id`（远程入口请求时由入口生成），向路径中所有节点下发 `flow.prepare`，携带完整的 `path`、`addresses`、`links`、`request_id` 与 `ttl_ms`，各节点据此派生上一跳与下一跳信息。
   - 各节点在本地 `FlowProtocol` 中创建处于 `Prepared` 状态的 `FlowState`，初始化队列与流控计数，提交时发布初始信用。
   - 节点完成后回复 `flow.prepared`。Master 使用单字节位图 `prepared |= (1 << node_index)` 记录应答。当所有位全部置 1 时，第一阶段完成。

2. **第二阶段：提交（`FlowCommit`）**：
   - Master 向路径上的各节点发送 `flow.commit` 报文，只携带 `master`、`epoch`、`flow_id`、`request_id`；认证 `source` 由集群层填入。节点按本地预留参数核对身份，不再接收或比较整条路径。
   - 各节点在数据执行域上将 `FlowState` 的状态切换为 `Active`，激活物理 NodeLink 与 Flow 之间的数据分发路由。
   - 各阶段回复携带同一事务身份，可附带 stage/reason。UDP 的 `flow.prepared` 还携带双向预算。Master 核对事务身份、认证来源及当前阶段，每个节点的有效回执在该阶段只计一次。提交确认收齐后向 Ingress 返回成功结果。若远端 `flow.opened` 成功通知在本地提交失败，Master 立即关闭路径。提交成功仅代表已进入发送流程。

#### 3.4.3 事务超时、回滚与主动释放机制

- **超时回滚**：Link 建立、Flow 建立、Flow 关闭和远端开流等待分别使用具名的 10/10/10/30 秒期限，Prepare 报文 TTL 上限从 Flow 建立期限推导。Session 保持自己的绝对建立期限，共享 Link 保持独立期限。创建事务时设置 10 秒期限，邻接建链完成、发送 prepare 前重设 10 秒期限，准备与提交共用后一个期限。进入 Preparing 后，任一节点超时或返回错误，Master 都向全路径节点发送 `flow.close` 触发回滚，并向发起端报错。
- **全路径关闭**。业务结束或客户端断开时，远程入口发送 `flow.close.request`。主动关闭和回滚共用同一流程。Master 首次向所有路径节点逐一提交 `flow.close`，某个目标提交失败仍继续处理其余节点。Prepare 和 Commit 的确认位不计入关闭进度。若诊断超出消息预算，Master 保留本地首因，在关闭和开流失败通知中改用简短错误说明。此时保留不超过 64 字节的原始阶段名，超过时才改用 `close`。关闭单条 Flow 保留共享 NodeLink。
- **本地回收**。节点核对关闭命令的事务身份后立即进入 Closing，拒绝新的 PeerOpen，忽略迟到的提交和非终态通知。数据域完成清理后才通知本地观察者。已无本地记录时，重复 Close 直接返回 Closed。
- **关闭确认**。Master 收齐 `flow.closed` 后释放路径。若回滚与数据域拒绝 Prepare 同时发生，节点可能已收到 Close，却只返回 `flow.error`。该错误不算关闭确认。等待满 5 秒仍未收齐时，Master 仅向在线且未确认的节点补发一次，沿用原事务身份和关闭原因。已清理本地记录的节点可直接确认。10 秒总期限不延长。到期仍缺确认则记录错误并释放协调状态，远端回收结果仍未确认。停机或控制失效时取消剩余等待与补发。非 Master 的 close_flow 在关闭请求提交失败时抛出带提交状态的异常，提交成功后最多等待 10 秒确认本地失效。

---

### 3.5 控制通道通信保障 (TLSChannel & WireMessage)

所有的控制通道（Agent 与 Node 之间、Node 与 Master 之间）均基于 `protocol/inc/tls_channel.h` 中的 `TLSChannel` 运行，基于 TLS 保证信道的机密性与完整性。

`TLSChannel` 构造时必须显式传入 `TLSChannelConfig` 左值。通道保存 `const TLSChannelConfig &`，构造时按队列上限创建收发队列，握手、心跳和关闭时再读取对应的超时参数。构造函数拒绝普通右值和 `const` 右值。

`shared_ptr<TLSChannel>` 只延长通道本身的生命周期。调用方须保证配置在通道及其异步任务全部结束前一直有效且不被改写。生产环境由 `RelayNode` 和 `RelayAgent` 持有配置，主线程等待所有工作线程退出后再销毁它们。

#### 3.5.1 WireMessage 帧结构与分片机制

控制信道承载 CBOR 编码的 `CtrlMessage`，底层通过 `WireMessage`（`protocol/inc/message.h`）进行二进制封包：

```mermaid
flowchart LR
    Message["CtrlMessage：command / params"] --> CBOR["CBOR 编码"]
    CBOR --> Frag{"消息长度 > 64 KiB？"}
    Frag -->|"否"| Single["原始 CBOR 载荷"]
    Frag -->|"是"| Multi["每页单独编码分片信封"]
    Single --> Wire["每帧加 4 字节大端长度前缀"]
    Multi --> Wire
    Wire --> Receiver["MessageReceiver 解码或重组"]
```

- **帧长**。4 字节大端前缀表示本帧的 CBOR 载荷字节数，取值为 1～65,536，不计前缀。完整控制消息编码后最多 16 MiB。
- **分片**。超过 64 KiB 时，`WireMessage::pack` 将编码结果按 65,472 字节切分。每帧用 `__fragment` 包装从零起的页号、总页数和二进制片段。末页允许短于整页。
- **重组**。`MessageReceiver` 按连接顺序接收同一批次，校验页号、总页数和长度。新首页或普通消息替换未完成的批次，收齐后才解码原消息。

#### 3.5.2 TLSChannel 心跳与断线重连状态机

- **心跳与失联**。`TLSChannel` 默认每 5 秒发送一次 `ping`，收到 `ping` 时将 `pong` 加入发送队列。每读完一个完整控制帧就刷新接收期限，包含业务控制消息和分片。连续未读到完整帧达到 `channel.heartbeat_timeout_ms` 时，保活任务超时，通道取消其余任务并关闭连接。代码默认 30 秒，Node 与 Agent 示例均显式配置为 20 秒。
- **队列**。每条连接分别设置收发队列，容量由 `channel.max_queued_messages` 决定。接收队列满时读循环报错，发送队列满时请求关闭连接。
- **关闭流程**　`disconnect()` 提交关闭请求后返回。握手尚未完成时直接关闭套接字。已连接时切换到 `Closing`，关闭 `close_channel_` 以唤醒 `run()`。收发和保活任务退出后，通道在 `disconnect_timeout` 限制下执行 `async_shutdown()`，随后关闭套接字。对端不回复关闭握手也能超时收尾。停机时 `control_io` 自然排空这些操作。
- **连接隔离**　旧通道的弱引用在收尾期间可能仍能锁定。进入关闭状态后，旧通道拒绝新发送。旧路由不会转向新通道，旧通道的关闭完成也不会清除新主控。判断主控是否就绪应使用当前连接的识别状态。
- **断线重连**　Agent 取消旧连接关联的业务，重新连接并执行 `server.identify`。主控就绪后重新注册和发现服务，新业务重新建流。

## 4. 路由面：链路测量与路径决策

RelayWeave 不依赖静态配置的网关路由，而是通过内置的**持续主动测量网络、指数衰减质量模型与带中继惩罚的最短路径图算法**，动态发现并实时规避互联网公网中的拥塞与劣质链路。

```mermaid
flowchart TD
    Probe["ProbeSet：IPv4 ICMP，周期 1s / 超时 800ms"] --> Quality["LinkQuality：30s 半衰期 / 封顶评分"]
    Quality --> Report["Slave 发送 topology.report"]
    Quality --> Local["Master 直接保存本机测量"]
    Report --> Master["Master 保留各节点最新报告"]
    Local --> Master
    Master -->|"按需生成，未变化时复用"| Snapshot["topology.snapshot"]
    Snapshot --> Agent["AgentRouting：图边权与带宽惩罚"]
    AgentProbe["Agent 到候选入口的 ICMP 质量"] --> Agent
    Agent --> Route["按节点数分层松弛：最短候选路径"]
    Route --> Cache["目的节点 LRU：容量 16 / TTL 15s"]
    Cache --> Select["用于后续新会话"]
```

---

### 4.1 主动探测与指标采集 (ProbeSet & ICMP)

链路测量由 `route/src/probe_set.cpp` 和 `protocol/src/icmp.cpp` 协同完成：
1. **ICMP 质量探测与 NodeLink 保活**：
   - Linux 环境下通过原始套接字（Raw Socket）周期发送 ICMP Echo Request 报文，测量往返时延（RTT），探测周期 1 秒、超时 800ms。
   - 跨节点物理链路通过在既有 NodeLink 上发送轻量级定长 `Ping` 二进制帧进行保活，独立于 ICMP 链路质量统计。
2. **高精度单调时钟采样**：发包前记录 `std::chrono::steady_clock::now()`，回包解析后计算纳秒级微小时延，避免系统时钟回拨或 NTP 调步产生假时延。
3. **地址复用**　`ProbeSet` 按已解析的 IPv4 地址取样。同批次使用同一时间戳，同一 IP 的多个节点共享一次 `LinkQuality::assess` 结果。检查已有路径时只读取入口对应的探测记录。
4. **样本过滤**：单次采样 RTT 限制在合法区间 0～60,000 ms。任何格式错误、乱序过期的探测样本直接丢弃，不污染统计历史。

#### 4.1.1 IPv4 路径 MTU

探测目标是每段中继的实际 IPv4 对端。结果反映这一段底层路由能通过的报文大小，无法定位运营商内部的具体路由器。每个串行控制 `io_context` 共用一个原始 ICMP 套接字、一个接收循环和一个请求超时定时器。接收循环逐包按标识和序号匹配请求，在最后一组采样结束且待处理请求清空后退出。质量采样、TCP 和 UDP 按 IPv4 地址共用同一份 PMTU 记录。重建探测组时只复制质量统计和发送计数，PMTU 记录仍由控制线程的地址缓存持有。

- **首次建连**先查实际 IPv4 对端的缓存。未命中时，同一对端的并发建连共享一次探测。先发送 IPv4 总长 40 字节的普通 Echo，超时为 250 ms。收到应答后并行探测常用尺寸，确认 1500 字节即可使用，否则等本批探测全部应答或超时后取最大成功值。没有原始套接字权限、普通 Echo 不通或没有确认尺寸时使用 576 字节。整批尺寸探测无应答时，5 秒内复用失败结果。普通 Echo 失败后，建连也会复用 5 秒的失败结果，但后台采样一旦收到普通应答就可以提前发起尺寸探测。等待探测和 TCP 建连共用原建连截止时间，单个等待者超时不影响其他调用者。
- **周期采样**由 `ICMP::schedule` 每秒触发。每组只启动一个调度协程，在周期的前 200 ms（周期减去超时）内依次向各目标发送普通 Echo。发送下一个目标无需等待上一个目标的回复。每个 IPv4 地址独立累计普通 Echo 发送次数，只有普通包参与链路质量统计。每发 60 个普通包启动一轮刷新，若本次未收到普通应答，则等下一次成功时启动。先试 1500，后续每次普通探测成功时最多追加一个候选尺寸。首次探测后仍需缩小的区间也按此方式推进。没有普通应答时不发起尺寸探测。确认值保留 120 秒。
- **应用测量值**时，主动 TCP 连接和 Agent UDP 接入段按实际地址取值。Linux 上已连接的 UDP 套接字还用内核报告的 `IP_MTU` 限制上限。UDP NodeLink 准备时按解析出的实际地址预热缓存。建立 Flow 时直接读取测量值，未命中时复用或发起探测，本次立即使用回退值。后续测量只供新连接和新会话使用。
- **TCP 分段**由内核执行。主控、集群控制、Agent 数据连接和 TCP NodeLink 在主动建连前按上述结果设置一次上限。重连时重新查询对端缓存，TLS 握手结果不影响 MTU。
  - Linux 在握手前通过 `TCP_MAXSEG = MTU - 40` 限制发送分段并向对端通告 MSS。
  - Windows 通过 `IP_USER_MTU` 设置主动端发送的 IPv4 包长上限。被动端的发送分段由系统管理。系统不支持该选项时保留默认行为。

Linux 和 Windows 发送带 DF 的 Echo，IPv4 总长限定为 576～1500 字节。首次依次发送 1500、1400、1300、1200、1100、1024、576 字节。尺寸探测和普通 Echo 使用相同的收发逻辑，依据标识符和序列号匹配请求。收到 ICMP Type 3 Code 4 时核对引用报文的目的地址和请求头，将下一跳提示作为候选值。只有匹配的完整 Echo Reply 才提高已确认下界。首次批量探测和后续单次探测的超时均为 800 ms。

拓扑快照的有向边字段 `mtu` 以字节为单位，未知为 `null`，不改变路由成本。Dashboard 链路矩阵可切换到 PMTU。ICMP 与业务可能走不同路径，回程也会影响 Echo 结果，因此测量值是路径估计。

---

### 4.2 链路质量评估模型 (LinkQuality)

`protocol/src/link_quality.cpp` 实现了基于**指数加权衰减（EMA）与对数正态综合成本打分**的质量评估器。模型同时维护成功 RTT 的诊断统计与包含失败惩罚的评分统计，输出链路成本、置信度与可用状态，为路径选择提供统一的毫秒级成本尺度。

#### 4.2.1 指数加权移动平均（EMA）与半衰期设计

为了快速响应突发网络劣化的同时平滑瞬时网络毛刺，模型采用**统一的 30 秒半衰期（Half-Life）衰减机制**：

$$
\lambda = 2^{-\Delta t / 30}
$$

其中 `Δt` 为本次探测完成时间距上一次完成时间的间隔（秒）。每完成一次探测，先按该间隔衰减历史，再累加当前样本；经过 30 秒，旧样本的权重降为原来的一半。

评估器持续维护以下衰减累加量（`Ema` 结构体）：

| 数学记号 | 实现字段 | 统计含义 |
|---|---|---|
| `W_c` | `completed_weight` | 全部已完成探测的衰减权重，包括成功与失败。 |
| `W_r` | `received_weight` | 成功探测的衰减权重。 |
| `R_1` / `R_2` | `rtt_sum` / `rtt_square_sum` | 成功 RTT 的加权和、加权平方和。 |
| `S_1` / `S_2` | `score_sum` / `score_square_sum` | 全部探测评分的加权和、加权平方和。 |

设当前成功指示量为 `I`（成功为 1，失败为 0），成功样本 RTT 为 `r`，本次评分为 `s`，则更新规则为：

$$
\begin{aligned}
W_c' &= \lambda W_c + 1, & W_r' &= \lambda W_r + I \\
R_1' &= \lambda R_1 + I r, & R_2' &= \lambda R_2 + I r^2 \\
S_1' &= \lambda S_1 + s, & S_2' &= \lambda S_2 + s^2
\end{aligned}
$$

失败样本的 RTT 项贡献为 0，但仍衰减已有的成功统计。`record()` 接受的成功 RTT 必须为有限值且处于 0～60,000ms，完成时间不得早于上一次样本；非法样本不改变统计状态。

当两次完成探测的间隔达到 **30 分钟**时，重新建立衰减历史与连续失败计数，避免长期停用后的旧质量影响新一轮评价。`total_completed` 与 `total_received` 继续保留生命周期累计计数。

#### 4.2.2 失败惩罚机制与打分封顶替换

传统的网络测量若直接将丢包视为无穷大时延，会导致均值失真；若忽略丢包，又会低估链路劣化。RelayWeave 采用实用的**打分封顶替换（Capped Score Substitution）**策略，以 `scoring_timeout = 800ms` 为统一评分上限：

$$
s = \begin{cases}
\min(r,800), & \text{探测成功} \\
800, & \text{探测失败}
\end{cases}
$$

1. **成功 RTT 保留真实诊断值**：`rtt_sum` 与 `rtt_square_sum` 累加实际 RTT，便于观察真实时延与抖动；评分统计则将成功样本封顶为 800ms。
2. **失败样本进入评分分布**：超时或丢包以 800ms 累加到 `score_sum` 与 `score_square_sum`，将高惩罚样本纳入评分均值与离散程度计算，使间歇丢包的快速链路承担更高成本。
3. **丢包率独立保留**：失败计入已完成权重、不计入成功权重，形成衰减丢包率，并参与可用性判定。

这一设计使 RTT 均值、抖动、丢包率与综合成本各自具有明确含义：诊断指标用于解释链路状态，评分指标用于比较转发路径。

#### 4.2.3 质量评估输出与边权成本公式

调用 `assess(now)` 输出当前时刻的评估快照，包含以下三个层级：

| 输出层级 | 关键字段 | 用途 |
|---|---|---|
| **诊断统计 `metrics`** | `rtt`、`loss_rate` | `rtt` 同时保存成功样本的均值 `mean_ms` 和标准差 `jitter_ms`。丢包率独立计算。 |
| **质量摘要 `quality`** | `cost`、`confidence`、`usable` | 表达基础评分、证据充分程度与路由准入状态。 |
| **采样状态** | `total_completed`、`total_received`、`last_success_age` | 表达累计完成量、成功量与最后成功探测的年龄。 |

完成次数和成功次数分别标识最近完成时间和最近成功时间是否有效。重置 EMA 不清除累计计数或最近成功时间。`last_success_age` 按毫秒表示，未知时在报文中写为 `age_ms: null`。

Node 对探测报告和拓扑快照使用相同的链路格式。`rtt_ms` 和 `jitter_ms` 都是必填字段，必须同时为非负有限数值或同时为 `null`。零延迟和零抖动均是有效测量。Node 和 Dashboard 拒绝不完整的组合。链路失去选路资格后仍可保留历史 `cost`，路由计算同时考虑 `usable` 与样本年龄。

##### 1. 诊断 RTT、抖动与丢包率

成功 RTT 的加权均值与标准差分别为：

$$
\mu_r = \frac{R_1}{W_r}, \qquad
\sigma_r = \sqrt{\max\left(0,\frac{R_2}{W_r}-\mu_r^2\right)}
$$

其中 `jitter_ms` 取标准差 `σ_r`，反映 RTT 样本自身的离散程度。衰减丢包率为：

$$
p_{\mathrm{loss}} = \operatorname{clamp}\left(1-\frac{W_r}{W_c},0,1\right)
$$

当尚无完成样本、评价时间早于最后样本，或成功衰减权重低于 `1e-9`、衰减丢包率达到 1 时，质量成本为空、置信度为 0、链路不可用；最后成功年龄与生命周期计数仍可用于诊断。

##### 2. 有界对数正态尾部成本

评分统计覆盖成功与失败两类样本。设评分均值为 `m`、方差为 `v`，则：

$$
m = \operatorname{clamp}\left(\frac{S_1}{W_c},0,800\right), \qquad
v = \max\left(0,\frac{S_2}{W_c}-m^2\right)
$$

模型用这两个矩拟合对数正态分布的 **95% 分位成本**，使偶发高延迟与丢包对路径选择产生比平均 RTT 更明显的影响。取标准正态 95% 分位常量 `z = 1.6448536269514715`，当 `m > 0` 且 `v > 0` 时：

$$
c_v = \min\left(\frac{\sqrt{v}}{m},\sqrt{\exp(z^2)-1}\right), \qquad
\sigma_{\log} = \sqrt{\ln(1+c_v^2)}
$$

$$
C = \min\left(800,\;m\exp\left(z\sigma_{\log}-\frac{\sigma_{\log}^2}{2}\right)\right)
$$

当均值或方差为 0 时，直接取 `C = m`。变异系数 `c_v` 的上限使 `σ_log` 不超过 `z`，保持尾部成本随离散程度增大而不下降；最终成本封顶为 800ms，避免极端样本导致数值发散。

**等权样本评分示例**：以下样本均在同一时刻完成，权重相等，仅比较基础成本 `cost`。

| 探测结果 | 成功 RTT 均值 | 成功 RTT 抖动 | 衰减丢包率 | 基础成本 `C` |
|---|---|---|---|---|
| 全部成功，RTT 均为 20ms | 20ms | 0ms | 0% | 20ms |
| 成功 RTT 为 10ms、30ms，各占一半 | 20ms | 10ms | 0% | 约 38.906ms |
| 9 次成功 RTT 为 20ms，1 次失败 | 20ms | 0ms | 10% | 约 365.938ms |

因此，低平均 RTT 但持续丢包的链路，可能比稳定的较高 RTT 链路成本更高；诊断 RTT 与路由评分共同解释这一选路结果。

##### 3. 置信度与冷启动处理

置信度综合采样覆盖时间与有效证据量，范围为 0～1。设 `T_span` 为首个到最后一个完成样本的时间跨度，`T_idle` 为评价时刻距最后完成样本的间隔，二者单位均为秒：

$$
q_{\mathrm{time}} = \operatorname{clamp}\left(\frac{T_{\mathrm{span}}}{30},0,1\right)
$$

$$
W_{\mathrm{effective}} = W_c\,2^{-T_{\mathrm{idle}}/30}, \qquad
W_{\mathrm{target}} = \frac{0.8\times0.5\times30}{\ln2} \approx 17.312
$$

$$
q = \min\left(q_{\mathrm{time}},\frac{W_{\mathrm{effective}}}{W_{\mathrm{target}}}\right)
$$

- **时间覆盖约束**：刚开始探测时，即使瞬间收到大量样本，采样时间覆盖度仍较低；连续观察达到 30 秒后，该项可达到 1。
- **有效证据约束**：稀疏采样或长时间没有新结果时，衰减后的证据量降低，置信度随之下降。
- **冷启动选路**：可用性由链路质量与时效门限决定，置信度通过后续附加成本影响候选排序，使新链路可以参与比较并承担适度的证据不足惩罚。

##### 4. 链路可用性门限

在具备有效成功证据的基础上，`usable` 要求以下条件**同时成立**：

| 判定项 | 准入条件 | 保护目的 |
|---|---|---|
| 衰减丢包率 | 小于 0.5 | 排除近期多数探测失败的链路。 |
| 连续失败次数 | 少于 5 次 | 快速识别持续失联，避免旧成功历史掩盖当前故障。 |
| 最后成功年龄 | 小于 45 秒 | 保证链路近期具有成功通信证据。 |
| 最后完成样本年龄 | 小于 15 秒 | 排除停止更新或探测任务停滞的评价结果。 |

成功样本将连续失败计数清零；达到任一门限即取消路由准入，后续探测恢复并满足全部条件后重新参与选路。

##### 5. 新鲜度修正与最终边权

`routing_cost(quality, age)` 将基础成本与置信度转换为最终路由边权。`age` 表示成功探测的年龄；拓扑汇总与 Agent 使用快照时继续累加等待时间。设其秒数为 `a`，新鲜度系数为：

$$
f(a) = \begin{cases}
1, & 0\le a\le25 \\
1+0.5\left(\dfrac{a-25}{20}\right)^2, & 25<a<45
\end{cases}
$$

$$
C_{\mathrm{route}} = C f(a) + 5(1-q)
$$

前 25 秒保持基础成本，之后以二次项增加老化惩罚；低置信度附加 0～5ms 成本。800ms 封顶作用于基础评分，最终边权还会叠加这些修正。当 `usable` 为假、成本或置信度非法、年龄为负或达到 45 秒时，返回空值，图模型不接纳该边。

例如，`cost = 20ms`、`confidence = 1` 时，年龄为 25 秒的边权为 20ms，35 秒时为 22.5ms，达到 45 秒后失效；同样的 20ms 新鲜链路在置信度为 0.4 时，边权为 23ms。Agent 还要求拓扑快照与来源节点报告保持在 15 秒有效期内，使链路年龄与拓扑报告时效共同约束选路。

---

### 4.3 动态图模型与最短路径算法 (RouteGraph)

`route/inc/route_graph.h` 提供有界最短路径搜索。Agent 直接遍历拓扑快照中当前扩展节点的出边，按查询时刻计算边权，省去临时邻接表。

#### 4.3.1 拓扑快照聚合与发布

1. Slave 每 5 秒把本机探测、队列延迟和带宽余量封装为 `topology.report` 发给 Master。Master 将自己的测量直接存入报告表，省去本机消息的编码和解析。
2. 成员变化或有效报告更新会使快照失效。Master 在下一次查询时汇总最新报告，递增一次 `snapshot_version`。期间的多次更新合并为一个版本。重复查询只更新 `request_id` 和 `created_age_ms`。链路和报告年龄以快照生成时间为基准，复用快照不会刷新测量时间。
3. Agent 先核对请求、年龄、数组类型和规模。相同 `epoch` 和 `snapshot_version` 标识不可变快照，Agent 复用已验证的数据，采用两次估算中更早的生成时间，并继续清理迟到的过期服务位置。新版本或新 `epoch` 才解析节点和边，校验端点和质量范围，拒绝重复边，完整通过后替换旧快照。
4. 配置路径和缓存路径直接查找这些边，仅检查可用性和时效。自动选路需要重新计算时才按当前年龄计算边权，过期源节点的全部出边一起跳过。

#### 4.3.2 有界最短路径扩展与中继惩罚 (relay_penalty)

在实际公网中，如果直接路径与两跳中继路径的时延仅相差 1ms，选择中继路径会无端消耗中间节点的带宽、内存与 CPU，增加额外的潜在故障点。

为此，`RouteGraph` 按实际 Node 数分层扩展候选路径，并在每次扩展时计入**固定中继惩罚常数**：

$$
\text{relay\_penalty} = 2.0\text{ ms}
$$

- **算法执行规则**：
  - 从候选入口节点集合（`Entry`）出发向目标节点搜索。
  - 每当算法从当前中继节点向下一跳节点扩展一条弧（Arc）时，路径总成本累加规则为：

    $$
    \text{Cost}_{\mathrm{new}} = \text{Cost}_{\mathrm{curr}} + \text{Cost}_{\mathrm{edge}} + \text{relay\_penalty}
    $$

  - **工程决策效果**：每增加一条 Node 间弧，就承担 **2.0ms 中继成本**；路径比较同时考虑接入质量、链路评分和节点带宽余量，使传输质量优化与系统资源开销保持合理权衡。

**节点带宽余量惩罚**：`AgentRouting` 使用节点报告的可用带宽比例 `b`，为入口及后续经过的节点增加资源成本：

$$
P_{\mathrm{bandwidth}}(b)=10\left(\frac{1}{\max(b,0.05)}-1\right)
$$

例如，余量为 100% 时惩罚为 0ms，50% 时为 10ms，10% 时为 90ms，低于 5% 后封顶为 190ms。缺少余量数据或报告过期时，该项取 0；Node 间边仍需通过链路质量与报告时效校验。

对于包含 `n` 个 Node 的路径，设入口为 `v_0`、出口为 `v_(n-1)`，总成本为：

$$
C_{\mathrm{path}}=C_{\mathrm{access}}(v_0)+P_{\mathrm{bandwidth}}(v_0)
+\sum_{i=1}^{n-1}\left(C_{\mathrm{route}}(v_{i-1},v_i)+P_{\mathrm{bandwidth}}(v_i)+2\right)
$$

Agent 解析快照时将 `available` 换算为带宽惩罚。缺失、为 `null` 或余量充足时惩罚为零，报告过期后也不再计入。计算时将每个出发节点的惩罚加到它的出边上。到同一目的地的所有路径都包含相同的终点惩罚，搜索结束后只需查找一次终点并补入该项。直达路径也只计一次终点惩罚。成本相同按节点序列字典序择优。调试日志复用同一次搜索结果，输出所选路径和成本。

#### 4.3.3 Agent 路径决策与多节点候选路由缓存

- **跳数深度约束**：`RouteGraph::shortest_path` 只返回请求目的地的最优路径。每层保留到各节点的最低成本前缀，抵达目的地后不再扩展该路径。`max_nodes` 包含入口和目的节点，默认 4，最大 8。
- **LRU 缓存机制**：Agent 将计算得到的最优路径（如 `agent -> node-shanghai -> node-tokyo -> target`）缓存在本地 LRU 缓存中（容量 16，TTL 15 秒）。命中多跳路径时检查快照年龄、入口探测、每条有向边及其源节点报告。任一失效就重新选路。仅成本变化时沿用缓存且不续期。单跳和空结果保留直达回退。
- AgentRouting 保留当前主控地址，剔除快照外的服务探测目标。成员、地址或必要探测目标发生变化时只合并一次目标集合。只有 ProbeSet 确认合并后的节点与地址映射发生变化，AgentControl 才提前唤醒探测。服务发现新增或撤销的地址若已被快照覆盖，保留路径缓存。快照的 epoch 变化或节点移除仍会清空缓存。
- 会话检查独立于探测刷新。首份快照、epoch 变化、节点移除或仍有服务指向快照外的节点时，AgentControl 批量清除离线位置并通知 Forwarder。仅指标变化且服务位置有效时，跳过会话扫描。epoch 改变只取消尚未就绪且提交旧 epoch 的多跳 Consumer。首份快照不会打断仍在线的单跳建连。节点移除和主控断开仍按各自规则处理。

#### 4.3.4 Consumer 配置优先路径

每条 `forwards` 可设置 `path`，按数据流方向列出完整的 Node ID 序列，例如
`"path": ["node-shanghai", "node-tokyo", "service-node"]`。首项是 Consumer 的数据入口，末项必须是当前服务发现得到的目的 Node；Agent 主控节点不必位于路径中。入口和出口计入路径长度，单节点路径也允许。

省略 `path` 或设置 `[]` 时完全沿用自动选路。配置加载要求 `path` 为数组，最多 8 项，每项为非空、最多 256 字节且不是保留值 `all` 的 Node ID，不能重复；格式错误直接拒绝配置。

对每个新会话，Agent 在查询自动路径缓存前检查配置路径：长度不超过 `routing.max_nodes`，末节点匹配服务位置，拓扑快照与各节点报告未达到 15 秒有效期，入口有可用的本地 ICMP 测量，且相邻 Node 的每条有向边都通过原有质量与年龄校验。全部成立时直接使用配置路径，不与自动路径比较成本或带宽惩罚。任一条件不成立则使用原有自动选路及目的节点缓存；自动选路没有测量候选时仍保留原有直达尝试。

采用配置路径时仅输出一条 DEB 提示，包含服务、目的节点与 `forced=true` 标记，不拼接完整路径或计算路径总成本。

配置路径不写入自动路径缓存，也不复用缓存作为可用性证明。同一服务的不同 forward 可以独立配置路径；路径恢复可用后，后续新会话立即优先采用。可用性只依据最新拓扑和探测判定，不增加实际建路或数据接入失败后的会话内重试，已有会话也不迁移。


## 5. 数据面：协议栈、流控与调度

数据面是 RelayWeave 实现超低时延与超高吞吐的核心。它负责在物理传输通道上承载各条并发业务流，运行在 `cluster_data_io` 执行域。

```mermaid
flowchart TD
    Agent["Agent 数据接入：TCP / TLS / UDP / DTLS"] --> Endpoint["FlowStream / FlowDatagram"]
    Endpoint <-->|"有界跨域队列、PooledBuffer 所有权转移"| Flow["FlowProtocol"]
    Flow --> Choice{"传输类型"}
    Choice -->|"TCP"| Credit["逐方向 DATA 信用窗口：320 KiB"]
    Credit --> Fair["NodeLink：FairQueue 调度"]
    Choice -->|"UDP"| Drop["有界队列，拥塞丢弃"]
    Fair --> Link["LnkChannel：32 字节二进制帧头"]
    Drop --> Link
    Link --> Network["普通 TCP / UDP NodeLink"]
```

---

### 5.1 数据通道二进制帧与接入协议

Agent 接入、NodeLink 建链和业务转发各有独立封装。TCP 接入完成后直接传输字节流，跨节点转发和 UDP 业务使用下述二进制头。

#### 5.1.1 固定二进制帧头结构 (LnkFrameHeader: 32 字节)

跨节点物理 `NodeLink` 上流转的每一个数据或控制帧，都包含 **32 字节** 的 `LnkFrameHeader`（`protocol/inc/message.h`）。UDP 在帧头之前另带 8 字节 link ID。下图偏移量从帧头起算。

```mermaid
flowchart LR
    A["偏移 0：Magic 1B"] --> B["偏移 1：Version 1B"]
    B --> C["偏移 2：Kind 1B"]
    C --> D["偏移 3：Flags 1B"]
    D --> E["偏移 4：Body Length 4B"]
    E --> F["偏移 8：Epoch 8B"]
    F --> G["偏移 16：Flow ID 8B"]
    G --> H["偏移 24：Sequence 8B"]
```

| 字段 | 长度 | 含义与取值约束 |
|---|---|---|
| **Magic** | 8 bits | 固定魔数 `0x4E`（ASCII 字符 `'N'`），用于快速识别非法字节流。 |
| **Version** | 8 bits | 协议版本号，当前版本为 `2`。 |
| **Kind** | 8 bits | 帧类型枚举（`LnkFrType`），详见 5.1.2 节。 |
| **Flags** | 8 bits | 标志位集合。低 1 位（Bit 0）表示 `reverse`（反向数据传输标识）。 |
| **Body Length** | 32 bits | 网络字节序（大端）。后续承载的用户载荷字节数，最大不超过 65,467 字节。 |
| **Epoch** | 64 bits | 本帧所属的集群版本号，与当前集群 Epoch 不一致时立即丢弃。 |
| **Flow ID** | 64 bits | 逻辑流的全局唯一 64 位标识；若为 NodeLink 控制帧（如 Ping/Pong/Attach/Attached），此字段填 `0`。 |
| **Sequence** | 64 bits | 复合序列号。在 Ping/Pong 中用作单调心跳序号；在 Credit 帧中用作累加信用上限（Cumulative Limit）。 |

#### 5.1.2 帧类型枚举与语义规范 (LnkFrType)

`LnkFrType` 覆盖数据传输与链路层控制指令：
- `Data (1)`：携带用户业务载荷数据帧。
- `Fin (2)`：流式传输半关闭通知帧。表示本方向的数据已发送完毕，不再有后续 Data 帧。
- `Reset (3)`：流异常中断帧。强制销毁指定 Flow。
- `Ping (4) / Pong (5)`：物理链路心跳探测与往返时延测量帧。
- `Attach (7) / Attached (8)`：UDP NodeLink 建立时的双向对称关联激活握手帧。
- `Credit (9)`：逐跳流量控制帧。下游向上游返还信用额度，`sequence` 携带累加释放上限。

#### 5.1.3 Agent 业务接入头

1. **TCP/TLS 控制绑定 `RelayAttach`**：Node 接受普通 TCP socket，生成密码学安全的 32 字节随机 `connection_id` 并原样发送。Agent 精确读取后，经原主控 mTLS 发送下列报文；主控按 `node_id` 转送至数据 Node，携带经过认证的来源 Node 和 Agent session 身份。

   ```json
   {"command":"relay.attach","params":{"role":2,"uuid":1048576,"ticket":9876543210,"connection_id":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","node_id":"edge-1"}}
   ```

   `Producer=1`、`Consumer=2`，UUID 与 ticket 非零；编号为固定 64 位小写十六进制字符串。数据 Node 校验实际 AgentPeer、角色和当前票据，随后在 transfer_tcp_io 原子地消费待绑定 socket。相同请求幂等，不同连接不能覆盖已有槽位。编号公开而无授权能力，ticket 不在数据 TCP 上发送。未绑定连接受 `tcp.max_setup_connections` 和 `tcp.setup_timeout_ms` 限制；提前业务数据、断开、超时或停止均回收。单节点两端 UUID 相同、票据不同；多节点首末 UUID 各自分配。

2. **端到端 TLS 业务**：收到 `relay.ready` 后，两端 Agent 使用 TLS 1.3 双向 X.509 握手，Consumer 为 client、Producer 为 server。两端使用独立设备证书，按第 6.1.3 节校验身份。Consumer 在加密通道内发送 4 字节大端长度及服务名（最多 64 字节）；Producer 核对服务、连接目标后返回单字节 `1`。随后每个加密业务帧为 4 字节大端长度及数据，最大 64 KiB，与 NodeLink 载荷上限无关；零长度是单方向业务 FIN。两方向排空后才交换 TLS close_notify，再半关闭 TCP 并等待对端 EOF。Node 始终只转发原始 TCP 字节，既不解密也不解析业务帧。

3. **UDP `DatagramHeader`**：Agent 的业务数据报以 8 字节大端非零 `session_id` 开头。首次接入直接发送 `WireMessage::pack(relay.attach)`，不加 session 头；收到 ready 前每 500ms 重试 attach，未协商分片时业务报文为会话头 + 用户载荷。Node 根据会话 ID 解复用并绑定来源地址。UDP 两端有各自的会话 ID，无 TCP 式接入连接。

4. **UDP NodeLink 封装**：8 字节 link ID + 32 字节 `LnkFrameHeader` + 载荷，最大用户载荷为 `65507 - 8 - 32 = 65467`；该 link ID 不等于 Agent 的 session ID。

#### 5.1.4 UDP 分片协商与重组

1. 多跳路径先建流。各节点在 `FlowPrepared` 中上报前后两段的出站上限。Master 对每个方向取最小值，通过 `FlowOpened` 下发。缺少节点或 Master 的上报时，相应中继段按 576 字节计算。单节点路径跳过这一步。
2. Agent 收到接入端点后，`UdpChannel::configure` 保存会话头和原始数据报上限。接入地址为 IPv4 时，Agent 用 `UdpLimits::write` 在 `relay.attach` 中写入 `udp_fragment_version=1`、`udp_forward_bytes` 和 `udp_reverse_bytes`，只提供本地接入段的初始值。正向从 Consumer 到 Producer，反向相反。单节点直接合并双方接入段限制。多节点由 Egress 在 `relay.peer.attached` 中报告 Producer 接入段，Ingress 逐方向合并两端接入段和中继段的限制，通过 `relay.peer.ready` 返回 Egress。首末节点分别用 `relay.ready` 通知本端 Agent。
3. 收到 `relay.ready` 后，`UdpChannel::activate` 按角色保存发送和接收两个方向的分片上限。Linux 上仅协商成功的 Agent 中继套接字启用 DF。节点共享套接字保留系统分片策略。未协商时沿用原始报文格式，依赖 IP 分片的大报文在运营商丢弃分片时仍可能丢失。

| 路径段 | IPv4 总长中需要扣除的字节 | PMTU 为 1300 时每片用户载荷 |
| --- | --- | --- |
| Agent ↔ Node | IPv4 20 + UDP 8 + 会话 ID 8 + 分片头 8 | 1256 |
| Node ↔ Node | IPv4 20 + UDP 8 + link ID 8 + NodeLink 帧头 32 + 分片头 8 | 1224 |

协商成功后，每个业务数据报即使只有一片也带 8 字节大端分片头，依次为非零报文序号（32 位）、字节偏移（16 位）、原始总长度（16 位）。空数据报的偏移和长度均为零。发送端按偏移顺序逐片异步发送，上一片发送完成后立即提交下一片。除末片外，每片载荷长度等于该方向协商的上限。

Agent 通过 `send()` 和 `receive()` 转发普通 UDP 和 DTLS 业务报文。每个 `UdpChannel` 首次接收时分配私有的 `RecvState`，由通道持有收包区和重组状态。同一通道同时只允许一个接收操作。UDP 发送只处理封装和分片，不为分片设置定时器。普通接收调用 `receive(socket)`。DTLS 等待 OpenSSL 重传或服务请求重试时调用 `receive(socket, deadline)`。只有超时才返回 `data() == nullptr` 的缓冲区，并保留未完成的重组状态。空数据报长度为零，`data()` 仍指向收包区。

单片报文直接从收包区交付，不影响正在重组的大报文。多片报文按偏移写入数据报缓冲区，位图记录已收到的分片，允许同一报文内乱序。偏移未对齐、长度不匹配、越界或重复的分片会被丢弃。收齐后直接借用数据报缓冲区交付，本地异步发送完成后才继续接收。

每个会话最多保留最近两个已开始重组的大报文。收到更新序号的合法分片时，若当前报文尚未收齐，则将它移到上一槽，淘汰更早的报文。只有已占槽的旧报文可以继续补片。两槽按收齐顺序交付，互不等待，不设超时定时器。每槽首次使用时申请 65,508 字节并复用，只交换缓冲区所有权。协商后只收单片报文时无需分配重组缓冲区，顺序重组只用一个，交错时才用第二个。

单片和多片报文共用 32 位序号，从 0xffffffff 回绕到 1。接收端用有符号差值判断分片的新旧。单片报文的序号领先上次重组序号达到四分之一圈时，接收端清除两槽的旧重组记录，避免长时间只传小包后，序号差超过半圈导致新大包被误判为旧包。

单跳和多跳都只在建连时协商一次分片大小。会话期间不发送 UDP 探测包，忽略旧版本的零序号帧。发送遇到 `EMSGSIZE` 时丢弃当前数据报，保持会话和分片大小不变。路径 MTU 降低后，超过新上限的报文可能持续丢失，重新建立会话时才会采用更新后的测量值。

#### 5.1.5 DTLS 端到端数据报

`dtls` 是独立的业务协议，服务注册与查询须精确匹配。Consumer 的本地监听、Producer 的目标套接字和 Node 传输都复用 UDP。两端 Agent 收到 `relay.ready` 后，在各自的 `UdpChannel` 上运行 OpenSSL DTLS 1.2。Asio 负责套接字和定时器，OpenSSL 的数据报 BIO 对保留记录所在的报文边界。Node 无需业务密钥，沿用 UDP 端口、转发、容量与限速，线路统计包含握手和加密开销。

1. Consumer 作为客户端，Producer 作为服务端，复用 §6.1.3 的双向 X.509 校验。握手重传由 OpenSSL 定时器驱动。`DtlsChannel::handshake()` 和 `confirm()` 各自使用局部定时器。握手阶段采用握手时限与总建立时限中较早的截止时间，服务请求和首次确认沿用同一总建立截止时间。到期时取消当前阶段的协程，等待在途收发结束后返回 `timed_out`。
2. 握手成功后，Consumer 在加密通道内发送 4 个零字节和完整服务名。Producer 核对服务名后才解析并连接目标 UDP 地址，再返回 4 个零字节。Consumer 在总建立时限内每 250 毫秒重试，收到确认后才发送缓存的首包。等待确认时丢弃先到的业务分片，保持本轮重试时间和总截止时间不变。Producer 进入转发后对重复请求只回复确认，不再使用建立期的截止时间。控制记录不交付给应用。
3. 每份业务报文按 [RFC 6347 §4.1](https://www.rfc-editor.org/rfc/rfc6347.html#section-4.1) 的单记录明文上限 16,384 字节切分。每条记录的明文包含 §5.1.4 的 8 字节分片头和最多 16,376 字节数据，分片头随数据一起认证。非零序号区分业务和控制。空报文发送一条只有分片头的记录。单节点 65,499 字节和多节点 65,467 字节的上限均保留，最多用四条记录。
4. 加密后每个 BIO 数据报独立走 §5.1.4 的分片流程。接收端先重组密文，再经 DTLS 认证解密，最后重组原始应用数据报。两层序号和双槽重组窗口各自独立。缺片不交付部分数据，不阻塞下一份完整报文。业务层不发送确认、不重传、不保证顺序。
5. 单个业务写协程与读协程各自持有独立的发送缓冲。业务写入时，OpenSSL 消费明文后即可把密文取回同一缓冲。读侧产生的控制报文使用另一缓冲。若一次调用产生多个数据报，先将额外的数据报从 BIO 取出，再等待异步发送。每块缓冲保留至对应数据报的最后一片发送完成。

---

### 5.2 逻辑流传输引擎 (FlowProtocol)

`FlowProtocol` 声明于 `protocol/inc/flow_protocol.h`，是承载所有逻辑流的顶层状态机服务。

#### 5.2.1 FlowState 生命周期与状态迁移

每个 Flow 在节点内维护一个 `FlowState` 对象：

```mermaid
stateDiagram-v2
    [*] --> Prepared: prepare_flow
    Prepared --> Active: commit_flow
    Prepared --> Closed: 准备超时或回滚
    Active --> Active: 单方向 Fin，另一方向继续
    Active --> Closed: 显式关闭、Reset 或故障
    Closed --> [*]: 清理状态与排队帧
```

- **`Prepared` 阶段**：节点响应 Master 的 `FlowPrepare` 事务，初始化流控参数与缓冲区队列，但不接收和转发数据帧。
- **`Active` 阶段**：收到 `FlowCommit` 后进入激活状态。允许数据在邻接链路与端点间流转，本地端口绑定后启动对应的端点收发任务。
- **`Closed` 阶段**：双向传输结束或收到异常关闭指令，释放所有排队帧与流控额度，向控制面抛出排空事件。

#### 5.2.2 流式传输端口：FlowStream

面向 TCP 与 TLS 业务，业务数据通过 `FlowStream` 进出：
- `pool` 由端口共享持有。首末 Node 的 `StreamPipeline` 对 TCP 和 TLS 使用相同的 32 KiB 读取缓冲，再按实际读到的字节数复制到池块。TLS 帧只由两端 Agent 解析。
- `send(PooledBuffer)`：向 Flow 写入不超过 `maximum_chunk_size` 的数据块，封装为 `LnkFrame` 并受发送信用约束；信用不足时由有界发送队列向调用方传递背压。
- `finish_send()`：触发本端半关闭，向下游排队发送 `Fin` 帧。
- `receive()`：协程等待下游数据交付；返回 `std::nullopt` 时表示收到对端 `Fin` 帧（EOF）。
- `complete_receive()`：**核心流控反馈契约**。调用方仅在真正将数据写出给本地客户端或下游 Socket 后，才调用此接口，触发流控信用向上游释放。

#### 5.2.3 数据报传输端口：FlowDatagram

面向 UDP 业务，通过 `FlowDatagram` 交互：
- `try_send(std::span<const std::uint8_t>)`：非阻塞快速发送。队列满、端口关闭或分配失败时返回 `false`；超限载荷抛出参数错误，由入口预先检查并丢弃。
- `receive()`：协程等待下一个有效数据报。

---

### 5.3 物理邻接传输层 (LnkChannel & NodeLink)

`LnkChannel` 负责底层物理 Socket 的实际 I/O 驱动与多路复用。

- **TCP NodeLink**：
  - 物理连接建立时先交换 CBOR `link.attach` / `link.attached` 进行对端确认，之后切入全二进制数据流。
  - 每个连接拥有独立的 `tcp_read` 与 `tcp_write` 协程循环。写路径由 `FairQueue` 统一调度；读路径解析 32 字节帧头后，直接通过 `FlowProtocol::receive()` 按 Flow ID 分派。
- **UDP NodeLink**：
  - 节点间采用单一共享 UDP Socket（端口 18448）。
  - 在正式转发前，两端必须通过定长 `Attach` / `Attached` 帧完成双向对端识别与端口绑定。

---

### 5.4 逐跳信用流控机制 (Hop-by-Hop Credit Flow Control)

RelayWeave 摒弃了端到端粗粒度的 TCP 窗口流控，在 Overlay 网络中实现了**逐跳（Hop-by-Hop）的精细化信用流控**。

#### 5.4.1 逻辑计费模型与 LnkFrame 内存开销计算

同一条 TCP Flow 的两个方向独立计费。`LnkFrame::charge_for_payload(S)` 根据载荷字节数计算本地占额。DATA 按同一数值扣减线上信用，FIN 只占本地预算。

$$
\text{charge}(S) = 128 + \begin{cases} 0, & S = 0 \\ \text{bit\_ceil}(\max(S, 256)), & S > 0 \end{cases}
$$

- **空帧与 FIN 帧**：固定计费 **128 字节**。
- **带载荷数据帧**：基础管理开销 128 字节加上载荷向上取整至 2 的幂次（最小 256 字节）。例如 1000 字节载荷向上对齐为 1024，计费为 `128 + 1024 = 1152` 信用额度。
- **内存对齐静态断言**：源码中静态断言 `sizeof(LnkFrame) <= 128`，确保逻辑计费模型覆盖底层对象元数据开销。

池块按实际载荷长度分配，本地预算与线上 DATA 信用均使用 `LnkFrame::charge()`，保持收发双方一致。TCP 读到 1 字节时，只创建 1 字节池块，本地占额与 DATA 信用均为 `256 + 128`。本地占额和线上信用仍独立维护，在实际写出或下游消费后释放；FIN 占用本地管理预算，不消耗 DATA 信用。

#### 5.4.2 状态变量与发送准入控制

每个方向的窗口 `W` 为 320 KiB。发送方维护累计已发送的 DATA 计费量 `sent_bytes` 和对端授予的累计上限 `send_limit`。初始 `send_limit` 为零，第一条有效 CREDIT 必须授予完整窗口。

1. **本地准入**。入口的 `Stream::try_send` 检查 DATA 计费量能否放入本地剩余预算。预算不足时等待释放。即使 DATA 已占满窗口，仍可排入该方向唯一的 FIN。
2. **逐跳发送**。`Stream::flush` 按顺序检查 `pending_frames` 队首。只有 `charge(DATA) <= send_limit - sent_bytes` 时才移入 NodeLink 发送队列并增加 `sent_bytes`。FIN 消耗零线上信用，仍须等待排在前面的 DATA。RESET 直接提交。
3. **在途上限**。接收方只在消费后增加 `released_bytes`。因此单跳、单方向尚未释放的 DATA 计费量满足 `sent_bytes - released_bytes <= W`。整帧在准入前检查，窗口无需再加一个最大帧。此界限不含端口交接、读取缓冲、内存池保留空间与内核缓冲。

#### 5.4.3 信用发布、合并与定时聚合调度

- **初始与后续授信**。提交 Flow 时发布初始窗口。后续 CREDIT 的 `sequence` 等于 `released_bytes + W`。发送方忽略未增长的旧上限，拒绝使剩余信用超过一个窗口的更新。
- **即时发布**。尚未通告的释放量达到四分之一窗口（80 KiB），或已收到的 DATA 耗尽上次授信时，立即发布新限额。
- **定时合并**。其余释放由同一 `FlowProtocol` 共享的 `credit_deadline_` 调度。第一次待更新时设置 20 ms 期限，后续释放不推迟期限。每条 NodeLink 的 `credits` 再按 Flow ID 和方向合并待发更新。

#### 5.4.4 慢末端背压传递与链路级恢复分析

末端向 Agent 写入阻塞时，传输任务推迟调用 `FlowStream::complete_receive()`，该方向不再返还已占用的信用。中间节点耗尽下游授信后，后续数据留在 `pending_frames`。只有完成相邻链路写入，才能释放对应本地占额并更新上游信用。背压逐跳传到入口，入口的发送协程等待可用空间，暂停继续读取 Agent 的 TCP 数据。

末端恢复写入后，信用按上述阈值或定时器逐跳更新。恢复速度取决于链路时延、写入进度与队列调度。

---

### 5.5 近似公平队列调度算法 (FairQueue)

#### 5.5.1 多流复用问题与公平队列设计目标

当成百上千条并发 Flow 共享同一条物理 TCP NodeLink 发送连接时，如果采用朴素的单 FIFO 队列，一个突发发送大文件的 Flow 会迅速填满整个发送队列，导致交互式 SSH 等小数据流面临严重的队头阻塞。

传统的加权公平排队（WFQ）算法需要为每个流维护独立的子队列和时间戳，在高并发连接下会产生较大的内存开销与常数级遍历成本。

`protocol/inc/fair_queue.h` 实现了实用的 **FairQueue** 算法，其设计目标为：
1. 内部仅维护单一扁平 `std::list<Entry>`，无需维护多级子队列；
2. 出队严格在队首 `O(1)` 弹出；
3. 入队时通过**同标签交错插入（Tag Interleaving）**，实现无饿死的近似轮询调度；
4. 流关闭时支持按标签批量删除，不破坏其他流的相对排队顺序。

#### 5.5.2 标签定义、交错插入规则与成员扫描集合复用

FairQueue 将调度工作前移到入队阶段：**先保持同一流方向的帧顺序，再把新帧插入其他流帧之间的合适位置**。发送协程始终读取队首，因而可以使用单一列表完成多流交错调度。

##### 1. 流标签与同流顺序

流标签定义为 `FlowWriteTag { const FlowState *flow, bool reverse }`，由具体 Flow 对象与传输方向共同标识。两个方向分别参与调度，同一数值 Flow ID 被新对象复用时，也可通过对象身份区分。

每次插入都从**队列中最后一个同标签项之后**开始查找位置，确保同一标签始终保持 FIFO 顺序。TCP DATA 与 FIN 使用同一套标签与队列，FIN 因此排在该方向此前的 DATA 之后，保留业务半关闭语义。

##### 2. 最长不重复标签前缀与插入边界

`push(tag, value)` 的具体过程分为以下四步：

1. **确定扫描起点**：如果 `last_inserted_` 仍有效且标签与本次相同，直接取其后继；否则从队尾反向查找最后一个同标签项，找到后从其后继开始扫描；当前队列中没有该标签时，从队首开始。
2. **清空本次扫描记录**：调用 `seen_.clear()`，为本次扫描重新记录出现过的标签。
3. **跳过最长不重复前缀**：依次检查当前位置标签。若该标签首次进入 `seen_`，扫描位置向后移动；一旦遇到已出现的标签，停止扫描。
4. **就地插入并更新缓存**：在停止位置之前执行 `list::insert`；若已到队尾，则追加到末尾。将新节点保存到 `last_inserted_`，供后续连续同标签入队复用。

**插入边界由扫描区间中的首次重复标签决定，该标签可以属于任意 Flow。** 例如向 `A1, B1, A2, B2` 插入此前不存在的 `C1`，扫描先跳过 A1、B1，在第二个 A 标签的 A2 处停止，得到 `A1, B1, C1, A2, B2`。

标签互不相同的片段相当于一次局部轮询：已经在该片段出现的流即将再次占据发送位置时，新帧获得插入机会。此轮次由当前队列内容自然形成，调度器只维护扫描集合与插入位置缓存。

```mermaid
flowchart TD
    Start["push：标签与新帧"] --> Hint{"缓存有效且标签相同？"}
    Hint -->|"是"| Cached["从缓存项后继开始"]
    Hint -->|"否"| Find["反向查找最后一个同标签项"]
    Find --> Found{"找到同标签项？"}
    Found -->|"是"| After["从该项后继开始"]
    Found -->|"否"| Head["从队首开始"]
    Cached --> Clear["清空本次 seen 集合"]
    After --> Clear
    Head --> Clear
    Clear --> Remaining{"当前位置仍有元素？"}
    Remaining -->|"是"| Unique{"当前位置标签首次出现？"}
    Unique -->|"是：加入 seen"| Advance["扫描位置后移"]
    Advance --> Remaining
    Unique -->|"否：遇到重复标签"| Insert["在当前位置之前插入新帧"]
    Remaining -->|"否：到达队尾"| Insert
    Insert --> Update["更新 last_inserted 缓存"]
```

##### 3. 多流突发入队推演

设 A 流已经积压 A1、A2、A3，随后 B、C 两条流连续到达。各次插入的扫描过程如下：

| 新到帧 | 扫描起点 | 跳过的标签片段 | 停止位置 | 插入后的队列 |
|---|---|---|---|---|
| B1 | 队首 A1 | A1 | A2：A 标签重复 | A1, B1, A2, A3 |
| B2 | 最后一个 B 标签项 B1 之后 | A2 | A3：A 标签重复 | A1, B1, A2, B2, A3 |
| C1 | 队首 A1 | A1, B1 | A2：A 标签重复 | A1, B1, C1, A2, B2, A3 |
| C2 | 最后一个 C 标签项 C1 之后 | A2, B2 | A3：A 标签重复 | A1, B1, C1, A2, B2, C2, A3 |

```mermaid
flowchart TD
    A["A1, A2, A3"] -->|"加入 B1"| B["A1, B1, A2, A3"]
    B -->|"加入 B2"| C["A1, B1, A2, B2, A3"]
    C -->|"加入 C1"| D["A1, B1, C1, A2, B2, A3"]
    D -->|"加入 C2"| E["A1, B1, C1, A2, B2, C2, A3"]
```

B2、C2 都排在各自前一帧之后，同时穿插在 A 的积压帧之间。队首 A1 始终保留下一次发送机会，新流量则可以在 A2 之前参与交错，兼顾旧帧推进与新流响应。

当扫描区间内各标签均不重复时，新帧直接追加到末尾；当同标签帧已在队尾时，新帧也直接追加。两种情况都延续该流既有的帧顺序。

##### 4. 插入缓存与扫描集合复用

- **连续入队缓存**：`last_inserted_` 指向最近插入的节点。连续同标签入队时，它恰好也是该标签的最后一个排队项，可以省去反向查找；其他情况下仍按列表内容定位。
- **稳定迭代器**：`std::list` 插入保持已有节点迭代器有效；`pop()` 删除缓存项时将其失效，`erase(tag)` 与 `clear()` 在删除前统一清除插入缓存。
- **哈希桶复用**：成员 `seen_` 在每次扫描前清空，保留底层桶容量以减少重复扩容；列表节点与哈希集合元素仍按需分配。

#### 5.5.3 算法复杂度、出队/删除语义与正确性验证

##### 1. 操作复杂度与调度开销

设当前队列总长度为 `Q`，各操作的开销如下：

| 操作 | 复杂度 | 行为 |
|---|---|---|
| `push(tag, value)` | 通常哈希假设下最坏为 `O(Q)` | 反向定位最后一个同标签项，再扫描不重复标签片段；缓存命中时省去定位步骤。 |
| `front()` / `pop()` | `O(1)` | 直接访问并移除队首，发送热路径无需寻找下一个流。 |
| `erase(tag)` | `O(Q)` | 线性删除指定标签的全部排队项，保留其他项的相对顺序。 |
| `clear()` | `O(Q)`，另含扫描集合元素清理 | 释放排队节点、载荷与集合元素，重置缓存状态。 |

交错单位为**帧及其流方向标签**。不同流的帧长可以不同，因此实际字节份额与等待时间还取决于载荷大小、活跃标签数、信用窗口和物理链路速率；FairQueue 提供近似轮询的帧级公平性。

##### 2. NodeLink 发送路径中的协作

TCP NodeLink 将 DATA 与 FIN 放入 `writes` 公平队列，Credit 按 Flow ID 与方向在 `credits` 中合并，其他控制帧进入 `controls`。写协程优先处理控制帧与 Credit；当业务队列非空时，连续发送 16 个控制帧后选取一个业务帧，再重新开始控制优先计数。

Flow 关闭时，分别清除该对象正反两个方向的排队标签，释放尚未发送的载荷。逐跳信用负责准入与背压，FairQueue 负责已进入共享业务发送队列的出队次序，两者共同控制多流复用时的积压与响应延迟。

##### 3. 参考模型与有界状态验证

`test/protocol/fair_queue_test.cpp` 使用独立的向量参考模型描述“最后一个同标签项之后，跳过最长不重复前缀再插入”的规则，并逐操作核对实际队列：

- **穷举轨迹**：遍历三种标签入队与一次出队操作的全部 65,536 条八步轨迹，检查出队顺序、同标签 FIFO、排空后的剩余项与空队列状态。
- **混合操作**：以固定随机种子覆盖入队、出队、按标签删除与清空，并使用常量哈希模拟冲突；同时验证可移动载荷与分配资源的生命周期。
- **积压推进模型**：以八个 A 帧为初始积压，在每次出队前插入 1～3 个 B/C 帧，搜索有界状态图，检查是否存在持续阻止末尾旧 A 帧前进的循环。

这些验证分别覆盖插入语义、流内顺序、删除行为与有界负载下的进展性，为单列表近似公平调度提供可复现的依据。

---

### 5.6 内存池与零拷贝流水线 (PMR Buffer Pool)

#### 5.6.1 std::pmr::synchronized_pool_resource 载荷缓冲池设计

每个 `FlowProtocol` 创建一个 `std::pmr::synchronized_pool_resource`，由协议和端口共享，允许在传输域分配、在集群数据域归还。构造时指定 `largest_required_pool_block = 65536`，上游为 `std::pmr::new_delete_resource()`。具体分档和扩容由标准库决定，代码没有预热固定尺寸的块。

#### 5.6.2 PooledBuffer 跨执行域所有权转移

`protocol/inc/lnk_channel.h` 封装了 `PooledBuffer`：
```cpp
class PooledBuffer {
    struct Deleter {
        std::size_t size = 0;
        std::shared_ptr<std::pmr::memory_resource> resource;
        void operator()(std::uint8_t *storage) const noexcept {
            resource->deallocate(storage, size);
        }
    };
    std::unique_ptr<std::uint8_t, Deleter> storage_;
};
```
- **智能析构器携带池指针**：当 `PooledBuffer` 跨越执行域从 `transfer_tcp_io` 投递至 `cluster_data_io` 并在数据写出后析构时，其自带的 Deleter 将内存归还给其原始所属的 PMR 内存池，无需显式跨线程回调。
- **完整载荷所有权**：`size()` 直接读取 Deleter 保存的请求分配长度，载荷始终覆盖完整池块；移走或清空后返回零。无需单独保存有效长度或提供截短、容量接口；池自身的分配器元数据和历史保留容量仍需通过 RSS 另行评估。

#### 5.6.3 数据热路径分配与拷贝分析

1. **入口**。多跳 TCP/TLS 共用 `StreamPipeline::read_remote_pair`。每个读取协程复用一个 32 KiB 缓冲区，再按实际读取长度复制到 `PooledBuffer`。跨域发送使用零容量通道，协议发送循环最多暂存一块等待本地窗口的载荷。读取缓冲与这块暂存载荷均需在计费窗口外另计。
2. **中间跳**。TCP NodeLink 按帧头声明的长度直接读入本节点的池块。节点内经 `pending_frames` 和 `FairQueue` 移交所有权，写出后释放本地占额，按 §5.4 更新上游信用。业务 TLS 字节始终保持密文。
3. **出口**。`FlowStream::receive()` 把载荷交给传输域，向 Agent 写出完成后才调用 `complete_receive()`。池块随最后的拥有者析构归还。

Agent 的 `send_tls` / `receive_tls` 分别复用 32 KiB 本地 TCP 接收缓冲及 64 KiB TLS 接收缓冲，校验业务长度并发送 DATA/FIN；只支持实际使用的 TCP↔TLS 两个方向。同步 `decode_tls_data_size` / `encode_tls_data_size` 只编解码业务长度头。Node 删除 TLS 帧分支与 TLS↔TLS 复制，单节点统一 `relay_tcp`，多节点统一 TCP↔Flow；计数及限速按实际转发字节计费，TLS 包含握手、record 与加密业务帧开销，连接编号及控制 attach 不计入业务流量。


## 6. 安全体系与证书信任模型

RelayWeave 构建在**严格的双向 TLS（mTLS）与物理隔离的双证书颁发机构（Dual-CA Architecture）**之上。本章阐述双 CA 隔离架构、证书职能划分与身份校验规则。证书签发、安装部署、轮换与排障见 [证书制作与部署](证书制作与部署.md)。

```mermaid
flowchart TD
    ServerCA["Server CA"] -->|"签发 serverAuth + clientAuth"| NodeCert["Node 证书"]
    ClientCA["Client CA"] -->|"签发 clientAuth"| AgentCert["Agent 证书"]
    AgentCert -->|"客户端身份"| AgentTLS["Agent 到 Node：控制 mTLS"]
    NodeCert -->|"服务端身份"| AgentTLS
    NodeCert --> ClusterTLS["Node 到 Master：集群控制 mTLS"]
    AgentTLS -->|"Node 用 Client CA 验证 Agent"| ClientCA
    AgentTLS -->|"Agent 用 Server CA 验证 Node"| ServerCA
    ClusterTLS -->|"双方用 Server CA 验证"| ServerCA
    ClusterTLS -.->|"下发建链 token"| Link["NodeLink：普通 TCP/UDP，无 TLS 加密"]
```

---

### 6.1 双向 TLS (mTLS) 与双 CA 隔离架构

#### 6.1.1 Server CA 与 Client CA

Server CA 只签发 Node 证书，节点间 mTLS 和客户端对 Node 的校验使用 `server-ca.pem`。Client CA 单独签发设备证书，Node 控制入口和两端 Agent 的加密业务使用 `client-ca.pem` 验证设备。每个终端独立保管私钥。

#### 6.1.2 控制身份

Node 证书同时具备 `serverAuth` 和 `clientAuth`。设备证书具有 `clientAuth`，能发布服务的 `producer` 和 `agent` 另具备 `serverAuth`。从已验证的唯一 SAN URI `urn:relayweave:<role>:<id>` 提取角色和 ID，与叶证书 SHA-256 指纹、到期时间组成 `PeerIdentity`。

Node 按身份授权控制指令。`consumer` 仅可查询并请求 TLS / DTLS 服务，`producer` 发布服务，`agent` 可兼任两者并使用明文服务，`dashboard` 可读取监控状态。`server.status.reported` 固定包含 `agents` 数组，按在线非 Dashboard 控制会话报告 `id`、`fingerprint`、`peer`、`connected_at`、`expires_at`，时间为 Unix 秒。Node 用 `revocation_version` 报告已应用版本。

#### 6.1.3 Agent 端到端身份与信任边界

Forwarder 的业务 TLS 1.3 和 DTLS 1.2 共用本机控制证书及私钥，独立加载 Client CA，执行双向 X.509 认证并关闭会话恢复。Consumer 校验预期发布者 `peer_id`，Producer 在访问目标前核对角色、设备 ID 和加密请求内的服务名。Node 能观察流量大小和时序、选择路由、断开业务，但没有 Agent 的密钥。

发布端按 TLS / DTLS 服务的 `allowed_peer_ids` 核对证书设备 ID。省略时仅允许完整 `agent`，空数组拒绝所有设备，指定后仅允许列出的 `consumer` 或 `agent` 设备。Node 不持有服务白名单，未获授权的设备可能查到服务并建立临时中继，发布端会在连接实际目标前拒绝请求。

吊销清单中设备 ID 和证书指纹合计最多 960 条。每条最多占 66 个 CBOR 字节，`server.identified` 中 `node_id` 和 `network_ports` 组成的对象编码后最多 2 KiB。加上命令和版本等字段，初始化和广播都可放入一个 64 KiB 控制帧。Master 本机清单和管理回复可额外包含 `revoked_devices`（指纹到设备 ID 的映射），仅供看板展示。该字段不进入下游同步，管理回复超出单帧时沿用控制消息分片机制。

设备控制连接完成双向 TLS 握手后，首条应用命令必须是 `server.identify {}`。Node 在 TLS 握手完成后立即检查当前吊销清单和 Master 同步状态，收到 `server.identify` 后再次检查，覆盖等待期间的策略变化。未初始化的连接不能注册、查询或打开服务。心跳由传输层独立处理。

- `consumer`、`producer`、`agent` 都会收到 `params.revocations`。Agent 在传输线程应用初始清单，成功后才注册、发现服务。后续更新由 Node 通过同一连接主动推送，每次重连重新同步。
- `dashboard` 收到节点信息和当前连接的 `dashboard_admin` 标志，不接收清单广播。看板通过监控连接发送管理请求，用 `request_id` 匹配响应。仅 Master 回环来源且证书 ID 匹配 `control.dashboard_admin_id` 的看板可以查询、修改清单。断线后不重放写入。

Agent 和 Slave 在初始吊销清单应用完成后释放握手响应中的临时 JSON，再进入持续接收循环。后续校验使用已生效的策略。

Master 串行校验变更，查询和更新均拒绝未知字段。清单内同一类型不允许重复条目，输出按设备 ID 和指纹分别排序。每次更新只生成一份清单快照，保存成功后用同一份快照广播并回复 Dashboard。查询和被拒绝的更新不触发广播。每个 Node 对一次广播只编码一次，直连业务设备和已加入的 Slave 共用不可变帧。

Slave 与 Master 失联或保存策略失败时关闭已认证会话，重连时从 `cluster.joined` 的 `params.revocations` 同步。Node 和 Agent 按 ID 或证书指纹清退命中会话，证书到期按系统时钟独立触发。详见[证书制作与部署](证书制作与部署.md)。

### 6.2 身份校验与 SAN 规划规范

#### 6.2.1 控制连接名称与集群成员标识

证书 SAN 应覆盖客户端实际用于控制连接的名称。Agent 校验 `server.host`，Slave 校验 Master 的 `cluster.address`。使用 IP 时填写对应 IP SAN，使用域名时填写对应 DNS SAN。仅用于业务转发的地址不参与这项校验。

Agent 的 `certificate.server_name` 控制 SNI。省略时使用 `server.host`，空字符串关闭 SNI，指定其他字符串时发送该值。三种情况下，证书校验目标始终为 `server.host`。Dashboard 的 Python 客户端则使用非空 `certificate.server_name` 校验证书，省略或留空时使用 `server.host`。

Master 先通过集群 mTLS 验证对端节点证书，再由 `ClusterRoom::available` 检查 `cluster.join` 声明的 `node_id` 是否有效且未被占用。当前实现未将该标识与证书 Subject 或 SAN 绑定。集群消息的 `source` 取自该连接已登记的成员标识。

#### 6.2.2 Agent-to-Node 与 Node-to-Node 双向验证矩阵

| 通信通道 | 握手类型 | 客户端校验服务端的规则 | 服务端校验客户端的规则 |
|---|---|---|---|
| **Agent 对 Agent 业务** | TLS 1.3 / DTLS 1.2 | Client CA、服务端用途、角色及预期设备 ID | Client CA、客户端用途、角色和服务白名单。两端检查有效期，两端均检查自动同步的吊销清单。 |
| **Agent -> Node 控制面 (18443)** | mTLS | 校验 Server 证书由 `server-ca.pem` 签发；校验连接的目标 IP/域名匹配 Server 证书的 SAN 列表。 | 校验 Client 证书由 `client-ca.pem` 签发；检查证书未过期。 |
| **Node -> Master 集群控制 (18447)** | mTLS | 校验 Master 证书由 `server-ca.pem` 签发；校验 Master 的 SAN。 | 要求 Slave 提供受 Server CA 信任的节点证书。成员标识另按 §6.2.1 检查。 |
| **Node <-> Node 数据链路 (18448)** | 普通 TCP/UDP | 基于 Master 下发的 Token 和共享连接确认完成配对，数据面采用定长二进制帧头，不运行附加 TLS。 | 基于 Master 下发的 Token 和共享连接确认完成配对。 |

---

## 7. 端到端业务全流程与时序

### 7.1 单节点中继业务时序 (Single-Node Relay)

下图展示单节点 TCP/TLS 业务。Consumer 的控制请求可以经主控代转到服务所在 Node。UDP 的接入与分片协商见 §5.1.3–5.1.4。

```mermaid
sequenceDiagram
    participant C as Consumer Agent
    participant N as Node 控制域
    participant D as Node 传输域
    participant P as Producer Agent
    participant T as Target
    C->>N: relay.open（service, protocol, request_id）
    N->>D: install_local_pair：相同 uuid、不同 ticket
    N->>C: relay.opened（request_id, data_port, uuid, ticket）
    N->>P: relay.offer（data_port, uuid, ticket）
    opt TCP 业务
        P->>T: 连接目标服务
    end
    C->>D: 数据 TCP 读取编号，控制 mTLS relay.attach
    P->>D: 数据 TCP 读取编号，控制 mTLS relay.attach
    D->>D: 验证并配对
    N->>C: relay.ready
    N->>P: relay.ready
    opt TLS 业务
        C->>P: 经 Node 进行 TLS 1.3 双向 X.509 握手
        C->>P: 加密服务名确认请求
        P->>T: 认证和服务核对成功后连接目标
        P-->>C: 加密成功确认
    end
    C->>D: 双向业务数据
    D-->>C: 反向数据
    D->>P: 双向业务数据
    P-->>D: 反向数据
    P->>T: 双向业务数据
    T-->>P: 反向数据
    Note over C,P: TLS 业务 FIN 由 Agent 加解密，双向排空后交换 close_notify
    C->>D: 载体 TCP EOF（TLS 在完整关闭后发送）
    D->>P: 对向写半关闭
    P->>T: shutdown send
    T-->>C: 经 Producer 和 Node 返回剩余响应
    Note over C,T: 双方向完成后清理本地会话
```

#### 流程关键阶段说明

1. **会话协商（信令阶段）**：
   - Consumer Agent 捕获本地客户端连接，向 Node 控制端口（18443）发送 `relay.open`。
   - Node 验证服务存在并分配 Node 本地唯一的 `uuid` 与双端独立的鉴权凭证 `ticket`。
   - Node 在 `control_io` 上创建 `SingleSession`，向 Producer 发送 `relay.offer`、向 Consumer 返回 `relay.opened`，通知双方连接数据端口（18444）。
2. **数据接入与配对（接入屏障）**：
   - 双端 Agent 异步建立到 Node 数据端口（18444）的 TCP 连接。
   - Node 在数据 socket 发送连接编号，双端经控制 mTLS 发送角色、uuid、ticket 和编号；Node 校验归属并授权绑定。
   - 同一个 SessionTransfer 在传输执行域完成两端授权绑定及准备，配置计费与限速；控制面等待 Prepared，提交激活并等待 Activated，随后才发送 Ready。
3. **数据桥接与半关闭（传输阶段）**：
   - 控制面回送 `relay.ready`，通知客户端开始发送业务数据。
   - NodeSession 在 Ready 提交后通过同一个 SessionTransfer 启动字节复制；TLS 业务由两端 Agent 完成握手与服务确认后使用 TCP↔TLS 复制。
   - **双向半关闭（FIN/EOF）**：当客户端关闭写端（发送 FIN）时，Node 端读取到 EOF，向服务端对向 Socket 发送 `shutdown(SHUT_WR)`。服务端仍可继续反向发送剩余响应数据，直至服务端也发送 EOF。双向均关闭后，Node 清理该会话资源。TLS 业务 FIN 只由 Agent 加解密；两端业务结束并交换 close_notify 后才向 Node 发送 TCP EOF。收尾受固定 `channel.disconnect_timeout_ms` 限制，多跳 Finished 等待同样有界。

---

### 7.2 多节点中继业务时序 (Multi-Node Relay)

跨越多个中继节点（如 `Agent-A -> Node-1 (Ingress) -> Node-2 (Relay) -> Node-3 (Egress) -> Agent-B`）的业务中继流程：

```mermaid
sequenceDiagram
    participant C as Consumer Agent
    participant Ingress as Ingress Node
    participant M as Master
    participant Relay as Relay Node
    participant Egress as Egress Node
    participant P as Producer Agent
    participant Target as Target
    C->>Ingress: relay.open（path, service, protocol, request_id）
    Ingress->>M: flow.open（远程请求携带 flow_id、path 与 transport）
    par Master 协调路径安装
        M->>Ingress: flow.prepare
        M->>Relay: flow.prepare
        M->>Egress: flow.prepare
        Ingress->>M: flow.prepared
        Relay->>M: flow.prepared
        Egress->>M: flow.prepared
    end
    M->>Ingress: flow.commit
    M->>Relay: flow.commit
    M->>Egress: flow.commit
    Ingress->>M: flow.committed
    Relay->>M: flow.committed
    Egress->>M: flow.committed
    M-->>Ingress: flow.opened（open_flow 成功）
    Ingress->>Egress: relay.peer.open（集群单播：epoch, flow_id, service）
    Ingress->>Ingress: install_remote_pair（分配 Ingress uuid/ticket）
    Ingress->>C: relay.opened（request_id, data_port, uuid, ticket）
    Egress->>Egress: install_remote_pair（分配 Egress uuid/ticket）
    Egress->>P: relay.offer（data_port, uuid, ticket）
    opt TCP 业务
        P->>Target: 连接真实服务
    end
    C->>Ingress: 数据 TCP 读取编号，控制 mTLS relay.attach
    Ingress->>Ingress: bind_stream_flow（首端挂接 FlowStream）
    P->>Egress: 数据 TCP 读取编号，控制 mTLS relay.attach
    Egress->>Egress: bind_stream_flow（尾端挂接 FlowStream）
    Egress->>Ingress: relay.peer.attached（集群单播）
    Ingress->>Ingress: activate() 激活本地端点
    Ingress->>Egress: relay.peer.ready（集群单播）
    Ingress->>C: relay.ready
    Note over C,Egress: 不同连接的接收顺序没有保证
    Egress->>Egress: activate() 激活本地端点
    Egress->>P: relay.ready
    opt TLS 业务
        C->>P: 经 Flow 进行双向 X.509 握手与加密服务名请求
        P->>Target: 认证和服务核对成功后连接目标
        P-->>C: 加密成功确认
    end
    C->>Ingress: 业务数据流
    Ingress->>Relay: 经 NodeLink：二进制 Data / Fin + FairQueue 调度
    Relay->>Egress: 逐跳信用流控中继
    Egress->>P: 业务数据流
    P->>Target: 业务数据流
    Target-->>C: 反向业务数据沿原路回传
    Egress-->>Relay: 消费后反向发送 Credit 帧返还信用
    Relay-->>Ingress: 逐跳返还发送信用
    Note over C,P: TLS 业务双向排空及 close_notify 完成后，才发送载体 EOF
    C->>Ingress: 载体写半关闭（EOF）
    Ingress->>Egress: 跨节点传递 Flow Fin 帧
    Egress->>P: 对向写半关闭
    P->>Target: shutdown send
    Target-->>C: 剩余响应回传完毕并发送 Fin
    Ingress->>M: 业务结束，peer Finished 协调及数据任务排空后 flow.close.request
    par Master 向路径节点逐一提交释放
        M->>Ingress: flow.close
        M->>Relay: flow.close
        M->>Egress: flow.close
        Ingress->>M: flow.closed
        Relay->>M: flow.closed
        Egress->>M: flow.closed
    end
```

#### 流程关键阶段说明

1. **路由计算与请求发起**：
   - Consumer Agent 本地执行多源分层搜索，决定当前业务的最优路径为 `[Node-1, Node-2, Node-3]`。
   - 向 Ingress Node-1 发起 `relay.open`，附带完整路径。
2. **Master 两阶段 Flow 安装事务**：
   - Ingress Node-1 向 Master 申请开启全路径 Flow。
   - Master 下发 `flow.prepare` 并通过位图等待路径上 3 个节点全部就绪；随后下发 `flow.commit` 激活所有节点的物理转发路由。
3. **首末节点握手（Cluster Unicast）**：
   - Node-1 通过 Master 提供的集群单播能力向 Node-3 发送 `relay.peer.open`。
   - Node-3 向 Producer Agent 发送 `relay.offer`，等待它连接数据端口并通过控制通道提交 `relay.attach`。
   - Node-3 将 Producer Socket 挂载到 Flow 的尾部端点（`bind_stream_flow`），向 Node-1 回复单播 `relay.peer.attached`。
4. **入口激活与全双工数据流转**：
   - Node-1 返回 `relay.opened` 后，Consumer 即可完成本端接入；本端准备与尾端 `relay.peer.attached` 可并行推进，不等待尾端才通知 Consumer。
   - Node-1 同时满足本端 Prepared 与尾端准备条件后激活首端 `FlowStream`，向 Node-3 发送 `relay.peer.ready`，向 Consumer 发送 `relay.ready`；Node-3 再激活尾端并通知 Producer。
   - TCP 直接复制，TLS 先由两端 Agent 完成 X.509 握手、服务核对和目标连接。数据进入 `FlowStream`，使用定长二进制帧头，通过逐跳信用流控（`Credit`）和 `FairQueue` 在跨节点物理 `NodeLink` 上传输。
5. **双向半关闭与事务销毁**：
   - 业务完成时，载体 EOF 转化为 `LnkFrType::Fin` 二进制帧沿路径流动；TLS 的业务 FIN 和 close_notify 仅由 Agent 处理。双向数据刷写、peer Finished 协调及数据任务排空后，Ingress 通过 `flow.close.request` 请求 Master 释放路径；Master 向各路径节点提交 `flow.close` 并收集确认。

---

### 7.3 异常场景与故障收敛机制

| 异常故障场景 | 检测与触发机制 | 自动化收敛与自愈行为 |
|---|---|---|
| **Agent 异常离线** | 控制通道关闭或心跳超时 | 注销服务并取消关联业务，按既有 peer、Flow 和数据任务的顺序排空。 |
| **中继节点崩溃/离线** | Master 检测到 Slave 集群控制连接断开。 | 1. Master 将该节点从活跃列表中剔除，**递增成员版本 `version`**；<br>2. Master 向全网存活节点广播 `topology.members`；<br>3. 各节点收到新拓扑后，**立即作废所有包含离线节点或基于旧授权构建的 Flow**，数据通道丢弃旧帧并清理；<br>4. Agent 在后续拓扑查询中发现成员移除，清空路径缓存，为新会话重新选路。 |
| **慢客户端导致流控窗口耗尽** | 接收端暂停返还信用，发送端剩余信用不足以容纳队首 DATA。 | 发送端按信用与有界队列施加背压，等待对端消费后继续；建立期限只用于建立阶段，运行中的连接错误、显式取消或控制恢复失败沿原清理链路释放 Flow。 |
| **网络分区导致 Master 失联** | Slave 节点的 `ClusterMgr::slave_loop()` 连续超时。 | Slave 节点停止接纳新的多节点 `relay.open` 请求（降级为仅支持单节点本地 Relay）；ClusterMgr 启动固定 5 秒间隔自动重连；一旦重连成功并同步新成员列表，自动恢复全功能。 |

## 8. 运行时生命周期与资源模型

### 8.1 结构化并发与优雅停机

RelayWeave 严格遵守结构化并发（Structured Concurrency）原则。任何协程链都由生存期更长的宿主对象明确拥有；当服务停止时，遵循严格的依赖逆序停机策略，等待所有存活协程与异步 I/O 优雅排空（Drain），杜绝内存悬空与资源泄漏。

#### 8.1.1 RelayNode 优雅停机流程

主线程收到 `SIGINT` 或 `SIGTERM` 后调用 `node.stop()`。此时四个执行域都在运行。

```mermaid
flowchart TD
    Signal["SIGINT / SIGTERM"] --> Control["停止控制准入与 Registry"]
    Control --> Relays["取消并等待 NodeSession 排空"]
    Relays --> Links["等待 NodeLinkMgr / FlowProtocol 停止"]
    Links --> Cluster["停止拓扑报告与探测，取消集群 I/O"]
    Cluster --> TCP["停止 StreamPipeline，关闭未绑定连接"]
    TCP --> UDP["停止 DatagramMgr"]
    UDP --> DataJoin["释放三个数据域的 work guard，等待数据线程退出"]
    DataJoin --> ControlJoin["释放 control_work，等待控制线程处理完剩余任务并退出"]
    ControlJoin --> Destroy["销毁 RelayNode"]
```

1. **停止准入并取消会话**。节点关闭控制监听器，通过注册表请求断开控制连接，取消活跃的 `NodeSession`，并通过 `relays_done_` 等待转发会话退出。
2. **关闭节点链路和集群连接**。`NodeLinkMgr` 等待 `FlowProtocol` 的数据任务结束。节点同步调用 `Topology::stop()` 和 `ClusterMgr::stop()`。Master 关闭监听器和出站队列，Slave 取消连接与重试。集群循环、拓扑报告、探测、控制会话和链路事件接收协程可在 `stop_control()` 返回后继续在 `control_io` 上收尾。
3. **关闭 Agent 数据入口**。节点在 TCP 线程停止 `StreamPipeline` 并关闭未绑定的连接，再在 UDP 线程停止 `DatagramMgr`。TCP 线程退出前会处理完连接取消后的清理工作。
4. **执行域退出**。主线程在 `node.stop()` 返回后释放 `tcp_work`、`udp_work`、`data_work`，等待三个数据线程退出。此期间 `control_work` 保持 `control_io` 运行，接收数据线程最后投递的任务。主线程最后释放 `control_work`，等待控制线程自然退出，再销毁 `RelayNode`。

`ClusterMgr::stop()` 返回 `stop_ok_`，保留已发生的运行故障和同步关闭错误。停机返回后发生的循环异常由完成处理器记录。Master 先清除 `running_`，再同步调用 `ClusterRoom::stop()`。远端会话停止转发消息并断开连接，成员离开时不再触发广播。房间随 `ClusterMgr` 存活。读协程结束时由完成回调调用 `leave()` 移除参与者。独立的 TLS 通道仍可在 `control_io` 上完成关闭握手。

#### 8.1.2 RelayAgent 停机顺序与任务排空

`main` 在启动前为两个执行域各创建一个工作守卫。只提供服务的 Agent 没有本地监听器，传输线程也要保持运行，以便接收主控转发的服务请求。从未调用 `start()` 时，`stop()` 直接标记已停止，无需工作线程。一旦尝试启动，即使只成功绑定了部分监听器，也会保持两个工作线程运行并执行以下流程。

1. 主线程调用 `RelayAgent::stop()`。控制线程停止服务发现、注册和重连，取消正在进行的解析和连接，关闭路由探测。传输线程执行 `Forwarder::stop()`，关闭监听器、取消空闲定时器和现有会话。
2. 控制线程调用 `AgentRouting::stop()`，取消 DNS 解析和 ICMP 周期定时器。两个执行域处理完停止请求后，`RelayAgent::stop()` 返回。探测、发现、控制连接和转发协程在各自的执行域中自行退出。
3. 主线程释放 `transfer_io` 的工作守卫，等待传输线程退出。此时 `control_io` 仍处理会话收尾期间提交的控制消息。
4. 主线程释放 `control_io` 的工作守卫，等待控制线程退出，再销毁 `RelayAgent` 和它持有的模块。

运行期间若探测地址变化，`ProbeSet::refresh()` 需要立即替换旧探测器。它会先等待 `ICMP::close()` 完成，再读取历史记录并销毁旧实例。

---

### 8.2 资源消耗模型与并发容量推导

#### 8.2.1 协程数量模型 (Coroutine Budget)

容量估算按任务职责分组。表中统计的是并行工作的循环，外层会话、跨域调用、组合操作及挂起的子协程还会占用额外协程帧。

| 对象 | 执行域 | 主要并行任务 |
|---|---|---|
| 控制连接 | `control_io` | 每条 `TLSChannel` 并行读、写、保活，关闭握手由通道自身的 `run()` 完成。 |
| 单节点 TCP/TLS | `transfer_tcp_io` | 每个配对由 `relay_tcp` 驱动两个方向的复制。1,000 个活跃配对对应 2,000 条复制循环。 |
| 多节点 TCP/TLS | 传输域与 `cluster_data_io` | 每个首末端点各有 socket 与 FlowStream 之间的两条复制循环，绑定后的协议端口另有收、发循环。中间节点按共享 NodeLink 收发。 |
| Node 上的 UDP | `transfer_udp_io` | 一个共享接收循环处理所有 Agent 入包。单节点配对等待结束事件，多节点端点另循环读取 FlowDatagram 并回送 Agent。 |
| Proxy | 代理执行器 | 每个监听器一个接收循环。TCP 隧道双向复制，普通 HTTP 按请求体选择单向或并行转发，每个 UDP 关联有五条并行任务链。 |

Node 的业务还要计入 `NodeSession` 控制流程和每会话一个 `SessionTransfer` 数据任务。容量评估应区分建立、活跃和关闭中的会话，并按协议统计读取缓冲、暂存载荷、信用窗口与池保留容量。

#### 8.2.2 内存消耗与分配口径 (Memory Layout & Sizeof)

2026-12-23 在 Linux AArch64、GCC 14.2.0、C++20、Asio 1.38.2 的构建中核对了以下 `sizeof`。2026-12-24 在相同环境复测了 `SingleSession`、`MultiSession`、`SessionTransfer`、`Forwarder` 和 `AgentSession`。数值仅含对象本身，动态分配需另计。

| 对象/数据结构名称 | 对象尺寸 (sizeof) | 内存归属与生命周期 | 计费与分配口径 |
|---|---|---|---|
| **`LnkFrame`** | **80 字节** | 栈/发送队列节点 | 静态断言约束 `sizeof(LnkFrame) <= 128`。本地占额与线上 DATA 信用按同一载荷长度计费。 |
| **`SingleSession` / `MultiSession`** | **1240 / 1376 字节** | `control_io` | 已含基类和 `SessionTransfer` 值成员。构造时初始化通道，启动时分配数据协程帧。 |
| **`SessionTransfer`** | **848 字节** | 控制域与对应数据域 | 已计入上行会话大小。队列存储与协程帧另计，数据协程按值接收 96 字节的 `RelayTransport::Setup`。 |
| **`Forwarder` / `AgentSession`** | **496 / 1088 字节** | `transfer_io` | 配置由 Agent 持有。索引、会话共享控制块和协程帧另计。 |
| **`ProxySession`** | **1496 字节** | Proxy 执行器 | 已含 `optional<Socks5UdpAssociation>` 的内联存储。关联本身为 1032 字节，不能再次累加。 |
| **`FlowState`** | **584 字节** | `cluster_data_io` | 包含流状态、双向流控计数器、等待队列。由 `FlowProtocol::flows_` 持有。 |
| **`NodeLink`** | **832 字节** | `cluster_data_io` | 包含物理 Socket、FairQueue 发送队列、信用合并表等。每对节点按 transport 复用一条，常驻内存。 |
| **`PooledBuffer`** | **32 字节** | 跨域移动持有 | 包含 `unique_ptr` 及携带分配长度和共享资源的 `Deleter`。底层内存块来自 PMR 池。 |
| **`NodeLink::writes`（FairQueue）** | **88 字节** | `NodeLink` 成员 | 内部维护 `std::list` 头结点与成员 `unordered_set`（复用桶容量）。 |

评估进程 RSS 时还需计入用户态收发缓冲、队列积压、协程帧、TLS 状态和 PMR 保留容量。内核 socket 缓冲另计入主机内存预算。

#### 8.2.3 性能复核与基准测试数据总结

以下保留历史 Release 构建（`-O3 -DNDEBUG`）的测试记录。本次未按历史 Release 条件复测。新版业务基准的覆盖范围见附录 E.1。
1. **FairQueue 容器选型复核**：
   - 相比基础版本，经节点布局优化和插入缓存改进后，FairQueue 在 10/100/400 标签、深度 1~64 混合场景下的综合开销降低约 **18.4%**。
   - 引入成员 `unordered_set` 桶复用后，入队耗时再降低 **16.1%**，混合增删收发耗时再降低 **22.5%**，单次入队平均仅需 **3.2 微秒**。
2. **PMR 标准载荷池长测验证**：
   - 历史长测观察到进程 RSS 平稳。锁竞争、内存碎片和池保留量需要各自的测量数据，单凭 RSS 无法判断。


## 9. 配置参考与可观测性

Node、Agent、Dashboard 的证书路径在 JSON 中显式填写。相对路径基于配置文件所在目录解析，也支持绝对路径。Node 和 Agent 示例使用 `certs/`，Dashboard 使用 `dashboard-certs/`。Agent 和 Dashboard 分别安装对应角色和设备的独立 ZIP。

### 9.1 RelayNode 完整配置字典与示例

Node、Agent 和 Proxy 的 JSON 配置均拒绝未知字段。显式配置的端口范围为 1～65535，超时及间隔为 1～3,600,000 毫秒。证书相对路径以配置文件目录为基准。安装模板见 [Node](../node/node.example.json)、[Agent](../agent/agent.example.json) 和 [Proxy](../proxy/proxy.example.json)。

Node 与 Agent 共用可选的 `channel` 配置。握手、断开和心跳间隔默认各 5 秒，心跳超时默认 30 秒，间隔必须小于超时。收发队列各自的 `max_queued_messages` 默认 100，范围 1～10000。下例显式将心跳超时设为 20 秒。

```json
{
  "bandwidth_mbps": 100,
  "certificate": {
    "revoked_file": "revoked.json",
    "ca_file": "certs/client-ca.pem",
    "server_ca_file": "certs/server-ca.pem",
    "certificate_chain": "certs/server.pem",
    "private_key": "certs/server.key"
  },
  "channel": {
    "handshake_timeout_ms": 5000,
    "disconnect_timeout_ms": 5000,
    "heartbeat_interval_ms": 5000,
    "heartbeat_timeout_ms": 20000,
    "max_queued_messages": 100
  },
  "network_ports": [
    {"label": "default", "address": "203.0.113.10"},
    {"label": "vpc-a", "address": "192.168.1.10"},
    {"label": "lo:host-a", "address": "127.0.0.1"}
  ],
  "cluster": {
    "role": "master",
    "node_id": "master-1",
    "address": "0.0.0.0",
    "control_port": 18447,
    "tcp_port": 18448,
    "udp_port": 18448
  },
  "control": {
    "address": "0.0.0.0",
    "port": 18443,
    "max_connections": 512,
    "max_services": 256,
    "max_services_per_session": 64
  },
  "tcp": {
    "address": "0.0.0.0",
    "port": 18444,
    "max_setup_connections": 512,
    "max_relays": 128,
    "setup_timeout_ms": 10000,
    "rx_bytes_per_second": 2000000,
    "rx_max_burst_bytes": 262144,
    "tx_bytes_per_second": 2000000,
    "tx_max_burst_bytes": 262144
  },
  "udp": {
    "address": "0.0.0.0",
    "port": 18445,
    "max_relays": 128,
    "setup_timeout_ms": 10000,
    "rx_bytes_per_second": 2000000,
    "rx_max_burst_bytes": 262144,
    "tx_bytes_per_second": 2000000,
    "tx_max_burst_bytes": 262144
  },
  "log": {
    "debug_enable": false
  }
}
```

#### 核心配置字段详解

| 配置段落 / 字段 | 类型 | 默认值 / 约束 | 说明 |
|---|---|---|---|
| **`certificate.ca_file`** | 路径 | 必填 | Client CA 根证书路径。用于在控制端口（18443）校验接入 Agent 的客户端证书。 |
| **`certificate.server_ca_file`** | 路径 | 必填 | Server CA 根证书路径。用于在集群控制端口（18447）上校验对端 Node 的身份。 |
| **`certificate.revoked_file`** | 路径 | 必填 | 设备吊销清单。 |
| **`certificate.certificate_chain`** | 路径 | 必填 | 本节点的 TLS 证书链文件。 |
| **`certificate.private_key`** | 路径 | 必填 | 本节点的 TLS 私钥文件。部署权限见[证书制作与部署](证书制作与部署.md)。 |
| **`cluster.role`** | 字符串 | `"master"` 或 `"slave"` | 集群角色。`master` 负责路径安装协调；`slave` 需配置连接 Master。 |
| **`cluster.node_id`** | 字符串 | 必填 | 全网唯一的节点标识字符串（<=256 字节，非保留名 all）。 |
| **`network_ports`** | 数组 | 必填，1～4 项 | 每项为唯一 `label` 与 `address`；必须包含 `default`，详细规则见 1.4。 |
| **`bandwidth_mbps`** | 正整数 | 必填 | 节点可用带宽比例的计算基准。 |
| **`cluster.address`、`control_port`** | 字符串、端口 | 必填 | Master 的集群监听地址与端口，Slave 用它们连接 Master。 |
| **`cluster.tcp_port`、`udp_port`** | 端口 | 必填 | NodeLink 端口，监听地址分别复用 `tcp.address`、`udp.address`。 |
| **`control`、`tcp`、`udp` 下的 `address`、`port`** | 字符串、端口 | 必填 | 分别配置 Agent 控制、流式业务、数据报业务入口。 |
| **`control.max_connections`、`tcp.max_setup_connections`** | 整数 | 省略时各 1024，显式值 1～1000 | 前者限制 Agent 控制连接，Master 还按相同数值单独限制集群连接。后者限制未绑定的业务 TCP 连接。 |
| **`control.dashboard_admin_id`** | 设备 ID | 默认关闭 | 仅 Master 可配置，指定本机管理看板证书 ID。 |
| **`control.max_services`、`max_services_per_session`** | 整数 | 默认 256、16，均为 1～256 | 单连接上限不能超过本机上限。 |
| **`tcp.max_relays`、`udp.max_relays`** | 整数 | 必填，1～10000 | TCP 与 TLS 共用流式额度，UDP 与 DTLS 共用数据报额度。首末节点的多跳会话总数还受 `control.max_connections` 限制。每个节点的 `FlowProtocol` 最多管理 1000 条 Flow。 |
| **`tcp.setup_timeout_ms`、`udp.setup_timeout_ms`** | 整数 | 默认 10000 | 对应业务的建立期限。TCP 还用该时长限制未绑定连接。 |
| **`rx_bytes_per_second`、`tx_bytes_per_second`** | 非负整数 | 默认 0 | 各业务入口分别设置限速，零表示不限速。 |
| **`rx_max_burst_bytes`、`tx_max_burst_bytes`** | 非负整数 | 默认 0 | UDP 某方向启用限速时，该方向必须显式配置正数突发容量。 |

流式限速先通过同步的 `TokenBucket::reserve` 扣款并计算等待截止时间；不限速、空载荷或余额充足时返回空，仅返回截止时间时才进入 `wait_until` 协程等待。一次载荷只进行一次额度计算，定时器在首次等待时创建并复用。UDP 使用同步的 `try_consume`，额度不足时丢包，不预留债务或等待。每个令牌桶在同一执行器上访问，最多一个等待在途。

---

#### 9.1.1 Node IPv4 临时黑名单

Agent 控制、Agent TCP 数据、集群控制和 NodeLink TCP 四个监听入口在创建时使用 IPv4 地址，各自直接持有
`protocol/PeerBlacklist`。入口之间及 Node 之间不共享封禁；键为实际 socket 来源的 IPv4 地址，忽略源端口。
每个实例仅在所属的单线程执行域访问，无锁、无独立协程；UDP 维持现有校验与丢弃策略。
黑名单默认启用，参数固定，不增加 JSON 配置；只保存在内存中，重启清空。
`127.0.0.0/8` 回环网段统一豁免：不记录失败、不占用黑名单容量、不封禁或续封；连接仍须通过原有认证和授权。

每轮一分钟，以实例共同的 `steady_clock` 基准划分。在同一轮内累计五次未完成认证或授权的连接后，封禁剩余轮数设为
30；每个来自已封禁地址的 TCP 新连接被拒绝时增加一轮，剩余轮数最高为 720。每次访问先检查是否跨轮，
跨轮时统一扫描：清除未封禁 IP 的失败计数，从已封禁 IP 的剩余轮数中扣除经过的轮数，归零则删除。
每个 IP 只保存计数器，不保存单独的时间戳、失败时间线或定时器；空闲期间无维护任务，下次访问统一补齐。
跨分钟边界的失败不合并；首次封禁实际约 29–30 分钟，720 轮表示约 12 小时的剩余时长上限，持续访问可持续续封。
成功接入不清除本轮失败；封禁前已接受的连接后续失败不续封，也不重复触发封禁日志。

判据统一为连接退出时是否已经完成认证或授权，不再区分协议错误、证书错误、EOF/RST 或超时。
Agent 和集群控制入口以 TLS 握手完成为认证成功；NodeLink TCP 以 attach 凭据校验通过为授权成功。
Agent 数据入口保留原来的 `wait_read`，等待对端活动或授权取消；退出时仍在未绑定表内就累计一次。
正常授权取消等待、移交 socket 并删除未绑定记录，因此不会被计数，无需读或 peek 业务字节。
每个连接最多记一次，服务停机清理、容量拒绝以及认证或授权成功后的业务异常不累计。

accept 直接返回来源端点，无需再查询 socket 地址；成功后只查询一次黑名单，命中即关闭 socket，不进行 TLS
握手、不生成数据连接编号或创建会话；
不主动关闭已有连接。TCP 连接建立仍由内核处理。每个入口最多保留 16384 个地址，表满时保留已有封禁，暂停新增
地址记录，并且每轮最多打印一次容量错误。新封禁打印一条 INF，含入口、IP、失败次数、轮数和最后违规原因，
续封及拒绝不逐次打印。

四个入口将新封禁和每轮首次容量不足分别记为 `blacklist.ban` 和 `blacklist.full`。两个控制入口直接写入日志。
Agent 数据和 NodeLink TCP 入口通过 `NodeJournal::post_blacklist` 将事件投递给 `control_io`，不占用 Link/Flow
通知队列。投递任务复制事件参数并借用节点日志。节点持有者按 8.1.1 节的顺序等待数据线程和控制线程退出，保证日志在任务执行期间始终有效。

### 9.2 RelayAgent 完整配置字典与示例

RelayAgent 负责声明导出的服务（`services`）或本地监听端口映射（`forwards`）；`network_label` 控制探测与数据接入选址：

```json
{
  "network_label": "default",
  "server": {
    "host": "203.0.113.10",
    "port": 18443,
    "connect_timeout_ms": 5000
  },
  "certificate": {
    "revoked_file": "agent-revoked.json",
    "business_ca_file": "certs/client-ca.pem",
    "ca_file": "certs/server-ca.pem",
    "certificate_chain": "certs/client.pem",
    "private_key": "certs/client.key",
    "server_name": ""
  },
  "channel": {
    "handshake_timeout_ms": 5000,
    "disconnect_timeout_ms": 5000,
    "heartbeat_interval_ms": 5000,
    "heartbeat_timeout_ms": 20000,
    "max_queued_messages": 100
  },
  "reconnect": {
    "initial_delay_ms": 500,
    "max_delay_ms": 10000
  },
  "relay": {
    "open_timeout_ms": 10000,
    "udp_idle_timeout_ms": 60000
  },
  "routing": {
    "max_nodes": 4
  },
  "services": [
    {
      "name": "prod-ssh",
      "protocol": "tcp",
      "target_host": "127.0.0.1",
      "target_port": 22
    },
    {
      "name": "internal-dns",
      "protocol": "udp",
      "target_host": "127.0.0.1",
      "target_port": 53
    }
  ],
  "forwards": [
    {
      "service": "prod-ssh",
      "protocol": "tcp",
      "listen_address": "127.0.0.1",
      "listen_port": 10022,
      "path": []
    },
    {
      "service": "internal-dns",
      "protocol": "udp",
      "listen_address": "127.0.0.1",
      "listen_port": 10053
    }
  ],
  "log": {
    "debug_enable": false
  }
}
```

#### 核心配置字段详解

| 配置段落 / 字段 | 类型 | 说明 |
|---|---|---|
| **`network_label`** | 字符串 | Node 地址选择标签，缺省 `default`，非空、精确匹配。 |
| **`server.host` / `port`** | 字符串/整数 | 均必填。主控 Node 的连接地址和端口，示例端口为 18443。 |
| **`certificate`** | 对象 | 必填 `ca_file`、`business_ca_file`、`certificate_chain`、`private_key`。`services` 非空时必填 `revoked_file`，纯 Consumer 可省略，省略时自动使用 `<配置文件名>.revoked.json` 缓存。可选的 `server_name` 控制 SNI，见 §6.2.1。 |
| **`reconnect.initial_delay_ms`、`max_delay_ms`** | 正整数 | 默认 500、10000。初始重连延迟不能超过最大延迟。 |
| **`relay.open_timeout_ms`** | 正整数，默认 10000 | 单个业务会话从创建到业务 Ready 的总建立预算，各阶段不续期。 |
| **`server.connect_timeout_ms`** | 正整数，默认 5000 | DNS/TCP 连接操作上限；业务连接同时受剩余总建立预算限制。 |
| **`channel.handshake_timeout_ms`** | 正整数，默认 5000 | 实际 TLS/DTLS 握手上限；业务 TLS/DTLS 同时受剩余总建立预算限制。 |
| **`channel.disconnect_timeout_ms`** | 正整数，默认 5000 | 控制通道的 TLS 关闭握手时限。TLS 业务双向结束后，关闭握手与载体 EOF 校验共用这一时限。 |
| **`relay.udp_idle_timeout_ms`** | 正整数，默认 60000 | Consumer UDP 关联双向业务空闲期限；回收通过既有取消链路释放 Node/Producer 资源。 |
| **`routing.max_nodes`** | 整数 1～8 (默认 4) | 单条路径允许的最大 Node 数，含入口和目的节点。 |
| **`services`** | 数组 (Producer 配置) | 最多 256 项，服务名唯一。每项必填 `name`、`target_host`、`target_port` 和 `protocol`。 |
| **`forwards`** | 数组 (Consumer 配置) | 每项必填 `service`、`listen_address`、`listen_port` 和 `protocol`。TCP 与 TLS 共用监听地址和端口的去重范围，UDP 与 DTLS 共用另一组。 |
| **`services[].allowed_peer_ids`** | 设备 ID 数组 | 仅适用于 TLS / DTLS。省略时仅允许完整 `agent`，空数组全部拒绝，非空时仅允许列出的 `consumer` 或 `agent`。 |
| **`forwards[].peer_id`** | 字符串 | TLS 和 DTLS 必填 Producer 设备 ID，明文协议禁用。 |
| **`forwards[].path`** | Node ID 数组 (默认 `[]`) | 可选完整优先路径，含入口与服务目的 Node；拓扑和探测判定可用时优先采用，否则自动选路。详见 §4.3.4。 |

---

### 9.3 运行指标、拓扑可观测性与日志规范

#### 9.3.1 核心度量指标 (NodeMetrics)

`NodeMetrics` 每秒在控制、TCP 和 UDP 执行域分别测量排队延迟。控制探针使用同一时间戳遍历一次服务表，更新收发速率的指数移动平均值，同时累加本轮更新后的接收速率。

每隔至少 5 秒，Node 将本轮服务接收速率与该时段转发字节数除以实际秒数得到的转发速率相加，按配置的 `bandwidth_mbps` 计算可用比例并限制在 `[0, 1]`。拓扑报告携带这一比例和三个执行域的排队延迟。Dashboard 通过 `server.cluster` 查询状态，接入 Node 先回复本机，再通过 `server.status.query` 查询其他成员。客户端逐节点收到 `server.status.reported`，其中包含运行时间、服务流量和中继会话。

每个 `RelayNode` 直接持有唯一的 `NodeJournal`，其他模块通过引用访问。日志禁止拷贝和移动，内置环形缓冲区在控制域保留最近 256 条事件。省略 `journal_after` 时不返回日志，传入空对象时返回当前保留窗口。后续按节点 ID 提交 `{instance, seq}` 游标，同一实例只返回游标之后仍保留的事件，实例变化时重新返回整个窗口。`dropped` 表示该实例累计覆盖的事件数。字段示例见 [Dashboard 事件日志](../dashboard/README.md#node-event-journal)。

#### 9.3.2 项目日志规范

系统遵循统一结构化日志规范，以便于在生产环境中实现日志集中收集、分析与全链路排障：
- **`[INF]`（关键进展）**：仅记录监听启动、控制连接建立/断开、服务注册/发现、中继业务建立/关闭等里程碑事件。
- **`[DEB]`（诊断细节）**：记录 TLS 握手协商参数、所选路径和成本、关闭细化原因等。
- **`[ERR]`（真实故障）**：记录 I/O 异常、鉴权失败、超时断开，必须携带具体阶段、端点与原始错误描述。
- **标准关系符号**：
  - `[+]`：连接或会话已建立
  - `[x]`：连接或会话已断开
  - `->`：流向或路径指向
  - `<->`：全双工双向连接
- **日志输出标准样例**：
  ```text
  [DEB] handle_tls_handshake(142): TLS handshake complete role=client peer=203.0.113.10:18443 version=TLSv1.3 cipher=TLS_AES_256_GCM_SHA384
  [INF] run_control_session(89): Control [+] node=master-1 peer=203.0.113.10:18443
  [DEB] select_path(376): Route service=prod-ssh/tcp destination=node-3 cost=42.15 agent -> node-1 -> node-3
  [INF] start_relay(312): Relay [+] tcp consumer service=prod-ssh uuid=1048576
  [INF] bridge_done(450): Relay [x] tcp consumer service=prod-ssh uuid=1048576 reason=I/O ended
  [ERR] fail_flow(512): Relay open failed tcp service=prod-ssh request_id=42 uuid=0 reason=service unavailable
  ```


## 附录 A. 控制协议全量报文规范 (Wire Protocol Specification)

Node 地址元数据统一为 `network_ports: [{label, address}, ...]`，遵守 1.4 的数量、校验与选址规则。
`cluster.join`、`topology.members` 成员、`topology.snapshot` 节点、`server.identified`、`service.located`、
`relay.opened` 与 `relay.offer` 使用该字段，后两者仍分别携带原有数据端口、票据及会话标识。
不再发送单地址 `address`、`data_address` 或旧标签字段。


本附录列出全部控制命令及常用报文的字段。示例用 JSON 显示对象结构，线上使用 CBOR 编码，帧格式见 §3.5.1。`command` 只允许 ASCII 字母、数字和点，长度为 1～32 字节。`params` 出现时必须为对象。

### A.1 命令字全集对照表

控制命令字在 C++ 内部采用 32 位整型枚举 `CtrlCommand` 表达（布局为 `[group:8][subgroup:8][command:16]`），在网络传输层使用字符串 `command` 字段承载。

| 十六进制数值 | 枚举标识符 (`CtrlCommand`) | 传输层字符串名称 (`command`) | 作用域与核心功能 |
|---|---|---|---|
| `0x09000000` | `Heartbeat` | — | 心跳组分类基准，不作为独立命令传输 |
| `0x09000001` | `Ping` | `"ping"` | TLSChannel 双向心跳探测帧 |
| `0x09000002` | `Pong` | `"pong"` | TLSChannel 心跳应答帧 |
| `0x01000000` | `Relay` | — | 业务中继组分类基准，不作为独立命令传输 |
| `0x01000001` | `RelayAttach` | `"relay.attach"` | 流式控制授权绑定 / UDP 数据接入 |
| `0x01000002` | `RelayOpen` | `"relay.open"` | Consumer Agent 向 Ingress Node 发起开通业务 |
| `0x01000003` | `RelayOpened` | `"relay.opened"` | Ingress Node 向 Consumer Agent 返回已开通 |
| `0x01000004` | `RelayOffer` | `"relay.offer"` | Egress Node 派发给 Producer Agent 的建连通知 |
| `0x01000005` | `RelayReady` | `"relay.ready"` | Node 向两端 Agent 发送的双向桥接就绪通知 |
| `0x01000006` | `RelayReject` | `"relay.reject"` | 会话拒绝报文 |
| `0x01000007` | `RelayCancel` | `"relay.cancel"` | 会话取消报文 |
| `0x01000008` | `RelayClosed` | `"relay.closed"` | 端点关闭通知 |
| `0x01000009` | `RelayError` | `"relay.error"` | Consumer 建立请求失败通知 |
| `0x0100000A` | `RelayDetach` | `"relay.detach"` | 按来源节点和 `agent_session_id` 清理关联会话 |
| `0x01010001` | `RelayPeerOpen` | `"relay.peer.open"` | Ingress Node 向 Egress Node 发起的集群单播首末协商 |
| `0x01010002` | `RelayPeerAttached` | `"relay.peer.attached"` | Egress 节点通知数据端口已接入 |
| `0x01010003` | `RelayPeerReady` | `"relay.peer.ready"` | Ingress 节点通知首端已准备并激活，允许尾端推进 |
| `0x01010004` | `RelayPeerFinished` | `"relay.peer.finished"` | 首末端数据刷写结束通知 |
| `0x01010005` | `RelayPeerClose` | `"relay.peer.close"` | 首末端强制关闭通知 |
| `0x02000001` | `LinkPrepare` | `"link.prepare"` | Master 指令：准备相邻 NodeLink |
| `0x02000002` | `LinkPrepared` | `"link.prepared"` | 节点回复：NodeLink 准备就绪 |
| `0x02000003` | `LinkConnect` | `"link.connect"` | Master 指令：发起物理 NodeLink 连接 |
| `0x02000004` | `LinkReady` | `"link.ready"` | 节点上报：物理 NodeLink 已连通 |
| `0x02000005` | `LinkError` | `"link.error"` | 物理 NodeLink 异常报错 |
| `0x02000006` | `LinkClose` | `"link.close"` | 关闭物理 NodeLink |
| `0x02000007` | `LinkClosed` | `"link.closed"` | 物理 NodeLink 已关闭 |
| `0x02000008` | `LinkAttach` | `"link.attach"` | NodeLink 数据连接关联请求 |
| `0x02000009` | `LinkAttached` | `"link.attached"` | NodeLink 数据连接关联确认 |
| `0x03000001` | `FlowPrepare` | `"flow.prepare"` | Master 事务阶段一：下发全路径 Flow 预留 |
| `0x03000002` | `FlowPrepared` | `"flow.prepared"` | 节点回复事务阶段一完成 |
| `0x03000003` | `FlowCommit` | `"flow.commit"` | Master 事务阶段二：向路径节点逐一提交激活 |
| `0x03000004` | `FlowCommitted` | `"flow.committed"` | 节点回复事务阶段二完成 |
| `0x03000005` | `FlowError` | `"flow.error"` | Flow 事务执行失败 |
| `0x03000006` | `FlowClose` | `"flow.close"` | Master 向路径节点提交 Flow 销毁 |
| `0x03000007` | `FlowClosed` | `"flow.closed"` | Flow 销毁确认 |
| `0x03000008` | `FlowOpen` | `"flow.open"` | 非 Master 入口请求 Master 建立路径 |
| `0x03000009` | `FlowOpened` | `"flow.opened"` | Master 返回远端建立结果 |
| `0x0300000A` | `FlowCloseRequest` | `"flow.close.request"` | 非 Master 入口请求 Master 释放路径 |
| `0x04000001` | `ClusterJoin` | `"cluster.join"` | Slave 向 Master 申请加入集群 |
| `0x04000002` | `ClusterJoined` | `"cluster.joined"` | Master 确认加入，Epoch 随后由 topology.members 下发 |
| `0x04000003` | `ClusterError` | `"cluster.error"` | 集群身份或版本异常 |
| `0x05000001` | `TopologyMembers` | `"topology.members"` | Master 全网广播存活节点成员列表 |
| `0x05000002` | `TopologyReport` | `"topology.report"` | 节点向 Master 上报链路探测度量 |
| `0x05000003` | `TopologyQuery` | `"topology.query"` | Agent/Dashboard 查询集群拓扑快照 |
| `0x05000004` | `TopologySnapshot`| `"topology.snapshot"` | Master 返回全局拓扑图与质量矩阵 |
| `0x06000001` | `ServerIdentify` | `"server.identify"` | 设备控制连接首条应用命令，参数为空对象 |
| `0x06000002` | `ServerIdentified` | `"server.identified"` | 返回节点信息，非 Dashboard 设备同时收到吊销清单 |
| `0x06000003` | `ServerLoad` | `"server.load"` | 节点负载查询 |
| `0x06000004` | `ServerLoaded` | `"server.loaded"` | 节点负载回复 |
| `0x06000005` | `ServerCluster` | `"server.cluster"` | 集群状态查询 |
| `0x06000006` | `ServerStatusQuery` | `"server.status.query"` | 集群状态查询转送 |
| `0x06000007` | `ServerStatusReport` | `"server.status.report"` | 集群状态上报 |
| `0x06000008` | `ServerStatusReported` | `"server.status.reported"` | 集群状态回复 |
| `0x06000009` | `ServerTraffic` | `"server.traffic"` | 流量统计查询 |
| `0x0600000A` | `ServerTrafficReported` | `"server.traffic.reported"` | 流量统计回复 |
| `0x07000001` | `ServiceRegister` | `"service.register"` | Producer Agent 向 Node 批量注册服务 |
| `0x07000002` | `ServiceResult` | `"service.result"` | 批量注册结果，包含全部失败项 |
| `0x07000004` | `ServiceLookup` | `"service.lookup"` | Consumer Agent 查询服务位置 |
| `0x07000005` | `ServiceLocated` | `"service.located"` | 返回服务所在的宿主 Node 信息 |
| `0x07000006` | `ServiceList` | `"service.list"` | 服务列表查询 |
| `0x07000007` | `ServiceListed` | `"service.listed"` | 服务列表回复 |
| `0x08000001` | `RevocationQuery` | `"revocation.query"` | Dashboard 向 Master 查询清单，携带非零 `request_id` |
| `0x08000002` | `RevocationUpdate` | `"revocation.update"` | 携带 `request_id`、当前 `version`、`action`（disable、enable、revoke、unrevoke）和 `value`（ID 或指纹）。仅 revoke 可附带 `device_id` |
| `0x08000003` | `RevocationSnapshot` | `"revocation.snapshot"` | 向下游推送完整 `policy` |
| `0x08000004` | `RevocationResult` | `"revocation.result"` | 回复 `request_id`、当前 `policy` 和可选 `error`。无管理权限的看板只收到请求号和错误，监控连接保留。 |

---

### A.2 各组控制消息详细 JSON 规范与参数定义

#### A.2.1 Relay 业务控制消息 (Agent <-> Node)

编号均为非零无符号整数。`request_id` 由 Consumer 分配，作用域是该 Agent 的控制连接。`uuid` 由接入 Node 分配，作用域是该 Node。`relay.opened` 同时携带这两个编号，按请求定位并安装端点。其他消息按下表使用唯一查找键。新旧协议不能混用，集群内 Node 和 Agent 需同步升级。

| 消息 | 查找键 | 处理规则 |
|---|---|---|
| `relay.open` | `request_id` | 携带服务和协议，多跳增加 `path` 与 `epoch`。禁止携带 UUID。 |
| `relay.opened` | `request_id` | 返回 Consumer 端点，服务和协议沿用原请求。 |
| `relay.offer` | `uuid` | 携带 Producer 端点、服务和协议。 |
| `relay.ready` | `uuid` | 包含 `node_id` 与 `uuid`。启用 UDP 分片时另带版本与两个方向的载荷上限。 |
| `relay.cancel` | `request_id` 或 `uuid` | Consumer 尚未取得端点时使用请求号，取得后使用 UUID。Producer 只使用 UUID。可附 `reason`。 |
| `relay.reject` | `uuid` | Producer 在 Ready 前拒绝接入，可附 `reason`。 |
| `relay.error` | `request_id` | 通知 Consumer 建立失败，携带 `reason`，可附 `stage`。服务不可用或协议不匹配时附 `service` 和 `protocol`，多跳另附 `destination` 用于校验缓存位置。 |
| `relay.closed` | `uuid` | 通知端点关闭，携带 `reason`，多跳附 `stage`。 |

同一 Agent 承担单跳两端角色时，已发出接入信息的建立失败会先收到 Consumer 的 `relay.error`，再收到 Producer 的 `relay.closed`。就绪时只需一次 `relay.ready`。已就绪的单跳 TCP/TLS 通过数据流结束，UDP 使用 `relay.closed`。

下例展示多跳请求与两端的接入信息，UDP 端点另含 `session_id`。

##### 1. `relay.open` (Consumer Agent -> Ingress Node)
```json
{
  "command": "relay.open",
  "params": {
    "node_id": "node-1",
    "service": "prod-ssh",
    "protocol": "tcp",
    "request_id": 1001,
    "epoch": 17,
    "path": ["node-1", "node-2", "node-3"]
  }
}
```

##### 2. `relay.opened` (Ingress Node -> Consumer Agent)
```json
{
  "command": "relay.opened",
  "params": {
    "node_id": "node-1",
    "request_id": 1001,
    "uuid": 1048576,
    "ticket": 9876543210,
    "epoch": 17,
    "flow_id": 39,
    "network_ports": [{"label": "default", "address": "203.0.113.10"}],
    "data_port": 18444
  }
}
```

##### 3. `relay.offer` (Egress Node -> Producer Agent)
```json
{
  "command": "relay.offer",
  "params": {
    "node_id": "node-3",
    "service": "prod-ssh",
    "protocol": "tcp",
    "uuid": 2048,
    "ticket": 1234567890,
    "epoch": 17,
    "flow_id": 39,
    "network_ports": [{"label": "default", "address": "203.0.113.30"}],
    "data_port": 18444
  }
}
```

##### 4. `relay.ready` (Node -> Agent)
```json
{
  "command": "relay.ready",
  "params": {
    "node_id": "node-1",
    "uuid": 1048576
  }
}
```

##### 5. UDP 分片扩展

例如，某多跳会话的两个方向均受 PMTU 为 1300 字节的 NodeLink 限制，接入段允许的载荷更大。此时双方各自收到包含本端 UUID 的就绪报文，Consumer 一侧如下。

```json
{
  "command": "relay.ready",
  "params": {
    "node_id": "node-1",
    "uuid": 1048576,
    "udp_fragment_version": 1,
    "udp_forward_bytes": 1224,
    "udp_reverse_bytes": 1224
  }
}
```

`UdpLimits::read` 在版本缺失或不支持时返回空预算。版本为 1 时，两个方向都必须提供 500～1456 之间的无符号整数，单位为每片用户载荷字节数。Agent 激活时还会按单跳 1456、多跳 1424 的上限分别截取。正向始终指 Consumer 到 Producer。

| 携带扩展的命令 | 预算覆盖范围 |
|---|---|
| `relay.attach` | 发送 Agent 的接入段。UDP 通过独立数据报发送，不携带 TCP 的 `connection_id`。 |
| `flow.prepared`、`flow.opened` | 各 Node 的相邻出站段，以及 Master 汇总的中继段。入口为 Master 时直接取得汇总值。 |
| `relay.peer.attached`、`relay.peer.ready` | Egress 回报 Producer 接入段，Ingress 返回逐方向合并后的全路径上限。 |
| `relay.ready` | 本端 Agent 最终使用的全路径上限。未协商时不写扩展，沿用旧数据报格式。 |

---

#### A.2.2 RelayPeer 首末业务协调消息 (Node <-> Node 集群单播)

以下示例为 Master 转送后的接收视角：`target` 已由集群路由移除，`source` 由认证连接写入，不接受业务请求自行声明来源。

##### 1. `relay.peer.open` (Ingress Node -> Egress Node)
```json
{
  "command": "relay.peer.open",
  "params": {
    "source": "node-1",
    "epoch": 42,
    "flow_id": 5001,
    "service": "prod-ssh",
    "protocol": "tcp",
    "accessor": "198.51.100.20:50000"
  }
}
```

##### 2. `relay.peer.attached` (Egress Node -> Ingress Node)
```json
{
  "command": "relay.peer.attached",
  "params": {
    "source": "node-3",
    "epoch": 42,
    "flow_id": 5001
  }
}
```

##### 3. `relay.peer.ready` (Ingress Node -> Egress Node)
```json
{
  "command": "relay.peer.ready",
  "params": {
    "source": "node-1",
    "epoch": 42,
    "flow_id": 5001
  }
}
```

---

#### A.2.3 Flow 路径安装事务消息 (Master <-> Node)

事务身份由 `master`、`epoch`、`flow_id`、`request_id` 组成；集群层以认证连接填入 `source`。只有 Prepare 携带完整路径。Master 保留路径和确认位图，本地端点保留已验证的授权参数；后续阶段检查身份、来源和当前阶段。

##### 1. `flow.prepare` (Master -> Path Nodes)
```json
{
  "command": "flow.prepare",
  "params": {
    "source": "master-0",
    "master": "master-0",
    "epoch": 42,
    "flow_id": 5001,
    "request_id": 9001,
    "path": ["node-1", "node-2", "node-3"],
    "addresses": [
      {"network_ports": [{"label": "default", "address": "203.0.113.1"}]},
      {"network_ports": [{"label": "default", "address": "203.0.113.2"}]},
      {"network_ports": [{"label": "default", "address": "203.0.113.3"}]}
    ],
    "links": [1001, 1002],
    "transport": "tcp",
    "ttl_ms": 10000
  }
}
```

`previous`、`next` 和相邻 peer 在本地根据路径派生，属于数据域 FlowSpec，不是 Prepare wire 字段。重复 Prepare 仍比较完整授权参数；期限不属于路径身份。此阶段只预留内存资源，不持久化。

##### 2. `flow.commit` (Master -> Path Nodes)
```json
{
  "command": "flow.commit",
  "params": {
    "source": "master-0",
    "master": "master-0",
    "epoch": 42,
    "flow_id": 5001,
    "request_id": 9001
  }
}
```

##### 3. `flow.close` (Master -> Path Nodes)
```json
{
  "command": "flow.close",
  "params": {
    "source": "master-0",
    "master": "master-0",
    "epoch": 42,
    "flow_id": 5001,
    "request_id": 9001,
    "stage": "close",
    "reason": "closed by caller"
  }
}
```

##### 4. 确认与错误回复 (Path Nodes -> Master)

| 命令 | 身份字段 | 诊断字段 |
|---|---|---|
| `flow.prepared` | master、epoch、flow_id、request_id；source 为认证节点 | stage、reason。UDP 另含 §A.2.1 的分片预算 |
| `flow.committed` | 同上 | stage、reason |
| `flow.closed` | 同上 | 数据端关闭事件含 stage/reason；未知事务 Close 的确认不含诊断字段 |
| `flow.error` | 同上 | stage、reason，保留原始错误原因 |

Commit、Close 和以上回复均不携带 path、addresses、links、transport、ttl_ms 或 committed。committed 仅为本地授权状态。已知事务核对身份后执行，未知 Commit 忽略；来自当前 Master、身份完整的未知 Close 直接确认，不创建端点或历史缓存。Master 只接受路径成员在对应阶段的确认，关闭期间和释放后的迟到确认不能推进建立。

此格式要求 Master 与所有 Slave 同步升级；不提供旧完整载荷协议的兼容分支或版本协商。Agent/dashboard 报文和 Link 事务格式不随本次改变。

---

#### A.2.4 Service 服务注册与发现消息 (Agent <-> Node)

##### 1. `service.register` 与 `service.result`

Agent 发送非零 `request_id` 和 1 至 256 个服务。每项的 `service` 在批内唯一，只允许 1～64 个 ASCII 字母、数字、点、下划线或连字符。`protocol` 为 `tcp`、`tls`、`udp` 或 `dtls`。配置中的 `services[].name` 映射为报文中的 `service`。Node 和 Agent 需同步升级。

```json
{
  "command": "service.register",
  "params": {
    "request_id": 1,
    "services": [
      {"service": "prod-ssh", "protocol": "tcp"},
      {"service": "prod-dns", "protocol": "udp"}
    ]
  }
}
```

Node 回显 `request_id` 并返回 `errors` 数组。全部成功时数组为空。下例中 `prod-dns` 已注册，`prod-ssh` 名称冲突。恢复策略见 §3.2.1。

```json
{
  "command": "service.result",
  "params": {
    "request_id": 1,
    "errors": [
      {
        "service": "prod-ssh",
        "protocol": "tcp",
        "code": "name_conflict",
        "reason": "service name is already registered"
      }
    ]
  }
}
```

##### 2. `service.lookup` (Consumer Agent -> Node)
```json
{
  "command": "service.lookup",
  "params": {
    "request_id": 52,
    "service": "prod-ssh",
    "protocol": "tcp"
  }
}
```

##### 3. `service.located` (Node -> Consumer Agent)
```json
{
  "command": "service.located",
  "params": {
    "request_id": 52,
    "service": "prod-ssh",
    "protocol": "tcp",
    "node_id": "node-3",
    "network_ports": [{"label": "default", "address": "203.0.113.12"}]
  }
}
```


## 附录 B. 模块源码与执行域索引对照表

| 源码路径 | 核心类 / 结构体 | 宿主执行域 (`executor`) | 核心职责与对象包含关系 |
|---|---|---|---|
| **`protocol/inc/message.h`**<br>`protocol/src/message.cpp` | `CtrlMessage`<br>`WireMessage`<br>`LnkFrameHeader`<br>`DatagramHeader`<br>`RelayAttach`<br>`NodeAddress` | 跨域共享值类型 | 定义固定二进制帧、CBOR 控制信令、控制指令枚举及 Node 多地址元数据的编解码与选址。 |
| **`protocol/inc/node_journal.h`**<br>`protocol/src/node_journal.cpp` | `NodeJournal` | `control_io` | 管理节点实例标识和事件环形缓冲区，接收数据域投递的黑名单事件，生成增量报告并校验游标与报告。 |
| **`protocol/inc/random_id.h`**<br>`protocol/src/random_id.cpp` | `generate_random_id()` | 调用方执行域 | 使用 OpenSSL 生成非零的 64 位随机标识。 |
| **`protocol/inc/flow_protocol.h`**<br>`protocol/src/flow_protocol.cpp` | `FlowProtocol`<br>`FlowState`<br>`FlowStream`<br>`FlowDatagram` | `cluster_data_io` | 逻辑流状态机、端点接口抽象、逐跳信用发布与背压、帧分发管理。 |
| **`protocol/inc/lnk_channel.h`**<br>`protocol/src/lnk_channel.cpp` | `LnkChannel`<br>`NodeLink`<br>`PooledBuffer`<br>`LnkFrame` | `cluster_data_io` | 物理相邻节点 Socket（TCP/UDP）长连接维护、PMR 缓冲池管理、帧定界。 |
| **`protocol/inc/fair_queue.h`** | `FairQueue<Tag, T>` | `cluster_data_io` | 物理 TCP NodeLink 上的流标签交错插入近似公平调度器。 |
| **`protocol/inc/tls_channel.h`**<br>`protocol/src/tls_channel.cpp` | `TLSChannel`<br>`PeerBlacklist` | 连接或监听入口所属执行域 | mTLS 控制通道、帧读取、业务 X.509 认证配置，以及各 TCP 入口独立的 IPv4 违规计数与临时封禁。 |
| **`protocol/inc/dualindex_map.h`** | `DualIndexMap` | 调用方串行访问 | 唯一主键查询、按副键限制容量和整组删除、按主键有序遍历。 |
| **`protocol/inc/icmp.h`**<br>`protocol/src/icmp.cpp` | `ICMP` | `control_io` | 共享 Echo 收发、周期采样、MTU 搜索和按地址缓存。 |
| **`protocol/inc/xfr_channel.h`**<br>`protocol/src/xfr_channel.cpp` | `connect_relay`、`connect_relay_endpoint` | 连接所属执行器 | 主动 TCP 建连、MSS 上限和双向流转发。 |
| **`protocol/inc/udp_channel.h`**<br>`protocol/src/udp_channel.cpp` | `UdpLimits`、`UdpChannel` | 控制与 UDP 传输执行器 | 交换方向载荷上限，按会话处理数据报。 |
| **`protocol/inc/dtls_channel.h`**<br>`protocol/src/dtls_channel.cpp` | `DtlsChannel` | Agent 传输执行器 | DTLS 握手、服务确认及加密记录收发，复用 `DatagramAssembly` 重组数据报。 |
| **`protocol/inc/link_quality.h`**<br>`protocol/src/link_quality.cpp` | `LinkQuality` | `control_io` | 基于 EMA 与打分截断的单尺度网络链路质量评估器。 |
| **`route/inc/route_graph.h`** | `RouteGraph` | `control_io` | 有向加权图模型，执行带 `relay_penalty` 的多源分层最短路径搜索。 |
| **`node/inc/node_config.h`**<br>`node/src/node_config.cpp` | `NodeConfig` 及各配置段 | 启动线程 | 集中定义配置结构，加载、校验配置并解析证书路径。 |
| **`node/inc/relay_node.h`**<br>`node/src/relay_node.cpp` | `RelayNode` | 组合根 (协调四执行域) | Node 进程组合根。管理四执行域生命周期、监听器启动与停机排空。 |
| **`node/inc/node_session.h`**<br>`node/src/node_session.cpp` | `NodeSession` / `SingleSession` / `MultiSession` / `SessionTransfer` | `control_io` / 对应传输执行域 | 控制会话与其单次启动的传输任务；同一模块维护建立、确认、转发及收尾。 |
| **`node/inc/node_common.h`** | `RelayTransport` | 对应传输执行域 | StreamPipeline / DatagramMgr 的纯虚会话资源接口；使用者借用，不拥有管理器。 |
| **`node/inc/nodelink_mgr.h`**<br>`node/src/nodelink_mgr.cpp` | `NodeLinkMgr` | `control_io` | 跨节点 Flow 两阶段安装事务状态机与 NodeLink 邻接建立协调器。 |
| **`node/inc/cluster_mgr.h`**<br>`node/src/cluster_mgr.cpp` | `ClusterMgr`<br>`ClusterRoom` | `control_io` | Master 集群成员网状网维护、重连与消息交换路由。 |
| **`node/inc/node_control.h`**<br>`node/src/node_control.cpp` | `NodeControl`、`NodeMetrics` | 控制域，指标探针投递至传输域 | 服务注册、查询与响应回送，采样队列延迟和带宽余量。 |
| **`node/inc/topology.h`**<br>`node/src/topology.cpp` | `Topology` | `control_io` | 成员变更、探测报告、拓扑快照生成和校验。 |
| **`node/inc/registry_mgr.h`**<br>`node/src/registry_mgr.cpp` | `RegistryMgr` | `control_io` | 本地服务条目注册表。 |
| **`node/inc/pipeline_mgr.h`**<br>`node/src/pipeline_mgr.cpp` | `StreamPipeline` | `transfer_tcp_io` | 公网 TCP/TLS 业务端口接入与 `xfr_channel.h` 全双工流拷贝。 |
| **`node/inc/datagram_mgr.h`**<br>`node/src/datagram_mgr.cpp` | `DatagramMgr` | `transfer_udp_io` | 公网 UDP 业务单端口监听与客户端反射地址解复用。 |
| **`agent/inc/relay_agent.h`**<br>`agent/src/relay_agent.cpp` | `RelayAgent` | 组合根 (协调双执行域) | 按值持有固定模块，协调两个执行域的启动和停止。配置定义在 `agent/inc/agent_config.h`。 |
| **`agent/inc/agent_control.h`**<br>`agent/src/agent_control.cpp` | `AgentControl` | `control_io` | Agent 服务注册、服务发现与拓扑轮询驱动。 |
| **`agent/inc/agent_routing.h`**<br>`agent/src/agent_routing.cpp` | `AgentRouting` | `control_io` | Agent 路径计算器与最优候选路径缓存。 |
| **`agent/inc/node_connection.h`**<br>`agent/src/node_connection.cpp` | `NodeConnection` | `control_io` | 直接拥有唯一主控连接、重连与停止排空。 |
| **`agent/inc/forwarder.h`**<br>`agent/src/forwarder.cpp` | `Forwarder` | `transfer_io` | 本地端口监听器（TCP/UDP）与 `AgentSession` 管理中心。 |
| **`agent/inc/agent_session.h`**<br>`agent/src/agent_session.cpp` | `AgentSession` | `transfer_io` | 客户端业务连接会话，执行本地 Socket 与远端 Node 数据端口桥接。 |
| **`proxy/inc/proxy_config.h`**<br>`proxy/src/proxy_config.cpp` | `ProxyConfig` | 启动线程 | 入口配置、超时与容量校验。 |
| **`proxy/src/proxy_server.cpp`**<br>`proxy/src/proxy_session.cpp` | `ProxyServer`、`ProxySession` | Proxy 执行器 | 监听与准入、上游连接、双向转发和停机排空。 |
| **`proxy/src/proxy_resolver.cpp`** | `ProxyResolver` | Proxy 执行器 | 合并在途查询，维护正负缓存和独立等待者。 |
| **`proxy/inc/proxy_request.h`**<br>`proxy/src/http_proxy.cpp`<br>`proxy/src/socks5.cpp` | `ProxyRequest`、`http_proxy`、`socks5` | Proxy 执行器 | 协商、目标解析、HTTP 请求转发和 SOCKS5 编解码。 |
| **`proxy/src/socks5_udp.cpp`** | `Socks5UdpAssociation` | Proxy 执行器 | 绑定客户端来源、解析队列、目标授权与报文转发。 |

## 附录 C. 会话工程约束与所有权审计 (Engineering Invariants)

本附录汇总会话数据任务改造、全量共享所有权复核及异常边界审视的最终结论。机制分别由第 2、3、5、8 章展开；此处明确重构时必须保持的状态归属、异步寿命和清理责任。

### C.1 状态归属与控制生命周期

一次中继业务包含三个不同的观察维度：**业务进度、数据任务寿命、协议资源状态**。三者分别由各自执行域内的唯一持有者维护，不能通过一组跨域布尔值相互替代。

| 状态或数据 | 持有者与有效范围 | 工程约束 |
|---|---|---|
| 公共身份、service、protocol、request_id、deadline | `NodeSession`，`control_io` | 构造后按值持有；整个建立流程使用同一绝对期限。构造参数移交后不保留 JSON 镜像，不在整体 move 后继续读取原请求。 |
| 双端 Agent 与 `AttachPair` | `SingleSession` | 单节点的两种角色可以属于同一 Agent；凭据不是 socket 的所有者。 |
| 本端 Agent、`AttachInfo`、path、peer、epoch/flow_id | `MultiSession` | ingress 成功取得 Flow 身份后先记录，再检查取消和 epoch，确保退出时有释放依据；egress 不争夺路径关闭责任。 |
| `Progress` | `NodeSession` | Opening / PeerOpened / AgentNotified / Ready 记录已经到达的业务里程碑；部分通知提交后失败仍需按该历史进度收尾。 |
| `close_reason_` 与诊断 stage | `NodeSession` | 原因存在即表示进入结束流程，允许空字符串；首次原因不被后续取消错误覆盖。Ready 与正在关闭可以同时成立。 |
| `running_` | `SessionTransfer` 控制侧 | 启动成功后置位，完成处理器在发送 Stopped 前清零。stop 在等待期间保持该标记，未启动或已完成时直接返回。 |
| Installed / Prepared / Activated / Finished / Stopped | 数据任务阶段通道 | 是按序交付的完成确认；Installed 返回凭据，Prepared 返回双向预算，Stopped 由原生任务完成处理器确认。 |
| pair、socket、UUID、UDP bindings、Flow 端口 | 具体传输执行域 | 数据任务管理业务寿命，管理器维护查找和容量；Finished 后仍保留端点，直到控制流程明确停止。 |
| 计费对象 | 会话 → `RelayTransport::Setup` → pair | 启动和准备时逐步移交；准备后任务不再额外保留同一份共享计费引用。 |
| 临时地址、报文、角色与通知结果 | 实际使用它的同步片段或协程帧 | 跨 await 使用的地址必须拥有字符串内容，不将借用的 `string_view` 留到来源失效后；只供单阶段使用的值不提升为成员镜像。 |

控制流程由 `SingleSession::run()`、`MultiSession::run()` 各自完整表达。基类保存真正公共的状态与操作，不通过控制器回指、模式 variant 或逐阶段虚钩子调度生命周期。SessionTransfer 只借用传输资源契约，不回调 NodeSession。

```mermaid
flowchart TD
    Start["具体会话 run：保存原始期限与业务身份"] --> Install["启动一次数据任务，等待 Installed"]
    Install --> Notify["通知 Agent，等待 Prepared"]
    Notify --> Peer["多节点：peer 准备屏障"]
    Peer --> Activate["提交继续通知，等待 Activated"]
    Activate --> Ready["检查停止与期限，提交 relay.ready"]
    Ready --> Transfer["提交继续通知，等待 Finished"]
    Transfer --> Finish["多节点：有限期等待 peer Finished"]
    Finish --> Cleanup["屏蔽取消，停止并等待数据任务"]
    Cleanup --> Release["ingress 释放 Flow，根任务完成后移除会话"]
    Error["超时 / 控制失效 / peer close / Flow 失效"] --> Cleanup
```

图中数据阶段遵循统一顺序，关闭通知仍按模式处理：Single 先排空数据任务再通知 Agent；Multi 先汇合建立/转发与 Flow 监视两支，按进度通知本端 Agent 和必要的 PeerClose，再停止数据任务，最后由 ingress 释放 Flow。peer 发起关闭时保留来源标记，避免回送 PeerClose。未安装数据任务或未取得 Flow 是正常失败路径，按实际存在的资源收尾。

阶段接口保持惰性：创建 activate/transfer 的 awaitable 不发送继续通知，实际等待时才推进。停止时由根控制任务屏蔽取消并等待数据任务退出。数据任务同步关闭配对，完成处理器回到控制域后清除 `running_` 并发送 Stopped。会话退出后才归还容量。

### C.2 独占、借用与共享所有权

所有权判断依据是**谁在独立等待、容器何时移除、最后一次访问何时结束**。默认按值或独占持有；只有容器之外确有独立存活窗口时才共享持有。

#### C.2.1 独占对象与借用索引

| 对象 | 唯一所有者 | 删除或撤销时点 |
|---|---|---|
| `RelayAgent` | `main` 的局部对象 | 先等待传输线程退出，再等待控制线程退出，最后销毁 Agent。 |
| `AgentRouting`、`NodeConnection`、`Forwarder`、`AgentControl` | `RelayAgent` 的值成员 | 任务借用模块直到对应线程退出。配置比所有模块先构造、后析构。 |
| `RelayNode` | `main` 的局部对象 | 主线程先等待数据线程退出，再等待控制线程退出，最后销毁节点。 |
| `const NodeConfig` | `RelayNode` 的值成员 | 引用配置的所有固定模块析构后才释放。 |
| `RelayIdAllocator`、`StreamPipeline`、`DatagramMgr` | `RelayNode` 的值成员 | TCP 和 UDP 在各自线程停止监听并完成剩余任务，两个管理器都先于分配器析构。 |
| `NodeMetrics`、`ClusterMgr`、`Topology`、`NodeLinkMgr`、`NodeControl` | `RelayNode` 的值成员 | 计时器回调与集群循环借用所属模块。异步故障通知直接借用节点，控制线程退出后再析构各模块。 |
| `FlowProtocol` | `NodeLinkMgr` 的值成员 | 转发会话先排空，`NodeLinkMgr::stop()` 等待协议数据任务结束。事件接收协程随控制线程排空，所有执行线程退出后才销毁协议。 |
| `NodeSession` | RelayNode 的 `unique_ptr` 会话容器 | 具体 run 排空控制子协程、数据任务与 Flow 后，由根任务完成处理器移除；取消时不提前删除。 |
| `SessionTransfer` | `NodeSession` 的直接值成员 | 单节点和多节点会话收尾时均调用 `stop()`，已启动的任务确认退出后才能销毁会话。 |
| `ProxySession` | ProxyServer 的 `unique_ptr` 会话容器 | 会话的并行收发已汇合，完成处理器完成日志与清理后删除；SOCKS5 UDP 关联按值属于该会话。 |
| `ClusterRoom` | `ClusterMgr` 的 `std::optional` 值成员 | 仅 Master 构造，控制线程退出后随管理器销毁。 |
| `ClusterSession` / `LocalParticipant` | `ClusterRoom` 的参与者容器 | 远端读协程完成后调用 `leave()` 移除会话。本地参与者保留到房间销毁。 |
| NodeLink 待认证 socket | 握手协程的 `unique_ptr` | `accepting_` 仅是停机关闭用的借用索引；握手退出先撤销索引，再销毁或移交 socket。 |
| Slave 解析、连接及重试资源 | ClusterMgr 的直接成员 | `stop()` 取消在途操作和当前通道，循环随控制线程退出。停止后拒绝发送，不再重连。 |
| `PendingOpen` | NodeLinkMgr 的 `pending_opens_` 按值容器 | 非 Master `open_flow` 借用条目；应答或失效只更新并唤醒，发送失败或等待退出时移除，已提交但未接受的请求补发远端关闭。 |

启动失败须回滚已登记的容器项。借用索引不能延长对象寿命，也不能在异步任务尚未退出时先销毁其所属执行器服务。

#### C.2.2 保留共享持有的实际理由

| 对象 | 独立持有者与必要性 | 结束条件及防止循环的边界 |
|---|---|---|
| ProxyResolver::Query | 按域名索引的在途表和等待者 | 等待者各自借用所属会话或关联的定时器，退出时撤销登记。最后一个等待者移除在途项，系统解析完成处理器仅保留弱引用。 |
| RelayPair / PendingConnection | 查找表与挂起的 prepare/run/bind/setup | 移除查找项后在途操作仍需持有；关闭取消 I/O 并唤醒等待，最后一项操作退出后释放。Pair 不持有任务或管理器。 |
| ServiceTraffic | 注册表、活动 pair、正在发送的本地 UDP 报文 | 服务注销不删除仍在使用的统计；最后一次业务访问后释放，无会话回指。 |
| AgentSession | Forwarder 注册表、共享 UDP 监听中的独立发送 | 主任务完成处理器借用注册表中的会话，清理索引和关联后再移除会话。监听发送另持有会话到发送完成。Forwarder 析构前排空全部任务。 |
| TLSChannel | 连接管理器或会话任务、内部收发/关闭任务及跨域投递 | 上层请求关闭后即可释放引用。`run()` 及在途投递持有通道至收尾结束。路由和控制注册表仅弱引用通道，配置由所属 Node 或 Agent 持有。 |
| NodeLink / FlowState | 路由表、建立/转发任务及尚未写出的 LnkFrame | 关闭先清表并取消或丢弃队列；LnkFrame.owner 仅用于 Link 写入，Flow 自有队列不保留 owner，Flow 不持有 NodeLink。 |
| Flow 端口 / UDP 接收队列 | pair、FlowState、跨域关闭投递及端口操作 | 绑定前 UDP 即可收包，Flow 关闭后在途端口操作仍须安全返回；接收队列无协议或 Flow 回指。 |
| PMR 载荷池 | 协议、端口与 PooledBuffer deleter | 只共享分配资源，每个载荷独占内存块；最后一块归还后释放池，不反向持有协议。 |
| SharedLink / MasterPath / CloseNotice | 事务索引、定时器及建立/释放/观察等待者 | 撤销索引前发布相应结果；晚到定时处理释放记录，事务不强持有管理器。共享 Link 的旧独立等待事件已删除。 |

SessionTransfer 通过 `RelayTransport&` 借用管理器，多节点会话通过 `FlowProtocol&` 借用协议服务，单节点会话的可选引用为空。Node 的关闭顺序保证先停止并等待会话，再停止这些资源。远端读写子协程借用 `RemotePair&`，父 run 持有 pair 并汇合两个方向后才返回。不能把共享 UDP 监听器跨 await 的会话句柄改成引用，也不能让导出载荷仅借用协议内存池。

### C.3 通知语义与期限边界

一次性完成、可重复唤醒、跨域消息与取消请求有不同的语义。统一接口之前应先确认是否锁存、是否可合并、是否携带结果以及是否要求逐次确认。

| 类别 | 典型成员或操作 | 保留的语义 |
|---|---|---|
| 协议任务退出广播 | FlowProtocol.tasks_done_ | 协议数据任务全部退出后通知等待者。 |
| 路径建立与释放 | MasterPath.opened / released、PendingOpen.completed | 建立结果与全路径释放是独立完成点；结果本身仍由阶段、原因和事务记录表达。 |
| 本地授权失效 | LocalFlow.CloseNotice.closed | Master 与其他 Node 一致观察本地失效；观察取消不关闭 Flow，不影响其他观察者。 |
| 接入及 UDP 配对寿命 | RelayPair.attached、PendingConnection.announced、DatagramMgr.LocalPair.finished | 接入成功或关闭都可触发唤醒，恢复后仍检查实际资源；TCP greeting 完成不等于业务绑定成功。 |
| TLS 控制通道关闭请求 | `TLSChannel::close_channel_` | 第一次请求唤醒通道内部协程组，重复请求无副作用。上层无需等待完成通知。 |
| 转发会话排空 | RelayNode.relays_done_ | 停止准入后，最后一个转发会话退出时通知节点，确保转发清理完成后再停止链路服务。 |
| 有实际期限的重复唤醒 | MultiSession.changed_、AgentSession.changed、发现及拓扑定时器 | 接收新阶段或取消后复查谓词；建立与 Finished 各有固定期限，重复通知不续期。 |
| 数据热路径脉冲 | NodeLink.writable、FlowStream.send_space_ | 队列或信用变化可多次发生且允许合并；永久置位事件会造成忙循环。 |
| 跨域逐块确认 | FlowStream.receive_completed_ | 每次下游写出对应一次信用返还，不能合并或丢弃。 |
| 有界跨域业务消息 | SessionTransfer.events_ / proceed_ / authorizations_、FlowProtocol.events_ | 保留顺序、容量及错误交付；阶段通知不参与逐包转发。 |
| 取消信号 | cancellation_signal | 只请求中断，不能证明资源已经回收。 |

`unbound_.size()` 只统计仍可认领的连接，用于限制接入数量。绑定成功即移除索引，剩余清理工作由 TCP 线程在退出前执行完毕。

期限按资源寿命分别定义：业务建立总预算、DNS/TCP 连接上限、实际 TLS/DTLS 握手上限、未绑定 socket 期限、Link/Flow 事务期限、控制心跳、Consumer UDP idle 及双向传输完成后的收尾期限。单方向 FIN 后仍有反向业务时不进入收尾计时；正常 TCP/TLS 传输不套用建立期限或任意总时长限制。

### C.4 异常、取消与资源回滚

异常只在拥有相应恢复或收尾责任的边界转换。内部同步片段已保证的不变量不重复验证；外部输入、跨 await 失效窗口、身份关联与容量约束继续在各自消费处校验。

| 边界 | 处理责任 |
|---|---|
| Agent 控制入口与 Forwarder | 控制入口验证 params 对象；Offer 解析失败回复 Reject，匹配会话处理失败调用 fail，立即取消并排空。不把非法端点异常放出 transfer 线程；request_id 要求无符号整数，浮点同值不能匹配。 |
| RelayNode / 具体 NodeSession | 入口集中解析 open、cancel/reject、attach 和 peer 事件，Node 索引定位匹配的请求或端点，会话核对真实 AgentPeer、角色、ticket、期限、冲突和阶段；授权冲突取消相应会话。根任务保留原始首因并统一收尾，完成处理器只报告逃逸异常及移除会话。 |
| SessionTransfer | 数据协程保留原异常，同步关闭已安装的配对后重新抛出。阶段等待接收异常。根协程调用 stop 请求取消并等待完成，即使阶段等待已经接收了 Stopped 也能退出。 |
| StreamPipeline | greeting 任务独立清理 pending；转发错误直接传播，远端路径尽力提交 RESET，RESET 提交失败不覆盖原始异常。prepare/run 持有 pair 跨挂起，不能用无持有的直接返回缩短其寿命。 |
| DatagramMgr 安装 | 单一回滚范围覆盖 pair、bindings 和 UUID；后续插入分配失败时全部撤销，不留下已归还 UUID 的残余 pair。 |
| NodeLinkMgr | 格式错误在 Link/Flow 信封入口隔离；有效远端身份下的开流失败才能回送关联应答。保留事务身份、认证来源、阶段、迟到确认与过期定时器检查。 |
| 集群批量失效 | 先以 membership/control 原因关闭路径，再结束共享 Link；延后故障通知避免遍历期间重入清空容器。ClusterError 的同一具体原因传给管理器与会话，后续错误不覆盖首因。 |
| FlowProtocol / LnkChannel | TCP/共享任务错误交给所属失败边界，UDP 非法输入隔离为当前报文失败；FlowDatagram 分配失败丢当前报文。发送挂起后重新查表并核对 epoch，避免访问已删除 Link。 |

身份、角色、ticket 和数据域期限各自约束不同事实：控制授权回答“谁有权绑定”，数据域复核回答“此刻这个 socket 和配对是否仍有效”。UDP 的来源绑定依赖实际收到的报文，不能照搬流式纯控制授权。

信用更新先忽略不大于旧上限的 CREDIT。已建立的 `sent_bytes <= send_limit` 不变量使“新上限大于旧上限但小于已发送量”的重复分支无意义；初始窗口、超额窗口、累计计数溢出及重复信用的校验仍保留。


## 附录 D. 后续演进与已知边界 (Evolution & Open Issues)

**核验基线为 2026-12-23 的 RelayWeave 1.0.9 工作树。** 本次保留原问题编号。历史复审中仍需跟踪的两项是集群停机没有整体期限（N4）和成员变更时全量发布的成本（N5）。J1、J3、J6 保留现有设计，J8 的原等待对象已删除。D.5 补充配置、运行中路径 MTU 变化和成员身份策略的改进建议。

### D.1 改进项与实施状态

| 编号 / 批次 | 状态 | 当前实现与核验依据 |
|---|---|---|
| 01 / A | 已清理 | 协议命令表已移除 `NodeLookup`、`NodeLocated`、`NodeError`。`NodeControl::service_location` 通过 `network_ports` 发布地址，已去掉独立的 `service.located.port`。缓冲接口见 09。 |
| 02 / A | 已合并 | `RelayAgent` 按值持有一个 `NodeConnection`，由它管理主控连接的重连和排空。断线后业务的处理见 14。 |
| 03 / B | 已合并 | 流式和数据报管理器共用 `RelayPair`、`LocalRelayPair`、`RemoteRelayPair` 的生命周期，各自的私有派生类持有传输资源。 |
| 04 / B | 已实施 | `SingleSession`、`MultiSession` 各自推进控制流程。每个 `SessionTransfer` 至多启动一次数据任务，通过有界通道接收授权、推进阶段并报告完成。阶段顺序见附录 C。 |
| 05 / C | 已实施 | `LinkParams`、`FlowParams`、`RelayRequest`、`RelayEndpoint` 保存解析后的参数。事务推进直接使用这些字段。 |
| 06 / C | 已精简 | `flow.prepare` 携带完整路径、地址与链路。后续阶段按需传递事务标识、结果、诊断或 UDP 预算。Link 消息仍有双端参数，详见第 3.4 节和附录 A。 |
| 07 / D | 已实施 | 拓扑查询定向发送，广播排除来源。服务查询、队列溢出的处理见 D.2.1，成员发布的成本见 N5。 |
| 08 / D | 已实施 | `ClusterRoom`、`RelayNode` 和 `Forwarder` 分别建立成员索引、会话索引与准入计数。断开控制连接时仍需通知受影响的会话，见 D.2.1。 |
| 09 / E | 已实施 | `StreamPipeline::read_remote_pair` 复用 32 KiB 读缓冲，按实读长度复制到 `PooledBuffer`。已移除中间版本的 `truncate`、`capacity`、`memory_charge` 接口。计费见 0.3。 |
| 10 / A | 已实施 | `NodeControl::handle_topology_snapshot` 只接受当前 Master 的快照，并检查请求节点、控制会话和快照结构。成员标识的信任范围见 D.5。 |
| 11 / F | 已实施 | 普通 Agent 的每个 UDP 监听器按客户端 IP 和端口隔离关联。首次按需建流，仅缓存首包，建立期间丢弃后续包。 |
| 12 / F、H | 已实施 | Consumer UDP 按双向空闲回收。多跳对端 `Finished` 和 Agent TLS 关闭分别有期限。生效阶段见 D.2.2。 |
| 13 / A | 已清理 | Node 与 Agent 启动时设置线程名，已移除自动提升线程调度优先级的逻辑（Linux `SCHED_RR`、Windows `ABOVE_NORMAL`）。 |
| 14 / G | 已实施 | 主控断线时 `Forwarder::control_disconnected` 取消原业务。重连后重新注册、发现服务，旧会话不能跨连接续接。 |
| 15 / H | 已实施 | 控制面使用 mTLS，TCP/TLS 共用连接编号绑定和流式管道。TLS 业务由两端 Agent 完成 TLS 1.3 双向 X.509 认证和加密服务确认，单跳和多跳 Node 均转发密文。普通 TCP、UDP 服务不因此获得端到端加密。 |

### D.2 控制消息与会话管理

#### D.2.1 集群消息与索引

`ClusterRoom` 用 `participants_` 管理所有参与者，未入会的连接也计入容量。`members_` 按 `node_id` 有序索引已入会成员，查重和单播查找为 `O(log N)`。离开时先删除借用的键，再释放参与者。服务查询先查本机，未命中再广播。各节点按请求节点、控制会话和请求号独立回送结果，Node 不维护等待列表。

| 触发条件 | 处理及影响范围 |
|---|---|
| Master 本地 `outbound_channel_` 满 | `ClusterMgr::send` 返回 `QueueFull`。`fail` 关闭监听、清空并关闭队列，异步通知 `RelayNode::cluster_failed`。运行中的节点进入 `Stopping`，唤醒 Flow 清理并终止中继。 |
| 某条 `TLSChannel` 的发送队列满 | `enqueue_message` 请求关闭该连接。远端成员退出后更新成员表。`Submitted` 只表示提交成功，不能据此确认对端已收到。 |
| 单播时目标已离开 | `ClusterRoom::route` 记录目标和命令后丢弃，未向调用方补发失败应答。带期限的事务沿用原期限，见 N2。 |

`RelayNode` 分别按 `(AgentPeer, request_id)`、`uuid` 和 `(epoch, flow_id)` 定位会话。控制握手未成功时跳过 `detach`，已连接的控制会话断开时仍遍历业务会话。TCP/TLS 共用 `tcp.max_relays`，UDP 使用 `udp.max_relays`，多跳会话另受 `control.max_connections` 限制。建立中、运行中和排空中的任务均占额度，启动失败回滚或任务完成时释放。

`Forwarder` 只向请求号、节点均匹配的 Consumer 分派 `relay.opened` 和 `relay.error`。`relay.ready` 与 `relay.closed` 按 `(node_id, uuid)` 分派给全部匹配角色，同一 Agent 可以同时持有两端。

#### D.2.2 UDP 回收与缓冲

普通 Agent 共享 1000 个会话额度，所有监听器另共享 100 个 Consumer UDP 建立额度。`Forwarder::expire_datagrams` 每隔空闲阈值与 1 秒中的较小值扫描一次。`relay.udp_idle_timeout_ms` 默认 60000 毫秒，从首包发送流程结束后开始计时，后续成功发送或收到完整回包时刷新。建立阶段沿用建立期限。SOCKS5 UDP 关联由 TCP 控制连接维持，代理的目标缓存有独立过期时间。

| 收包位置 | 缓冲区及边界 |
|---|---|
| Node 共享 UDP 接收任务 | 每个接收循环使用 65,508 字节。 |
| Agent 本地 UDP 入口 | `maximum_user_payload + 1`，即 65,500 字节。单跳和多跳可转发的用户载荷分别最多为 65,499 和 65,467 字节。 |
| Agent 中继接收状态 `UdpChannel::RecvState` | 首次接收时分配，包含 1,473 字节收包区。未协商分片时借用首个 65,508 字节的槽收包。协商后用小收包区，按需分配最多两个 65,508 字节重组槽。 |
| Agent 端到端数据报 `DtlsChannel` | 每会话复用两块 18,445 字节发送缓冲和一块 16,384 字节解密缓冲。密文接收复用底层 `UdpChannel` 的接收状态，另有按需分配的明文重组槽和 OpenSSL 状态。两个 BIO 的写缓冲各为 36,890 字节。 |

收包时多读一个字节用于识别超长报文。两个重组槽允许相邻大报文交错到达，更早的未完成报文可能被淘汰，详见第 5.1.4 节。以上容量不含队列、池缓存和内核缓冲区，不能直接用作进程内存上限。

#### D.2.3 各阶段的超时范围

| 等待点 | 期限从何时生效 |
|---|---|
| `SessionTransfer::wait` | 建立阶段各事件共用 `start(Setup)` 保存的绝对期限 `deadline_`。进入传输后，等待本地 `Event::Finished` 不再套用建立期限，可由取消或停止打断。 |
| `MultiSession` 等待对端完成 | 本地传输完成并发送 `relay.peer.finished` 后，才按 Node 的 `channel.disconnect_timeout_ms` 等待对端。重复唤醒不续期。 |
| `AgentSession::finish_tls` | TLS 业务双向结束后，按 Agent 的 `channel.disconnect_timeout_ms` 设置一次截止时间，覆盖 TLS 关闭及载体 EOF 检查。 |
| 集群连接与整体停机 | `TLSChannel::run` 的 `disconnect_timeout_ms` 约束单条连接的 `async_shutdown`。集群会话随 `control_io` 自然退出，见 N4。 |

### D.3 复审核验发现的处置

| 编号 | 状态 | 核验结果与剩余边界 |
|---|---|---|
| 0.1 / 广播来源 | 已修复 | 2026-11-02 修复的两项行为均保留。`route` 按连接登记身份覆盖 `source`，`broadcast` 排除来源，显式自单播仍可达。`publish_members` 先交付 Master 本机，再广播。`cluster_integration` 覆盖伪造来源、自单播和本机成员更新。 |
| 0.2 / Agent 异常 | 已修复 | 非法 `relay.offer` 被拒绝，匹配会话的处理异常触发 `fail` 和清理。`forwarder_messages` 在建立期限为 30 秒时以 500 毫秒等待拒绝或取消信令，并检查任务排空。500 毫秒是测试等待上限。 |
| 0.3 / 初始化与短读 | 已修复 | `MultiSession` 先接管路径再取末端节点。`read_remote_pair` 仅将实读字节复制入池。64 字节载荷占用 `128 + 256 = 384` 字节窗口信用，该值不代表实际堆内存。`lnk_flow_receive` 使用同一分档的 3 字节载荷验证 384 字节计费。 |
| N1 / 广播复制 | 已优化 | `ClusterRoom::broadcast` 将原消息移交最后一个接收者。若有 R 个接收者且 R ≥ 1，广播循环仍复制 R−1 份。成员表交付本机的副本另计。 |
| N2 / 单播目标缺失 | 保留现状 | 保留 `target`、`command` 调试日志。调用方没有目标离线的即时回执，提交和送达的差别见 D.2.1。 |
| N3 / 查询自回送 | 已统一 | 状态查询先回复本机，服务查询先查本机。二者都依赖统一广播过滤，无需各自判断来源。 |
| N4 / 集群停机 | 已移除房间等待 | `ClusterRoom::stop()` 同步发起关闭，远端读协程随 `control_io` 自然退出。控制线程排空仍无整体截止时间。 |
| N5 / 成员发布 | 仍存在 | 加入或正常运行期间已入会成员离开时，`publish_members` 生成一份完整成员表。若当前共 N 个成员、编码后表长为 B，则向 N−1 个远端发送的表数据约为 `(N−1) × B`。成员记录平均大小稳定时，每次变更的总发送量为 `O(N²)`。 |

2026-11-02 复审中的“多跳 TLS 为明文”“Finished 无限等待”“保留 ControlRouter”已由后续实现取代。现行的加密范围见 15，各类完成事件的期限见 D.2.3，接入分派见 J4、J5。

### D.4 TLS 改造后的简化建议跟踪

| 编号 | 状态 | 当前实现与取舍 |
|---|---|---|
| J1 / 待绑定连接认领 | 保留现状 | `StreamPipeline::bind` 等待 `announced`，复核连接与期限后取消 `wait_read`，移交 socket 并删除索引。原等待也负责发现提前发包、断开和超时。若引入独立认领事件，仍需保留这些清理路径。 |
| J2 / 计数与索引 | 已简化 | `unbound_` 限制未绑定连接的准入。节点等待 TCP 线程退出后才销毁传输模块，无需为连接建立任务单独计数。 |
| J3 / TLS 帧复用 | 保留现状 | `xfr_channel.cpp` 与 `AgentSession::establish_tls` 共用 4 字节长度编解码。业务 DATA/FIN 和一次性服务确认有不同的结束语义与期限，继续分开实现。 |
| J4 / UUID 与接入校验 | 已分层 | `RelayNode` 按 UUID 查找，单跳和多跳会话核对来源与角色，`authorize_attach` 核对 ticket、连接编号和建立期限。数据域在实际移交前复核配对与 socket。 |
| J5 / 接入异常 | 已修复 | `RelayNode` 在分派前用 `RelayAttach::from_msg` 解析一次。格式错误记调试日志并忽略，合法请求按索引交给会话。 |
| J6 / 服务与传输协议 | 保留现状 | 继续共用 `RelayProtocol`。建链时 UDP 和 DTLS 使用 UDP 载体，TCP 和 TLS 使用 TCP 载体。`NodeLinkMgr` 拒绝将 TLS 或 DTLS 声明为 Link 传输协议。 |
| J7 / 建流容量 | 已实施 | `RelayNode::start_relay` 同时检查协议额度与多跳额度，`Forwarder` 单独限制 UDP 建立并发。会话在排空前仍计数，详见 D.2。 |
| J8 / 绑定完成通知 | 原建议已失效 | 逐次 attach 任务和 `bindings_done_` 已删除。`SessionTransfer::attach` 用 `authorized_` 按角色去重，重复提交相同连接编号无副作用，冲突编号被拒绝。 |
| J9 / 接入协程拆分 | 已实施 | `attach_stream` 与 `attach_udp` 已分开。TLS Producer 在认证且核对服务名后连接目标，再发确认。UDP 等待 Ready 时每 500 毫秒重发接入报文，受同一建立期限限制。 |
| J10 / TLS 收尾 | 已实施 | `finish_tls` 共用一个截止时间，保留 `close_notify`、载体写半关闭、EOF 及 `SSL_pending` 检查。该期限只约束单条连接，见 N4。 |

### D.5 后续改进与验收建议

以下按建议处理顺序列出。现有行为、建议变更和验证方法分别说明，尚未实施的建议不改变当前协议或配置。

| 跟踪项 | 已核实的边界 | 下一步与验收方法 |
|---|---|---|
| 配置默认值 | `control.max_connections` 和 `tcp.max_setup_connections` 缺省均为 1024，显式上限却为 1000。把缺省值写回配置会导致加载失败。`node/node.example.json` 两项都填 512，不会触发该差异。 | 优先统一各字段的默认值和允许范围，并评估已有部署的容量变化。给 `node_config` 增加省略、显式默认值、上限和上限加一的用例，要求默认配置写回后仍能加载且有效值不变。 |
| 停机诊断（N4） | 单条 TLS 连接的关闭超时无法保证控制线程的退出时间。 | 先记录排空耗时、未退出参与者数量和所处阶段。分别模拟握手未完成、入会未完成、对端不响应关闭与回调延迟，检查超时可定位、回调结束前对象仍存活、重复停止能完成。 |
| UDP 路径 MTU 下降 | `UdpChannel::activate` 在建立时固定双向预算。`send` 遇到 `EMSGSIZE` 会放弃当前数据报，不会下调预算。路径变窄时大报文可能持续丢失。 | 先统计发送超限事件，在存量会话上降低路径 MTU，分别验证小包、大包和重建后的双向交付。若引入自动恢复，需验证收发双方按一致预算重组，且不会频繁重建。 |
| 成员发布成本（N5） | 单播索引降低了查找成本，全量发布仍受成员数和地址表长度影响。 | 固定每个成员的地址数量和变更频率，分档增加成员数，记录每次变更的编码字节数、总发送量和成员视图收敛时间。若需增量发布，验证丢失版本或切换 epoch 后能用全量快照恢复。 |
| 成员身份策略 | 集群 mTLS 校验证书链，`ClusterRoom::available` 检查声明的 `node_id` 非空、长度不超过 256 字节、非 `all` 且未占用。当前未将标识绑定到证书 Subject 或 SAN，见第 6.2.1 节。 | 若部署要求限定每张证书可使用的节点名，可增加显式映射策略。覆盖名称不符、标识重复、证书轮换和未启用策略时的兼容行为。 |

**验证范围**　本次重跑 24 项相关 CTest，全部通过。`cluster_integration` 验证广播、快照来源和 Master 队列溢出，`node_shutdown` 与 `session_transfer` 验证停止、取消与排空，`node_relay_capacity` 和 `forwarder` 验证准入与回收，`udp_relay` 验证固定预算下的分片与重组。全量基线见附录 E.1。

另以 `test/data/node_config_modern.json` 为基准，分别对两个连接数参数调用 `load_node_config`。省略得到 1024，显式 1000 通过，1001 和 1024 均被拒绝。这是单独的解析实验，未计入上述 CTest。N4 的停机路径和 N5 的复杂度来自源码核对，本次未做停机回调延迟注入、大集群压测或运行中 MTU 切换实验。

## 附录 E. 实施验证与性能测量 (Validation & Measurements)

本附录记录 2026-12-23 的实现核对结果，并保留 2026-10-29 至 2026-11-06 的历史实测。不同阶段的测试总数随用例增减而变化。

### E.1 分阶段验收与关键覆盖

**2026-12-23 · 1.0.9 实现核对**

- Linux AArch64、GCC 14.2.0、静态 OpenSSL 3.5.9。启用 `BUILD_TESTING` 完成构建。全量 CTest 用时 362 秒，58 项通过、1 项跳过、0 项失败。其中 `proxy`、`socks5_udp`、`proxy_dns`、`proxy_relay_integration` 均通过。代理源码另通过未使用预编译头的语法检查。
- 普通测试环境缺少 `CAP_NET_RAW`，`probe_integration` 返回 77。随后在临时用户与网络命名空间中启用回环接口，单独运行该测试通过。未运行异构多跳 PMTU 脚本。
- 对照 `CtrlCommand` 和 `ctrl_commands` 核对附录 A 的 59 条线上命令，检查了枚举值与传输名称。正文和附录的 19 个 JSON 示例均可解析。将 §9 的 Node 与 Agent 示例证书路径换为仓库测试凭据后，两份配置及 Proxy 安装模板均通过对应的配置加载器。

**2026-12-23 · 业务流程与通道基准核验**

- [单节点业务基准](../benchmark/README.md#单节点业务流程) 在回环上启动两个 Agent 和一个 Node。服务注册、发现完成后，按第 7 章的流程新建 TCP、TLS 和 UDP 会话。首次往返以应用收到并验证目标回复为终点。TCP/TLS 双向吞吐和应用 EOF 单独计时，每种协议结束后检查两端 Agent 和 Node 的会话排空。
- TLS 通道基准改用两端生产转发协程，UDP 通道基准启用分片并覆盖单片与多片。饱和实验单列丢包率，剔除末尾无交付的等待时间。多跳 Flow 按消费完成时刻归属阶段，逐阶段核对时间线与每流接收字节数。
- 在未指定构建类型的 Linux AArch64 构建中，短时与默认套件各 7 个场景通过。另用 3 个节点、4 条双向 Flow 完成 50 → 20 → 50 Mbps 三阶段校验。结果用于核验业务路径与统计口径，历史 Release 性能数据保留原测量条件。

**历史验收记录**

早期 A–F 使用项目 CMake 入口、`build-stage-a`，Debug 为 `-O0 -g0`；后续会话改造使用当时的 `build`。各次记录保留原有测试期限，没有以生产重试或无限队列掩盖失败。

| 日期 / 阶段 | 验证范围与实际结果 | 关键覆盖或限制 |
|---|---|---|
| 2026-10-29 / A | Node、Agent、Proxy 构建；28 项相关 CTest 通过 | 闲置协议删除、主控连接生命周期、Master 快照来源拒绝；工作线程为 SCHED_OTHER、优先级 0；PooledBuffer / Frame 实测 32 / 80 字节。 |
| 2026-10-29 / B 最终追加验收 | 提交 e40d271；17 项相关回归首轮通过，162.30 秒；三个重点用例各连续 20 次通过，共 668.40 秒 | udp_session_routing 每次 4.43–4.47 秒，relay_integration 4.50–4.59 秒，relay_paths 24.36–24.53 秒；77 次执行均通过，早期无堆栈偶发失败仍未定位。 |
| 2026-10-30 / C | 三个生产目标构建；22 项相关回归通过，164.49 秒；简洁性复查后另 9 项通过，118.00 秒 | 2/3/8 节点事务、精简格式、重复/冲突 Prepare、错误身份/来源/阶段、未知 Commit/Close、迟到确认和真实回滚。 |
| 2026-10-30 / E | 14 项相关回归最终通过；后续缓冲精简另行增量验证 | 所有权、按实长计费、三跳双向空/1/257 字节 DATA、信用、FIN、限速取消；性能数据属于中间实现，见 E.3。 |
| 2026-10-31 / F | 三个生产目标构建；13 项相关回归通过 | 首包与空首包、建立期丢弃、100 建立并发和共享容量、多监听器/单多节点隔离、入出站 idle 续期、迟到 Ready、真实两端 Agent 与 Node 配对排空。未测吞吐或集群总预算。 |
| 2026-11-02 / D 广播修复 | 改前重编译复现 Generic broadcast was echoed back to its source；改后 13 项回归通过 | cluster_integration 1/1，20.49 秒；Node 组 7/7，52.29 秒；端到端组 5/5，28.07 秒。验证认证来源、Master 自单播/广播、单节点成员初始化、加入退出及 Master 重启。 |
| 2026-11-03 / H | 全量 52 项累计 51 通过、1 ICMP 跳过；TLS 基准 128 次、单轮完整性冒烟通过 | 双向 RPK、错钥/缺钥/X.509 回退拒绝、共享 TCP/TLS 容量、控制绑定、延迟绑定、跨主控、真实单/三节点 TLS、大响应半关闭和停止。旧 agent_cluster_control 在 Ready 前发业务，调整测试顺序后单独通过；不称作首轮全通过。 |
| 2026-11-03 至 04 / SessionTransfer | 完整 53 项中 52 通过、1 ICMP 跳过；初版 113.49 秒，多态接入后 112.82 秒 | 两个真实执行线程与 socket；每角色 1000 次重放、冲突接入、绑定原始错误、入口前取消、准备超时、延迟激活/转发、UDP 激活前丢弃及资源/计费回收。多态接入后 session_transfer、udp_session_routing 各连续 20 次通过。 |
| 2026-11-04 / 共享所有权审计 | 完整 53 项中 52 通过、1 ICMP 跳过，110.07 秒 | 未认证 Link 停机索引清空、协议弱引用释放、远端应答/取消/迟到通知、导出载荷晚于协议析构、计费移交及独占会话排空。 |
| 2026-11-04 / 控制职责收拢 | 完整构建；UDP 连续 40 次通过，178.07 秒；最终全量 52 通过、1 ICMP 跳过，114.41 秒 | 取消首因、启动前取消、会话析构及暂存计费释放；定位并修正测试异常路径的执行器销毁顺序和异步 UDP 统计断言。 |
| 2026-11-04 / UDP 安装回滚 | 分配失败注入通过；最终全量 52 通过、1 ICMP 跳过，111.86 秒 | 逐项注入 C++ 分配失败，确认 pair、bindings、UUID 回收且容量槽可再用；边界报文夹具补足接收缓冲后未新增 RcvbufErrors。 |
| 2026-11-04 / AsyncEvent | 全部目标构建；完整回归 52 通过、1 ICMP 跳过 | 原生广播、迟到等待、独立取消及通知/取消胜出顺序；独立探针验证通知后容量释放。未做分配失败注入。 |
| 2026-11-05 / 路径事务统一推进 | 全量 52 通过、1 ICMP 跳过，116.49 秒；删除旧 Link 等待能力后全量 115.24 秒 | 所有边并行启动、反序/重复 Ready、共享 Link 的单路径取消、立即失败、迟到消息不恢复、远端成功/失败各一次应答、membership/control 首因和实际事务清空。 |
| 2026-11-05 / 通知类型统一 | 全量 52 通过、1 ICMP 跳过，116.02 秒 | ProtocolEvent 直接使用 CtrlCommand；未启用的 flow/congestion 基准入口另行通过独立编译语法检查，不等同于运行基准。 |
| 2026-11-06 / 本地观察与关闭契约 | 六项重点回归通过，67.98 秒；最终全量 52 通过、1 ICMP 跳过，120.33 秒 | 本地失效先于路径释放、Master/Slave 多观察者、观察取消隔离、关闭提交失败、实际 10 秒上限与停机通知；node_shutdown 端口冲突后连续 20 次及全量复测通过。 |
| 2026-11-06 / 最终协议审视 | 三项协议回归通过，21.56 秒；完整构建及全量 52 通过、1 ICMP 跳过、0 失败，130.23 秒 | 包括低于已发送量的旧 CREDIT；保持格式、额度、期限、队列和任务排空语义。 |
| 2026-12-24 / Node 与 Agent 生命周期简化 | Linux AArch64 Debug 分组运行全部 59 项 CTest，59 项通过，0 跳过。业务基准程序通过语法检查。 | 覆盖部分启动失败、未启动时停止、停机期间迟到的 attach、请求号回绕、集群断线与重连。网络测试在隔离网络命名空间运行，包含真实 ICMP 探测。对象尺寸见 8.2.2。 |

原始覆盖主要由现有测试承担：公共协议组含 pooled_buffer、relay_protocol、relay_pair、token_bucket、async_event、tls_channel_mtls、tls_x509、tcp/tls/udp_relay、lnk_flow_receive/control 和 lnk_channel_flows；会话与集群组含 agent_session、forwarder、forwarder_messages、node_connection、session_transfer、node_relay_capacity、node_links、node_flows、node_shutdown、cluster_integration、udp_session_routing；完整路径组含 relay_integration、udp_relay_integration、relay_paths、agent_cluster、agent_cluster_control 和 proxy_relay_integration。测试入口与分组维护在 [测试目录](../test/README.md)。

后续重构继续遵循以下验收边界：真实 Agent 的端到端 TLS 不能由直接连 Node 的载体测试代替；控制绑定成功不能代替 X.509、服务确认和完整关闭校验；Flow 观察完成不能代替数据任务排空。计时器回归应驱动到实际条件满足，并使用独立测试保护期限，固定执行器轮次不能证明期限已触发。

### E.2 控制消息字节数与数量边界

#### E.2.1 Flow 事务载荷精简

2026-10-30，以生产发送及数据事件路径捕获的 2/3/8 节点事务为基础，补回旧字段重建对照，统一由 WireMessage::pack 编码。下表为固定节点名、地址、身份和诊断字符串下的 **CBOR 字节数，不含 4 字节长度头**，不是吞吐测量。

| 报文 | 2 节点：原 → 新 | 3 节点：原 → 新 | 8 节点：原 → 新 |
|---|---:|---:|---:|
| FlowPrepare | 216 → 216 | 242 → 242 | 372 → 372 |
| FlowPrepared | 239 → 143 | 265 → 143 | 395 → 143 |
| FlowCommit | 205 → 119 | 231 → 119 | 361 → 119 |
| FlowCommitted | 239 → 143 | 265 → 143 | 395 → 143 |
| FlowClose | 240 → 154 | 266 → 154 | 396 → 154 |
| FlowClosed | 246 → 139 | 272 → 139 | 402 → 139 |
| FlowError（Prepare 冲突） | 253 → 157 | 279 → 157 | 409 → 157 |

只有 Prepare 随路径增长；其余阶段仍受身份及诊断字符串长度影响。后续阶段删除 path/addresses/links、ttl_ms 回传和 committed 线上字段，并不减少协议阶段数。未知 Commit 忽略；未知 Close 仅在当前 Master 来源及完整身份通过后确认，不创建状态或历史缓存。

#### E.2.2 广播收敛与建流阶段数量

2026-11-02 广播修复后的消息数量由路由规则推导。N 为含 Master 的已加入节点总数；每跳完整 CtrlMessage 计一次，不计心跳、握手和分片，不是队列高水位实测。

| 场景 | 修改前 | 修改后 |
|---|---:|---:|
| Slave 一次拓扑查询及回复 | N + 1 | 2；10 节点时为 11 → 2 |
| Master 本地拓扑查询 | 0 | 0 |
| Slave 普通广播 | N 次跨节点传输，含回送 | N − 1 次 |
| Master 普通广播 | N − 1 次跨节点传输及一次本机派发 | 跨节点数不变，省去本机派发 |
| 成员表一次发布 | N − 1 次跨节点传输，本机依赖回送 | 网络数量不变，本机显式定向应用 |

每条新邻接 Link 的 Prepare/Prepared/Connect/Ready 各双端一条，共 8 条阶段消息；P 节点 Flow 的 Prepare/Prepared、Commit/Committed、Close/Closed 共 6P 条。复用已有 Link 不支付前者；远端入口另有 Open/Opened/CloseRequest，流式每端另有一次 control attach。此口径包含本机提交，不等于跨节点传输次数或瞬时排队量，也不含全部 Agent/peer 协调。

### E.3 缓冲优化的中间版本对照

2026-10-30 的 E 批次曾采用 TCP 直接读入 32 KiB 池块、短读后保留分配容量的实现。当时控制域到传输域的 B 批次投递次数也仅为中间状态：单跳 5 → 4，多跳每端 6 → 5，协议域绑定 1 次不变。普通继承后的 TCP LocalPair/RemotePair 为 696/616 字节，UDP 为 688/560 字节，均较原实现增加 8 字节；没有据此宣称吞吐改善。

**以下缓冲数据仅适用于当时 E 批次实现。** 后续已改成复用堆读取缓冲并按实际长度复制入池，再删除截短接口；H 又取消 Node 的 TLS 解帧。下表不能用于估算当前入口的吞吐或尺寸。保留它是为说明“减少入口复制”与“短读持有大池块”的取舍，防止重复采用已放弃的优化。

当时实验使用 GNU 14.2.0、Debug（-O0 -g0）、本机回环单线程、基线 90c319f；不计 TLS 握手和 Flow 安装，终点本地消费以隔离入口开销。小包为 2048 次 64 B 顺序交互；大流量及慢端为 256 × 65467 B，慢端用生产 TokenBucket 限为 8 MiB/s。前后交替各三次取中位数，窗口与 RSS 每 1 ms 采样。

| 对象 | 修改前 → 当时 E 实现（字节） |
|---|---:|
| TCP read_remote_pair 实际协程分配 | 65760 → 336 |
| TLS read_remote_pair 实际协程分配 | 65728 → 304 |
| PooledBuffer | 32 → 40 |
| Frame | 80 → 88，仍在 128 字节管理预算内 |

“池申请”为载荷调用次数，“上游申请”为标准池向 new_delete_resource 申请的次数，含元数据。“持有峰值”为在用载荷请求字节与入口协程分配之和，不含池缓存、其他协程、TLS 或内核内存。删除的复制仅统计入口数组到池的 memcpy。

| 场景 | 池申请次数（前 → 后） | 上游申请次数（前 → 后） | 删除的入口复制字节 | 持有峰值 KiB（前 → 后） |
|---|---:|---:|---:|---:|
| TCP 64 B 小包 | 2048 → 2049 | 6 → 6 | 131072 | 64.3 → 64.3 |
| TCP 连续大流量 | 298 → 529 | 12 → 6 | 16759552 | 424.2 → 352.3 |
| TCP 慢接收端 | 352 → 529 | 10 → 6 | 16759552 | 436.2 → 352.3 |
| TLS 64 B 小包 | 2048 → 2048 | 6 → 6 | 131072 | 64.2 → 0.4 |
| TLS 连续大流量 | 256 → 256 | 6 → 6 | 16759552 | 128.1 → 128.2 |
| TLS 慢接收端 | 256 → 256 | 6 → 6 | 16759552 | 447.8 → 383.9 |

| 场景 | 吞吐 Mbit/s（前 → 后） | RSS KiB（前 → 后） | 窗口采样峰值字节（前 → 后） | 池上游保留 KiB（前 → 后） |
|---|---:|---:|---:|---:|
| TCP 64 B 小包 | 6.32 → 6.51 | 10848 → 10848 | 384 → 32896 | 2.4 → 481.5 |
| TCP 连续大流量 | 224.08 → 211.83 | 11600 → 11216 | 295552 → 296064 | 1742.1 → 481.5 |
| TCP 慢接收端 | 51.73 → 48.04 | 11536 → 11216 | 312320 → 296192 | 1681.9 → 481.5 |
| TLS 64 B 小包 | 4.41 → 4.74 | 12352 → 12416 | 384 → 384 | 2.4 → 2.4 |
| TLS 连续大流量 | 207.56 → 199.92 | 12576 → 12640 | 128 → 128 | 961.5 → 961.5 |
| TLS 慢接收端 | 51.94 → 48.57 | 12896 → 12912 | 262784 → 262784 | 961.5 → 961.5 |

TCP 从约 64 KiB 分块改为 32 KiB 后申请与交接增多，大流量 Debug 吞吐约下降 5.5%；小包池保留量由约 2.4 KiB 升至 481.5 KiB，不能隐藏在协程帧收益中。所有对照验证字节完整，窗口采样未超过 320 KiB 加 FIN 的 128 字节，停止后在用载荷和窗口归零；节点级池保留高水位缓存不等于载荷泄漏。

当时另有单节点 TLS 的 1024 次、三轮中位数对照：TCP↔TLS 在 TLS 1.2 下为 1930.20 → 1826.56 Mbit/s、TLS 1.3 下为 1797.11 → 1819.12；现已删除的 TLS↔TLS 路径分别为 1113.65 → 1133.93、1102.22 → 1097.38。方向与版本均有波动，不证明消除复制必然提升吞吐。三节点十 Flow 的不限速及 100 → 10 → 100 Mbit/s 背压检查仅验证底层发送接收相等与排空，不含 Agent 接入。

最终选择按实际长度入池后，64 字节小包恢复为 384 字节窗口占额；PooledBuffer/Frame 恢复 32/80 字节，移除 truncate/capacity/memory_charge。该最终选择没有重跑同条件吞吐对照。历史原始数据曾位于 `build-stage-a/benchmark/results/stage-e/`，不保证该本机目录随仓库保存。

### E.4 AsyncEvent 同条件微基准与实现取舍

2026-11-04 的最终复评采用 AArch64、GCC/libstdc++、C++20、`-O2 -DNDEBUG`、vendored Asio 1.38.2、单 io_context(1)。基线保存修改前完整实现，生产优化版直接包含仓库头文件；共享 channel.close 原型同样消除默认容器空分配，避免不对等比较。

各组预热后计时五次取中位数，计时关闭分配计数；分配统计另跑三次取中位数。完整轮次包含创建、协程登记、通知/取消、恢复、销毁和公共脚手架，**不是单次 notify_all 的耗时或应用吞吐**。

| 广播完整轮次 | 优化前 | 生产两项优化后 | 同容器优化的共享 channel.close 原型 |
|---|---:|---:|---:|
| 1 等待者 | 1.96 µs | 1.88 µs | 1.86 µs |
| 8 等待者 | 9.85 µs | 9.61 µs | 9.20 µs |
| 64 等待者 | 83.94 µs | 77.88 µs | 72.79 µs |
| 512 等待者 | 0.924 ms | 0.712 ms | 0.642 ms |

| 独立取消完整轮次 | 优化前 | 生产两项优化后 | 同容器优化的共享 channel.close 原型 |
|---|---:|---:|---:|
| 1 等待者 | 2.05 µs | 1.99 µs | 1.96 µs |
| 512 等待者 | 1.390 ms | 1.029 ms | 1.318 ms |

| 广播完整轮次分配请求 | 优化前 | 生产两项优化后 | 同容器优化的共享 channel.close 原型 |
|---|---:|---:|---:|
| 1 等待者 | 6 次 / 1408 字节 | 4 次 / 840 字节 | 3 次 / 832 字节 |
| 512 等待者 | 3593 次 / 962120 字节 | 2569 次 / 638600 字节 | 2559 次 / 540480 字节 |

已通知快路约为 53 → 52 ns，预热后均未观测到新堆分配请求。生产事件本体仍为 88 字节、构造零堆分配；真正挂起的每个等待者减少两次空容器分配。通知后存活事件原先在 1/512 等待者下保留 8/4096 字节 vector 容量，优化后归零。单等待者 notify_all 本身约为 0.257 → 0.265 µs，释放容量只是把工作从析构移到通知阶段，不保证单次通知更快。

共享 channel 原型的结论亦需保留修正：默认 deque 原型本体 232 字节、另两次申请 568 字节，约 800 字节常驻估算只适用于旧原型；配置相同容器后本体为 176 字节、预热构造零堆分配。此时单等待者完整成本接近，高扇出广播仍有简化空间，不能再以旧常驻开销否定该方案。原生 cancel_by_key 和生产版 std::erase 都可能在大量分别取消时累计 `O(W²)`，成本发生阶段不同；尚无应用采样证明这些一次性通知限制稳态吞吐，因此保留当前两项局部优化。

生产与候选均验证广播、幂等、迟到等待、独立取消、先通知后取消及同执行器内先提交取消后通知的胜出语义。没有采用改变剩余通知顺序的下标交换注销，也未引入自定义 awaiter 或通用通知框架。SharedLink 的旧完成事件随后删除，原来对其高扇出的优化建议不再构成生产需求。

复现文件曾位于 `/tmp/relayweave_async_event_after_bench.cpp`、`/tmp/relayweave_async_event_after_measure.py`、`/tmp/relayweave_async_event_after_timing_median.csv`、`/tmp/relayweave_async_event_after_allocations_median.csv` 和 `/tmp/relayweave_async_event_retention.cpp`；回归日志曾位于 `/tmp/relayweave_async_event_ctest.log`。这些是当时环境的临时证据路径，不是仓库交付物。

### E.5 历史异常、已定位原因与证据范围

1. **早期 B 批次偶发失败**：udp_session_routing 段错误、relay_paths 等待取消、relay_integration 总超时/心跳超时均曾出现；调试和最终重复验收未再复现，但原始无堆栈案例没有已确认根因，不能因后续通过标为已修复。
2. **2026-11-04 UDP 测试异常路径**：第 18 次重复取得 core，发现失败清理先停执行器，使持有 Node 的处理器在 control_io 析构期间释放 NodeMetrics，访问已析构的 UDP 定时器服务。修正为成功/失败都先 server->stop，再等待线程退出；第 37 次正常暴露原始断言：UDP TX payload bytes were counted incorrectly。客户端收到数据与服务端发送完成计数跨执行域无先后保证，改为同一绝对期限内观察精确计数，超预期立即失败，未增加固定 sleep，也未修改生产统计时机。最终连续 40 次通过，仅解释此次有堆栈复现。
3. **并行 UDP 边界报文接收超时**：记录到一次内核 RcvbufErrors，与多组约 64 KiB 报文排队相符；测试夹具按四个最大报文配置接收缓冲，并补充服务/方向/报文类别诊断。最终完整回归无新增该计数，生产 UDP 缓冲与尾丢弃语义保持原样。
4. **监听端口冲突**：E 批次 relay_paths 与 2026-11-06 node_shutdown 曾因 bind: Address already in use 失败，后续原样复测通过；未增加生产监听重试或延长测试期限，不能据此认定端口竞争根因已消除。
5. **2026-11-06 并行 relay_paths 超时**：首次等 relay.error 触发测试端 4 秒接收上限；单独复跑及与 cluster_integration 原组合并行两轮通过，根因未确认，原失败保留，不改生产或测试期限。
6. **环境与夹具问题**：缺少原始 ICMP socket 权限时 probe_integration 按规则跳过；测试夹具漏填监听地址曾导致 Node 构造失败，补齐后相关用例重建复验通过。跳过不能计为协议探测通过，修正夹具后的累计成功不能改写成首次全绿。

会话异常证据曾位于 `/tmp/relayweave_udp_debug/backtrace_full.txt`、`clean_37.log` 及 `/tmp/relayweave_session_refactor_*` 日志；2026-11-06 的构建、首轮失败、复测与最终完整回归曾位于 `/tmp/relayweave-nodelink-review/`，最终协议记录为 `protocol-audit-build.log`、`protocol-audit-core-tests.log`、`protocol-audit-full-ctest.log`。临时文件未作为长期依赖；复核时以源码符号、现有测试和可重新执行的构建为准。
