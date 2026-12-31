# Agent 传输线程拆分设计与实施计划

**实施记录 · 2026-12-29 · 基线 `93b283d`（1.1.0）· 项目版本 1.1.1**

**升级要求**　1.1.1 与 1.1.0 的中继控制报文不兼容，相关 Node、发布 Agent 和消费 Agent 须成组升级或回退。证书、配置格式和业务限速保持不变。参见[本地性能对照与验证范围](Agent传输线程拆分实测.md)。

采用方案 A。每个 Agent 进程保留一份配置、一个设备身份和一条主控连接，将 `agent-transfer` 拆成 `agent-tcp` 和 `agent-udp` 两个工作线程。会话从创建到回收都归所属传输线程。Node 在五种中继消息中统一携带 `protocol`，控制线程据此只投递一次。

**本轮范围。** 先拆分传输线程并调大 UDP 默认接收缓冲，分别验证两项改动的收益。未命中的 `relay.opened` 直接忽略，沿用已有超时清理。Agent 将 1000 个会话名额按 TCP/TLS 750 个、UDP/DTLS 250 个固定分配。[第 8 节](#8-待讨论事项)只保留待确认的性能验收门槛。证书相关调整放在最后另议。

## 1. 审查要点

| 编号 | 拟定决策 | 直接影响 |
|---|---|---|
| D1 | 每个工作线程独占一个单线程 `io_context`。主线程继续处理信号和退出 | TCP/TLS 与 UDP/DTLS 分开调度，两个传输线程各自持有会话 |
| D2 | `AgentSession` 保留公共生命周期，派生 `StreamSession` 与 `DatagramSession`。`Forwarder` 同步拆分 | 公共逻辑只维护一份，监听器、socket、定时器和可变索引各归其主 |
| D3 | 五种 Node → Agent 中继消息必填完整业务协议。缺失或非法的分发字段按主控协议错误处理 | 不设控制侧 UUID 分发表，不双投，不按请求号奇偶分流。Node 和 Agent 同步升级，无兼容分支 |
| D4 | 同一 Agent 内共享业务请求号。TCP/TLS 上限 750 条，UDP/DTLS 上限 250 条，UDP Consumer 同时建流上限仍为 100 | 每个 Forwarder 独立计数，Producer 和 Consumer 共享所属传输类型的名额 |
| D5 | 保持现有证书、限速和转发语义，分别验证线程隔离与 UDP 缓冲调整 | 比较线程模型时固定缓冲，比较缓冲时固定线程模型，最后验证组合效果 |
| D6 | 用 `control_generation` 隔离主控重连前后的事件。吊销策略由控制侧持久化，两个传输线程分别确认 | 旧会话排空不影响新会话。两侧完成策略同步后主控才可用 |
| D7 | UDP 接收缓冲按每个 socket 申请，**Node 2 MiB、Agent 512 KiB** | 覆盖 Node 业务和 NodeLink 共享端口，以及 Agent 的监听、传输和目标 socket。Linux 回读上限与 512 MiB 预算见第 2.3 节 |

## 2. 要解决的问题

### 2.1 混合负载下的丢包

目标云机按双核 Xeon E5、总内存 1 GiB、业务可用约 512 MiB 考虑。服务数通常为几十到两百个。单个 SOCKS5 或 HTTP 代理可能同时承载几十条连接，UDP 则以少量高流量关联为主。容量评估要分别记录服务数、活跃中继数、建连速率、包速率和带宽。

基线只启动一个业务传输线程。原 `AgentSession::run()` 在该线程执行 TLS 握手、服务确认、TCP 转发和 UDP 收发。短时间集中建连时，UDP 收包协程可能迟迟得不到执行，内核接收队列已经溢出，整机平均 CPU 仍有余量。

[混合负载实测](RelayWeave云端性能评估与优化建议.md)使用 200 个服务、100 条常驻 TLS 代理隧道，SOCKS5 和 HTTP CONNECT 各占一半。两个 UDP 关联合计 60 Mbps，代理合计 40 Mbps，UDP 每包 1400 B。无额外出口整形，短连接目标每秒 60 条，分五批发起，持续 6 秒。

| 对照组 | 每轮实际完成的短连接 | UDP 丢包率 | UDP 单向交付 p95 |
|---|---:|---:|---:|
| 1.1.0 基线单传输线程 | 348、360 | 29.99%～36.21% | 88.3～95.6 ms |
| 仅在实验版 Node 增大接收缓冲 | 360 | 24.91% | 85.7 ms |
| 两端各拆出独立 UDP Agent 进程 | 360、360 | 0～0.22% | 4.7～8.1 ms |
| 两端拆出 UDP Agent，且增大 Node 接收缓冲 | 360 | 0 | 6.0 ms |
| 单进程双传输线程，系统默认缓冲（后续五轮） | 每轮 360 | 0 | 0.530～1.396 ms |
| 单进程双传输线程，调大缓冲（后续五轮） | 每轮 360 | 0 | 0.580～0.823 ms |
| 最终 Release 独立复核（另五轮） | 每轮 360 | 0 | 0.549～1.410 ms |

前四行来自早期可行性实验。后续两组分别列出每轮 p95 的最小值和最大值，最终 Release 又单独复核五轮。各批次的基线波动不同，计算改善幅度时请使用[同批次交替对照](Agent传输线程拆分实测.md#60-条短连接每秒)。

早期基线首轮共丢 11,638 个包，其中发布 Agent 丢 8,527，消费 Agent 丢 1,851，Node 丢 1,260。独立进程对照中，服务端多用约 11 MiB RSS，常驻代理交付 p95 仍为 74～84 ms。该实验同时拆开了执行器、主控连接和进程资源，能支持两端都做调度隔离，无法据此承诺单进程拆线程后的丢包率或内存节省量。

现有数据来自 Cortex-A76 本机绑核实验，未施加 512 MiB 硬限制。传输线程调度延迟、握手计算开销和内核收包队列余量对丢包的影响仍需分开验证。拆分可让已有 UDP/DTLS 流量独立于 TCP/TLS 事件循环，DTLS 新建仍占用 `agent-udp`。两类业务继续共享 CPU、出口和主控连接。

### 2.2 握手对调度的影响

[业务 TLS/DTLS 上下文](../protocol/src/tls_channel.cpp#L433)关闭会话缓存和 Ticket。[TLS 异步握手](../agent/src/stream_session.cpp#L79)等待网络时可让出执行器，签名、验签等计算仍占用调用线程。[DTLS 握手](../protocol/src/dtls_channel.cpp#L197)也在所属执行器上推进。因此需要测量 TLS 和 DTLS 突发建连期间各线程实际的调度延迟。每批 12 条连接的累计计算量不能直接换算成事件循环连续停顿时间。

本轮所有对照沿用同一套现有证书。签发算法、换证和密钥交换组均放到第 9 节最后讨论，不影响线程拆分与缓冲调整的验收。

### 2.3 UDP 接收缓冲与内存预算

**已确定的默认值。** Node 每个 UDP 接收 socket 申请 **2 MiB**（2,097,152 B），Agent 每个 UDP 接收 socket 申请 **512 KiB**（524,288 B）。这两个数均为传给 `setsockopt(SO_RCVBUF)` 的值，适用于 UDP 和 DTLS 底层收包。TCP 和 UDP 发送缓冲保持现状。

#### 2.3.1 适用的 socket

| 模块与创建位置 | 数量与用途 | 每个 socket 申请值 | Linux 正常回读上限 |
|---|---|---:|---:|
| Node [DatagramMgr](../node/src/datagram_mgr.cpp#L107) | 一个共享业务端口，汇聚各 Agent 的数据报 | 2 MiB | 4 MiB |
| Node [LnkChannel](../protocol/src/lnk_channel.cpp#L91) | 一个独立的 NodeLink UDP 端口，汇聚跨节点流量 | 2 MiB | 4 MiB |
| 消费 Agent [listener_socket](../agent/src/datagram_forwarder.cpp#L34) | 每个 UDP/DTLS 转发配置一个，接收本地客户端数据 | 512 KiB | 1 MiB |
| 两端 Agent [transfer](../agent/src/datagram_session.cpp#L98) | 每端每条关联一个，接收 Node 转发的数据 | 512 KiB | 1 MiB |
| 发布 Agent [target](../agent/src/datagram_session.cpp#L80) | 每条关联一个，接收目标服务的回复 | 512 KiB | 1 MiB |

Node 的两个共享端口承接多条流，缓冲总量不随中继数增加。Agent 的关联 socket 随活跃客户端增加，因此采用较小的单个上限。[混合压测的主要流量](../benchmark/cloud_mix.py#L382)从目标服务发往客户端，依次由发布 Agent 的 `target`、Node 的共享业务 socket 和消费 Agent 的 `transfer` 接收。只调大消费端监听器无法覆盖这个方向。

#### 2.3.2 Linux 记账和本机实测

Linux 按排队数据包及其管理开销计入接收内存，设置上限时不会一次性占用全部空间。显式申请值受 `net.core.rmem_max` 限制，内核通常将获准值加倍后作为队列上限，`getsockopt(SO_RCVBUF)` 返回该上限。上表假设申请未被截小。排查时用 `ss -u -a -m` 区分 `r`（当前接收内存）和 `rb`（接收上限）。参见 [socket(7)](https://man7.org/linux/man-pages/man7/socket.7.html)、[Linux UDP 入队与释放](https://github.com/torvalds/linux/blob/v6.18/net/ipv4/udp.c#L1531-L1674)和 [ss(8)](https://manpages.debian.org/trixie/iproute2/ss.8.en.html)。

本机 Linux 6.18 回环测试中，接收端暂停读取，发送固定大小的数据报直到首次丢包，再排空队列。各档空闲时接收内存记账均为 0，积压 32 个 1400 B 包时均为 72 KiB，排空后回到 0。socket 对象自身仍有开销。每个 1400 B 包约记账 2304 B，每个 256 B 包约记账 960 B。

| 申请值 | 内核回读值 | 1400 B 可排队包数 | 60 Mbps 折算时间 | 256 B 可排队包数 | 60 Mbps 折算时间 |
|---|---:|---:|---:|---:|---:|
| 本机系统默认，未显式设置 | 208 KiB | 92 | 17.2 ms | 221 | 7.5 ms |
| Agent 512 KiB | 1 MiB | 455 | 84.9 ms | 1,092 | 37.3 ms |
| Node 2 MiB | 4 MiB | 1,820 | 339.7 ms | 4,369 | 149.1 ms |

折算时间按“实测包数 × 单包载荷字节 × 8 ÷ 单个 socket 的载荷速率”计算，表示从空队列开始完全停读时的容量。以 60 Mbps、1400 B 包为例，停读 50 ms 约积压 603 KiB 接收内存，Agent 的 1 MiB 上限可容纳这次突发。小包开销占比更高，需另测。持续过载时扩大队列可能增加尾延迟，验收须同时看丢包和时延。

[历史混合负载](RelayWeave云端性能评估与优化建议.md#L57)仅给 Node 业务 socket 申请 4 MiB 时，Node 当轮未丢包，两端 Agent 仍共丢 8,008 包。该实验与上表的单 socket 回环测量用途不同。**Node 2 MiB、Agent 512 KiB 的组合仍需完整链路和 E5 真机验证。**

#### 2.3.3 512 MiB 预算下的积压风险

按一台云机部署一个 Node、一个发布 Agent 和 Proxy，消费 Agent 位于其他机器，两条 Node 共享接收队列均计入。若发布侧有 N 条活跃 UDP/DTLS 关联，接收队列上限合计约为 `(8 + 2 × N) MiB`。若消费端也在本机，每个监听器和每条消费关联还要各加 1 MiB 的队列上限。

| 发布侧关联数 | Node 两个共享队列 | 发布 Agent 的关联队列 | 全部积满时合计 | 占 512 MiB |
|---:|---:|---:|---:|---:|
| 2 | 8 MiB | 4 MiB | 12 MiB | 2.3% |
| 10 | 8 MiB | 20 MiB | 28 MiB | 5.5% |
| 20 | 8 MiB | 40 MiB | 48 MiB | 9.4% |
| 100 | 8 MiB | 200 MiB | 208 MiB | 40.6% |
| 128 | 8 MiB | 256 MiB | 264 MiB | 51.6% |

[200 条代理隧道、32 条慢读的快照](RelayWeave云端性能评估与优化建议.md#L40)中，服务端 RSS 约 98.3 MiB，socket 内存估算约 170.3 MiB。再按 20 条发布关联的 48 MiB 接收上限粗算，合计约 317 MiB。快照可能已含少量 UDP 队列，且未覆盖全部内核开销。该估算仅用于判断压力，不能据此承诺剩余可用内存。

首版按上述两档固定默认值执行，不引入动态缓冲分配或额外的全局缓冲租约。若单机长期出现几十至上百条活跃 UDP 关联，应结合慢读和队列峰值重新评估总内存风险。

## 3. 线程、对象和数据归属

```mermaid
flowchart TB
    N["Node"] <-->|"一条主控连接"| C["agent-control<br/>NodeConnection · AgentControl · AgentRouting"]
    C -->|"tcp / tls"| T["agent-tcp<br/>StreamForwarder → StreamSession"]
    C -->|"udp / dtls"| U["agent-udp<br/>DatagramForwarder → DatagramSession"]
    T -.->|"选路与中继请求"| C
    U -.->|"选路与中继请求"| C
    T <-->|"流式业务数据"| NT["Node TCP 端口"]
    U <-->|"数据报与接入重试"| NU["Node UDP 端口"]
```

| 所有者 | 持有的状态与职责 |
|---|---|
| `RelayAgent` | 只读配置、控制模块、两个 Forwarder 和共享的业务请求号计数器。对象存活到三个工作线程全部退出 |
| `agent-control` | 主控连接及代次、心跳重连、注册发现、拓扑、选路、路径探测、吊销策略持久化和双方确认、消息分发。无业务会话指针或分发表 |
| `agent-tcp` | 流式监听器、业务 TLS 上下文、TCP/TLS 会话、请求与端点索引 |
| `agent-udp` | UDP 监听器、DTLS 上下文、UDP/DTLS 会话、请求与端点索引、客户端关联表、建流计数和一个空闲扫描定时器 |

**与 Node 的共通点。** [NodeSession](../node/src/node_session.cpp#L25) 在创建时选择 `StreamPipeline` 或 `DatagramMgr`。[SessionTransfer](../node/src/node_session.cpp#L605) 统一编排资源准备、激活、转发和释放。Agent 借用这种阶段划分。Node 需要在控制线程协调两端及跨节点 Flow，Agent 只处理本端。方案 A 把会话主协程留在所属传输线程，省去每阶段往返控制线程的等待，也无需为两端抽出共同的会话基类。

会话经所属 Forwarder 的宿主引用 `owner.agent` 调用 [select_relay()](../agent/src/relay_agent.cpp#L305)、`recheck_service()` 和 `service_failed()`。跨线程投递由 `RelayAgent` 完成。控制通知按同一主控连接的接收顺序投递，消息参数随任务移动，控制路由保留弱引用。每个协程、socket 和定时器从创建开始绑定所属执行器。数据转发不跨线程逐包投递，不给会话表增加共享锁。

## 4. 控制协议和精确分发

### 4.1 消息约定

五种消息的 `params.protocol` 必填，取值为 `tcp`、`tls`、`udp`、`dtls`。单跳与多跳都传递完整业务协议，多跳仍可在 NodeLink 内选择 TCP 或 UDP 载体。保留 `node_id`、各消息原有字段、票据及分片协商信息。`control_generation` 仅在 Agent 进程内传递。Agent → Node 的 `relay.cancel` 和 Node 间的 `relay.peer.*` 均维持原约定。

下表的“端点”指 `(control_generation, node_id, uuid)`。按 `request_id` 查找时，也必须核对主控代次、业务 Node 和 Consumer 角色。

| Node → Agent | 基线 → 提案 | 选中传输线程后的处理 |
|---|---|---|
| `relay.offer` | 已带协议，继续必填 | 按服务和完整协议核对发布配置，按端点和 Producer 角色去重，创建发布会话 |
| `relay.opened` | 新增必填协议 | 按 `request_id` 找 Consumer，核对完整协议及多跳 `epoch`，校验端点后建立索引。未命中直接忽略，不补发 Cancel |
| `relay.ready` | 新增必填协议 | 按端点和完整协议唤醒所有匹配且未取消的角色。数据报先激活协商参数，再标记隧道就绪 |
| `relay.closed` | 新增必填协议 | 按端点和完整协议传递终止确认与原因，保留流式正常结束时的本地排空行为 |
| `relay.error` | 所有失败路径必填 | 按 `request_id` 和完整协议匹配 Consumer。即使服务协议不匹配，Node 也回显原请求协议。保留服务失效与重新发现逻辑 |

例如，Node 发来的正常关闭通知可表示为

```json
{
  "command": "relay.closed",
  "params": {
    "node_id": "node-b",
    "protocol": "udp",
    "uuid": 5002,
    "reason": "peer disconnected"
  }
}
```

### 4.2 Node 发送路径

1. 在 [AttachInfo::to_params()](../node/src/node_common.cpp#L7) 统一输出 `protocol`，覆盖单跳和多跳的 Opened、Offer，删除重复写入。
2. 在 `NodeSession` 提供构造 `uuid` 和 `protocol` 的公共方法，供[单跳](../node/src/node_session.cpp#L268)与[多跳](../node/src/node_session.cpp#L572)的 Ready、Closed 使用。各自追加 UDP 限制、`stage` 和 `reason`，保持原有通知时机和接收方。
3. [send_relay_error()](../node/src/relay_node.cpp#L813) 无条件写入原请求的协议。单独覆盖[入口不可用的直接回复](../node/src/relay_node.cpp#L451)，该分支绕过通用函数，须在转发前解析原始 `relay.open` 的协议。跨节点转发继续保留实际业务 `node_id`。
4. Agent 与所有相关 Node 作为同一协议版本交付。无旧字段推断和兼容分支。回退时整组恢复到同一基线版本。

### 4.3 Agent 接收路径

1. [AgentControl](../agent/src/agent_control.cpp#L452) 先校验 `node_id`，用 `config::required_protocol()` 解析一次完整协议并保留命令名。必要字段校验完成后才能更新服务位置或触发重新发现。
2. [is_datagram()](../protocol/inc/message.h#L46) 只决定投递方向。`tcp/tls` 进入 `StreamForwarder`，`udp/dtls` 进入 `DatagramForwarder`。把已解析协议、原主控路由和消息参数一起传递。
3. 传输线程按第 4.1 节核对会话身份和完整协议。同线程的 `tcp` 与 `tls`、`udp` 与 `dtls` 也不能互相匹配。Opened 后仍可能按请求号收到 Error。已就绪的单跳 TCP/TLS 可直接以数据流结束，回收不依赖 Closed。
4. 同一 Agent 可同时承担同一条单跳中继的两个角色。保留 [endpoints_ 的一对多匹配](../agent/src/forwarder.cpp#L202)。一次 Ready 只投一个线程，该线程唤醒两个本地会话。回收时只删除当前会话持有的表项。

首次发现、重新发现、节点迁移和服务失效按 `ServiceKey` 定向通知，`service.result` 继续在控制线程处理。同一节点承载多个服务时，控制线程按查询发出顺序确认最新探测地址，保留各服务独立的待答请求和冷却时间。只改变地址时更新探测目标，不向传输线程重复投递。主控断开、拓扑变更和吊销策略更新需要通知两个传输线程。所有单会话消息均禁止猜测协议或向另一线程重投。

### 4.4 异常处理边界

[NodeConnection 的接收循环](../agent/src/node_connection.cpp#L87)会在控制消息处理抛出未捕获的异常时断开当前连接。明确区分无法分发的协议错误和已能定位的单会话错误，避免已知端点无响应，也避免单个业务参数错误中断所有中继。

| 情况 | 处理规则 |
|---|---|
| 五种消息中任一条缺少 `protocol`、取值非法，或 `node_id` 缺失、类型错误、为空 | 记录命令及错误字段，断开主控，按该代连接断开流程取消中继并重连 |
| Offer 可分发且 UUID 有效，但服务不存在、协议不符或票据等参数非法 | 及时回复 [`relay.reject`](../agent/src/forwarder.cpp#L232)。无有效 UUID 时记录并丢弃，不猜测端点 |
| Opened 已匹配有效 Consumer 和协议，但端点校验失败 | 只终止该请求。尚未安装端点时按 `request_id` 发送 Cancel |
| 已定位会话但完整协议冲突 | 记录并拒绝推进状态，不用冲突消息取消会话 |
| 身份和协议已匹配，Ready、Closed 或 Error 业务载荷非法 | 仅终止对应会话，保留首次原因，校验完成前不提交就绪或终止状态 |
| 已取消会话收到同代且匹配的通知 | 不允许 Ready 重新激活。仍接收 [Closed / Error 终止确认](../agent/src/agent_session.cpp#L155)，避免重复取消 |
| Opened 找不到对应 Consumer，或请求号缺失、格式错误 | 直接忽略，不补发 `relay.cancel`，不增加计数、索引或定时器 |

[未命中时直接返回](../agent/src/forwarder.cpp#L182)。无须区分迟到和跨线程误投，也不向另一线程查询。尚在等待的请求沿用原建立期限，已提交的 Consumer 等待端点超时后走[按请求号取消的清理流程](../agent/src/agent_session.cpp#L332)，并按[服务发现流程](RelayWeave设计.md#322-节点地址发布与-agent-服务发现全流程)合并复核原节点。取消未生效时，Node 仍可按已有建立超时回收残留端点。

### 4.5 主控重连与旧会话排空

基线的 Offer 去重只检查 `(node_id, uuid)` 下是否有 Producer。旧主控断开后，已取消会话可能尚未退出索引。若重连后同一 Node 复用了 UUID，旧会话会挡住新 Offer。

- `NodeConnection` 为每次成功识别的主控分配单调递增的 `std::uint64_t control_generation`。`ServerRoute`、选路结果、会话绑定、服务位置更新和断开通知均携带原代次。保留通道弱引用管理生存期，发回控制消息前检查原连接仍有效。
- 主控断开时，两个 Forwarder 只清理对应代次的服务位置和会话。新连接就绪后，旧代次的异步结果、通知和断开回调不得影响新连接。
- 按第 4.1 节的端点键区分不同代次、不同 Node 的同号 UUID。旧会话收尾还要核对索引值确实指向自身。代次仅表示 Agent 主控连接的更替，多跳选路仍独立验证拓扑 `epoch`。

## 5. 类的改造边界

### 5.1 一条公共主流程

保留 [AgentSession::run()](../agent/src/agent_session.cpp#L237) 为非虚主协程，统一处理阶段、异常和收尾。两个派生类直接持有具体资源，移除原 `variant`，由 [StreamSession](../agent/inc/stream_session.h) 和 [DatagramSession](../agent/inc/datagram_session.h) 分别持有对应资源。只在接入、激活、建立业务、转发入口和关闭等阶段调用协议专用方法，逐包循环留在具体实现中。

主流程在派生对象仍完整时调用关闭钩子。基类的[虚析构函数](../agent/src/agent_session.cpp#L32)只归还会话名额。两种会话复用基类的 `owner`，只在访问专用接口时用 `static_cast` 转回对应的转发器类型。构造函数保留 `StreamForwarder&` 或 `DatagramForwarder&` 形参，由[编译期断言](../test/agent/agent_session_test.cpp#L37)检查两个角色均拒绝错误的转发器类型。宿主存活到所属会话和挂起操作排空。

| 阶段 | `AgentSession` 公共职责 | `StreamSession` | `DatagramSession` |
|---|---|---|---|
| Opening | 保存服务、角色、请求号和建立截止时间。Consumer 选路并发送 Open，随即释放完整路径。Producer 接收 Offer | 接收已连接的本地 TCP socket 或借用目标配置 | Consumer 保存监听器编号、来源端点和首包，Producer 借用目标配置 |
| 安装端点与接入 | 校验 Node 地址、端口、UUID、票据及路径。所有步骤共用原始截止时间 | 连接 Node，读取 `connection_id`，经主控发送 Attach | 校验 `session_id`，配置分片，探测路径 MTU。经 UDP 发送 Attach，未就绪时每 500 ms 重试，受原截止时间限制 |
| TunnelReady | 处理 Ready，激活成功后唤醒等待者。此时中继通道可用，业务认证可能还未结束 | 完成流式接入 | 读取 `UdpLimits`，激活 `UdpChannel`，保留单跳和多跳载荷上限 |
| 业务建立 | 共用 [authorize()](../agent/src/agent_session.cpp#L369)，处理角色、允许名单、对端身份、吊销及证书到期 | TLS 握手、服务名校验、连接本地 TCP 目标和业务确认 | DTLS 握手、服务校验、连接本地 UDP 目标和业务确认 |
| Ready 与转发 | 检查取消和期限，标记就绪并记录建立日志 | 复用 `relay_tcp` 和 `relay_tls`，维护半关闭与排空 | 释放建流名额，先发送首包。复用 `UdpChannel`、`DtlsChannel`、`relay_udp_connected`，更新活动时间 |
| 关闭 | 保留首次原因，取消公共定时器，按角色、阶段和端点状态决定 Reject 或 Cancel，避免重复通知 | 正常 TLS 关闭与底层 EOF 检查。正常流结束允许读完剩余数据，强制取消关闭实际持有的 socket | 取消解析与收发，关闭会话 socket，移除来源关联。单条会话不能关闭共享监听器 |

保留两项关键语义。普通 TCP/UDP 的 Producer 可在接入阶段连接本地目标。TLS/DTLS 的 Producer 必须先通过身份与服务校验，再连接目标并确认。UDP 建立期间继续只暂存首包，本轮不扩大队列。

### 5.2 每个 Forwarder 拥有自己的状态

- [Forwarder](../agent/inc/forwarder.h) 管理本线程的服务位置、请求表 `relays_`、端点多重索引 `endpoints_` 和会话生命周期。Agent 各类之间不使用友元。会话直接读取只读的 `owner.config`，Forwarder 用只读的 `AgentSession::request` 索引会话。
- `endpoint_key()` 返回可选的端点键，供 Producer 注册和两种角色收尾时使用。`deliver()` 只在 Consumer 首次安装端点时返回新键，供 Forwarder 直接建立索引。索引中的节点名借用会话存储，释放会话前必须删除对应索引项。
- `StreamForwarder` 只索引 `tcp/tls` 发布服务和消费侧服务位置，管理 TCP 监听与 accept 循环，创建 `StreamSession`。发布或转发配置中存在 TLS 时才创建 `tls_context_`。
- `DatagramForwarder` 只索引 `udp/dtls` 发布服务和消费侧服务位置，管理 UDP 监听、来源关联、回复路径及空闲扫描，创建 `DatagramSession`。发布或转发配置中存在 DTLS 时才创建 `dtls_context_`。发送挂起期间保留会话和缓冲区，回收先移除来源索引再释放会话。
- [服务位置变化](../agent/src/forwarder.cpp#L44)继续取消旧 UDP 关联。拓扑更新时，控制线程将节点集合封装为 `std::shared_ptr<const std::unordered_set<std::string>>`，连同代次和 `epoch` 投递给两侧 [`retain_nodes()`](../agent/src/agent_control.cpp#L493)。两侧复核目的节点与多跳建立中的 `epoch`，避免重复移动集合或误关仍可排空的已建立流。

### 5.3 请求号与会话容量

[Node 的 RequestKey](../node/src/relay_node.cpp#L470) 不含协议。两个传输线程通过 [RelayAgent::allocate_relay_request()](../agent/src/relay_agent.cpp#L212) 共享非零 64 位业务请求号。序列耗尽时拒绝新请求并报错，避免回绕覆盖。注册和发现继续使用控制线程自己的序列。

Agent 和 [Node](../node/src/relay_node.cpp#L605) 都按传输类型限制容量。Agent 的[固定上限](../agent/inc/forwarder.h#L102)为 TCP/TLS 750 条、UDP/DTLS 250 条。Producer 和 Consumer 共享所属传输类型的名额，两类之间互不借用。

1. 校验服务、角色和可用于去重的身份。UDP Consumer 另查本线程的 100 条同时建流限制。
2. Forwarder 在所属线程检查存活会话数。满额时关闭新接入的 TCP 连接、丢弃新 UDP 客户端的报文或向发起 Offer 的 Node 回复 Reject，均不分配请求号。
3. 容量允许时分配请求号并同步创建会话。`AgentSession` 构造时增加本线程计数，随后保存 UDP 首包、建立索引并启动协程。启动失败时回滚索引和建流计数。
4. 会话析构时归还名额。即使会话已从索引移除，挂起的 UDP 发送仍持有会话，直至发送完成。UDP 建流名额在业务就绪或建立失败时单独归还。

### 5.4 吊销策略的一致性

[`Revocations::apply()`](../protocol/src/peer_identity.cpp#L192) 在版本和内容均相同时返回 `false`。若控制侧已持久化版本 12，TCP 已更新而 UDP 仍为 11，重连时跳过同版本分发会让 UDP 持续使用旧策略。持久化版本和两个传输线程已应用的版本必须分别判断。

1. 控制侧串行校验并持久化策略，保留同版本不同内容及版本回退的拒绝规则。只写一次文件，生成 `std::shared_ptr<const Revocations>` 供两侧只读使用。
2. 两个 Forwarder 在自己的执行器替换快照，检查存量会话并发起对违规会话的取消。新会话按当前快照授权。两侧分别回报版本，控制侧等双方完成后校验当前代次，并直接比较本次调用的两个版本返回值。仅替换指针不能视为整次更新完成。
3. 首次连接和每次重连均分发当前有效快照，即使本地文件无须更新。按照 [NodeConnection 的识别顺序](../agent/src/node_connection.cpp#L68)，收到同代、同版本的两侧确认后才进入就绪状态。运行中更新也等待双方确认。
4. 任一侧投递或应用失败，不能确认同步成功，按主控同步失败处理并在重连补齐。停机时中止等待并排空已投递任务，迟到确认不能让旧连接恢复就绪。

### 5.5 启动、失败与停机

基线在启动工作线程前调用 `start()`，[`stop()`](https://github.com/Xtinc/relayweave/blob/93b283d7f51888f59073e897d346ab4cfaa4d120/agent/src/relay_agent.cpp#L221) 会投递任务并等待。若只成功创建部分线程，等待未运行的执行器可能永久阻塞。

- 第 4 阶段允许两个 Forwarder 暂用同一传输执行器。到第 5 阶段，`RelayAgent` 构造时像 [RelayNode](../node/src/relay_node.cpp#L21) 一样强制检查 `control_io`、`tcp_io`、`udp_io` 两两不同。
- 参考 [Node 主程序](../node/src/main.cpp#L79)管理工作线程和退出保护。先确保三个线程均可用，再允许业务启动。可用启动屏障保持 [`start()` 的初始化顺序](../agent/inc/relay_agent.h#L43)。创建线程失败时只释放并回收已创建的线程，不等待未启动的执行器。
- 启动后部分监听绑定失败也走正常排空流程。`stop()` 向控制、TCP 和 UDP 三个执行器分别投递停止任务，等待所有投递成功的任务完成。控制线程的注册发现、连接和路由各自执行清理，一个会话关闭失败不阻断同线程其他会话。
- [进程退出入口](../agent/src/main.cpp#L148)在工作线程仍可用时调用 [stop_for_exit()](../agent/src/relay_agent.cpp#L294)。首次停止失败后再尝试一次，保留首个错误。停机成功后先排空两侧传输线程，最后退出控制线程。两次停机均失败时记录错误并以状态 1 直接退出，详见[停机顺序与任务排空](RelayWeave设计.md#812-relayagent-停机顺序与任务排空)。

## 6. 分步实施计划

保留六阶段拆分顺序。全程沿用现有证书，保留原始构建和配置供复测。第 6 阶段完成线程隔离和接收缓冲的组合验证后，再讨论证书改动。

| 阶段 | 改动位置与做法 | 完成条件 |
|---|---|---|
| 1. 固化基线 | 保留二进制和参数，补齐单跳、多跳、双角色、失败路径和流排空用例。为 [cloud_mix.py](../benchmark/cloud_mix.py) 设计 DTLS 突发、分 socket 丢包统计和线程调度延迟测量 | 同机可复测，能区分请求、端点、角色、实际完成数和原有波动 |
| 2. 统一协议 | 按第 4 节修改 `node_common.cpp`、`node_session.cpp`、`relay_node.cpp` 和 `agent_control.cpp`。更新 [Node 报文测试](../test/node/)、Agent 与集成测试。仍用一个传输线程 | 五种消息的单跳、多跳及直接错误路径携带完整协议。分别验证连接级和会话级异常，确认未命中 Opened 不补发 Cancel |
| 3. 拆分会话 | 在 `agent/inc` 和 `agent/src` 新增 `stream_session`、`datagram_session` 头文件与实现，调整 `agent_session` 和 [Agent 构建清单](../agent/CMakeLists.txt) | 四种业务协议和两端角色行为一致，公共阶段无重复，资源按类独立持有 |
| 4. 拆分管理器 | 新增 `stream_forwarder`、`datagram_forwarder`，暂用同一传输执行器。落实代次校验、共享请求号、各线程独立计数、拓扑与吊销快照 | 单会话消息只进一个管理器。重连无串台，故障可恢复，两侧策略一致，排空后计数归零 |
| 5. 分离执行器 | 改造 `main.cpp`、`RelayAgent` 构造和启停。更新所有构造入口、[business_benchmark.cpp](../benchmark/business_benchmark.cpp#L210) 与 [benchmark/README.md](../benchmark/README.md#云端混合负载) | 三个执行器互异。替换 `TEST_MEMBER(RelayAgent, forwarder_)` 及单表假设，分别在所属执行器[检查服务发现与排空](../benchmark/business_benchmark.cpp#L259)。并发和部分启动失败用例通过 |
| 6. 调整缓冲和复测 | 按第 2.3 节设置 UDP 接收缓冲，Node 每个 socket 申请 2 MiB，Agent 每个申请 512 KiB，完成第 7 节的单项对照与组合验证，更新[主设计文档](RelayWeave设计.md)第 2.2、7、8 节及附录 A.2.1、C，补齐测试说明、线程名和对象大小记录 | 提交原始数据和同口径对比，明确剩余瓶颈及 E5 验证状态，另行决定部署 |

第 4、5 阶段保持其他条件不变，测量分离执行器的增量收益。第 6 阶段固定线程模型，在各 UDP socket 打开后、开始接收前设置 `SO_RCVBUF` 并回读。记录申请值、目标机 `net.core.rmem_max` 与回读值，标明系统截小的情况。分别验证 Node、发布 Agent 和消费 Agent 的改动，再将组合结果与原始基线对照。

## 7. 验证与验收

### 7.1 功能回归

| 场景 | 必须验证的行为 | 现有测试入口 |
|---|---|---|
| 协议与单次投递 | 五种消息覆盖四种协议、单跳、多跳和入口不可用。协议不匹配的 Error 回显原请求协议。验证同线程内协议不匹配和跨线程误投 | [Node 报文](../test/node/udp_session_routing_test.cpp)、[agent_cluster_control](../test/integration/agent_cluster_control_test.cpp) |
| 异常边界 | 分别构造合法 `protocol` 缺 `node_id`、合法 `node_id` 缺或非法 `protocol` 的报文。经真实控制入口验证断开。验证 Offer 票据非法时 Reject、Opened 已匹配请求但端点非法时按请求取消 | [node_connection](../test/agent/node_connection_test.cpp#L263)、[forwarder_messages](../test/agent/forwarder_messages_test.cpp#L304) |
| Opened 未命中 | 更新现有浮点请求号用例，补测合法请求号未命中、迟到和跨线程误投。断言未安装端点、不补发 Cancel，仍在等待的请求按原期限超时清理 | [forwarder_messages](../test/agent/forwarder_messages_test.cpp#L391) |
| 服务位置复核 | 等待端点超时后收到迟到的错误，确认新位置仍能生效。校验旧代、旧节点及过期查找结果，验证并发超时和快速同节点回复不会触发重复查询。跨协议的同节点服务按两种插入顺序验证地址更新、乱序回复和迁移 | [共享地址](../test/agent/forwarder_messages_test.cpp#L129)、[迁移](../test/agent/forwarder_messages_test.cpp#L210)、[旧状态](../test/agent/forwarder_messages_test.cpp#L234)、[并发复核](../test/agent/forwarder_messages_test.cpp#L247) |
| 身份与顺序 | 同 UUID 不同 Node 各自匹配，双角色同时就绪。覆盖 Opened 后 Error、取消后终止确认、重复通知、旧会话未排空时新代次复用 UUID、旧选路结果和迟到断开回调 | [forwarder](../test/agent/forwarder_test.cpp)、[agent_reconnect](../test/integration/agent_reconnect_test.cpp) |
| 吊销恢复 | 模拟持久化后仅一侧成功，重连下发同一版本，确认两侧完成后才就绪。覆盖旧代确认、同版本异内容、更新中停机 | [device_identity](../test/integration/device_identity_test.py)、[agent_lifecycle](../test/agent/agent_lifecycle_test.cpp) |
| 数据与关闭 | TCP 半关闭、TLS 正常排空、UDP 首包与超时、DTLS 服务确认、双向分片预算及多跳路径保持原语义 | [agent_session](../test/agent/agent_session_test.cpp)、[端到端测试清单](../test/integration/CMakeLists.txt) |
| UDP 接收缓冲 | 覆盖第 2.3.1 节五类 socket 的首次创建和重建。在 Linux 上分别核对系统允许与截小申请时的回读值，确认 TCP、UDP 发送缓冲不受影响 | [Agent 会话](../test/agent/agent_session_test.cpp)、[Node UDP 路由](../test/node/udp_session_routing_test.cpp)、[端到端测试](../test/integration/CMakeLists.txt) |
| 额度与启停 | 验证 TCP/TLS 750 条、UDP/DTLS 250 条互不挤占，两种角色共用各自传输类型的名额。满额不消耗请求号，挂起操作释放会话后名额可复用。覆盖 UDP 建流 100、首包分配和索引插入失败、协程启动失败、线程创建和监听部分失败、[停止任务抛异常](../test/agent/agent_lifecycle_test.cpp#L147)、重复停止。退出无残留 | [额度断言](../test/agent/forwarder_messages_test.cpp#L458)、[agent_lifecycle](../test/agent/agent_lifecycle_test.cpp) |
| 退出异常 | 真实 TCP 读操作挂起时，第一次关闭失败，第二次解除挂起并排空。连续两次失败时不再重试，保留首个错误。重连测试模拟启动中断，确认 UDP 工作线程已回收 | [退出重试](../test/agent/agent_lifecycle_test.cpp#L201)、[异常清理](../test/integration/agent_reconnect_test.cpp) |

### 7.2 性能对照

使用[云端混合负载脚本](../benchmark/README.md#云端混合负载)。每组 Node 与两端 Agent 使用配套版本。除当轮比较项外，保持机器、绑核、构建选项、证书链、缓冲、限速和服务配置一致。各档基线和候选交替运行至少五轮，保留每轮完成数、中位数和最差值。

| 对照项 | 实验设置 | 重点观察 |
|---|---|---|
| 调度隔离 | 按第 2.1 节规模，`--loads 40+60 --seconds 6` 分别配 `--opens 0`、`20`、`60`。比较原版、同执行器的双 Forwarder、双传输线程。仅独立进程参照组加 `--split-udp` | 三个线程的调度延迟、两端 UDP 丢包、代理交付和首响 |
| 缓冲 | 固定线程与证书，以原系统默认值为基线，分别只改 Node、只改发布端、只改消费端，再测 Node 2 MiB 与两端 Agent 512 KiB 的组合。覆盖双向收发、单跳和 NodeLink | 分 socket 核对生效上限、实际积压、丢包和排空情况，同时比较 p95/p99、PSS 与整机可用内存 |
| DTLS 突发 | 常驻 UDP、DTLS 分别叠加 TLS 短连接或独立 DTLS 关联的新建与重连，共四组。存量与新建流量分开统计 | 区分跨线程影响、UDP 线程内部竞争和建流限额拒绝 |
| 部署边界 | 补测 256 B 小包、双 Node、100 Mbps 出口整形。目标 E5 另做长时间双向负载、慢读与恢复 | 包速率、有效带宽、出口排队、内核内存、FD、重连和尾延迟 |

`--datagram dtls` 选择常驻关联，`--opens` 控制代理 TLS 短连接。新增 `--dtls-opens` 通过独立服务按秒批量创建 DTLS 关联，`--dtls-reuse` 让相同客户端在空闲回收后重新发包。两类突发分开测量。

### 7.3 统计口径与候选门槛

- **调度和 CPU。** 在控制、TCP、UDP 各执行器设置独立周期定时器，按实际回调时间减去计划触发时间统计 p95、p99 和最大值。与握手批次、每线程 CPU、收包队列峰值对齐。记录同机 Node、代理和压测驱动的负担。
- **内存与并发。** 分别记录进程 RSS/PSS、内核 socket 内存、机器可用内存、FD、活跃中继、UDP 建流数以及按原因分类的拒绝次数。不要只用进程 RSS 判断是否满足 512 MiB 预算。
- **丢包和时延。** 发布 Agent、消费 Agent、Node 和驱动分开记账，按接收 socket 统计窗口内丢包增量及到达包量，短命 socket 在关闭前取数。应用按唯一序号统计发出与排空后未收到的包，另报交付 p95/p99。若无法取得可靠的分母，报告原始计数和缺口，不以进程汇总推算单个 socket 的丢包率。
- **建连和带宽。** 记录计划、实际发起、窗口内成功、窗口后才完成和失败的数量，另报实际发送速率与窗口内有效吞吐。发送量不足或靠延后完成减少并发压力的轮次，不能据此判定改善。

下表仅用于第 2.1 节本地无整形、每秒目标新增 60 条 TLS 代理连接的对照。数值待第 8.1 节讨论，分线程结果见[实测报告](Agent传输线程拆分实测.md)。延迟和吞吐比较使用同配置下各轮指标的中位数，另列最差轮。

| 指标 | 候选验收值 |
|---|---|
| Agent UDP 接收 socket 丢包 | 发布端、消费端分别以 0 为目标，每端丢包数占到达包量（含丢弃）低于 0.05% |
| 端到端 UDP | 应用丢包率低于 1%，单向交付 p95 低于 15 ms |
| 实际建连 | 每轮 6 秒内至少完成计划量的 95%，即 360 条中至少 342 条 |
| 代理有效吞吐 | 不低于同条件基线的 95% |
| 常驻代理交付 p95、短连接首响 p95 | 两项分别不超过同条件基线的 110% |
| 正确性 | 排空后无残留会话和额度泄漏，任何时刻不突破上限 |

## 8. 待讨论事项

### 8.1 丢包和代理性能如何验收

**基线已复测，正式验收前仍需确定门槛。** 第 7.3 节提出 Agent 零丢包目标与低于 0.05% 的容差。需确定是否要求每轮严格为零，并用基线波动校验代理吞吐 95%、延迟 110% 等门槛。双核 E5 的生产容量另以真机结果评估。

## 9. 最后讨论的证书调整

**本轮暂缓。** 先完成第 6 阶段并审阅结果，再讨论换证安排。本节保留前期测量和 P-384 方案供后续参考。签发脚本、证书、密钥交换组和相关测试均不在本轮改动范围内。

现有混合压测使用 RSA-2048，和[正式签发脚本](../scripts/generate_certificates.sh#L89)的 RSA-3072 有差异。在 Cortex-A76、OpenSSL 3.5.10 上复测 `openssl speed -elapsed -seconds 2 rsa2048 rsa3072 ecdsap384`。下表最后一列按单侧 1 次签名加 2 次验签估算，仅用于比较这部分计算开销。

| 算法 | 单次签名 | 单次验签 | 单侧估算合计 |
|---|---:|---:|---:|
| RSA-2048，历史压测 | 3.615 ms | 0.098 ms | 3.81 ms |
| RSA-3072，正式脚本 | 11.173 ms | 0.224 ms | 11.62 ms |
| ECDSA P-384，目标选型 | 0.587 ms | 1.261 ms | 3.11 ms |

按此模型，P-384 比 RSA-3072 少约 73%，比历史压测的 RSA-2048 少约 18%。实际证书链、密钥协商和网络等待会改变整次握手耗时。双核 E5 的 CPU 余量和握手能力须在目标机验证。

后续若推进换证，再单独对照 RSA-2048、RSA-3072 和 ECDSA P-384，保持密钥交换组配置不变，记录实际协商参数与握手耗时、CPU 和存量流量抖动。是否进一步限制密钥交换组届时另议。

**保留的签发方案。** 新生成的 CA 和叶证书使用 `secp384r1`，证书请求和签发使用 SHA-384。叶证书 `keyUsage` 保留 `digitalSignature`，移除 `keyEncipherment`。保留[签发清单和吊销使用的 SHA-256 指纹](../scripts/generate_certificates.sh#L419)。记录实际签发 CA 与叶证书算法，分别验证新建 CA、使用已有 CA 签发、续签及吊销。同步更新[证书制作与部署](证书制作与部署.md#L29)和签发测试，验证控制 TLS、NodeLink、Dashboard、业务 TLS 1.3 与 DTLS 1.2。
