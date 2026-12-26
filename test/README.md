# 测试目录

测试按被验证的组件分组；需要完整 Agent、Node 或 Proxy 链路的场景归入 `integration/`。
测试夹具、私有状态访问和参考实现只存在于测试目录，不给业务类增加测试接口。
`dual_index_map` 验证分组配额、重复键复用、整组删除、有序遍历和构造失败回滚。`node_status` 验证会话 ID、满额重试、协议冲突、过期会话、注销与名称复用。
路由测试用穷举结果逐个核对多源搜索的目的路径、成本和等成本选择。Agent 测试覆盖同版本快照复用且不续期、迟到目标清理、跨 epoch 更新、直达与多跳带宽计费、过期边和缓存失效，Node 测试覆盖多份报告合并、快照复用与版本更新。

| 目录 | 内容 | CTest 标签 |
|---|---|---|
| `common/` | 双索引容器、LRU、缓冲池、AsyncEvent、令牌桶、流量计数 | `common`、`unit` |
| `protocol/` | 控制/二进制编解码、节点事件日志、mTLS、FlowProtocol/NodeLink、Stream/Datagram 端点、TCP/TLS/UDP/DTLS 复制 | `protocol`，按用例区分 `unit` / `integration` |
| `route/` | 链路质量、路径算法、DNS 探测生命周期、真实 ICMP | `routing`，真实 ICMP 另标 `icmp` |
| `agent/` | Agent/Session/Forwarder 生命周期、唯一主控制连接、路由组装和缓存 | `agent`，路由相关另标 `routing` |
| `node/` | 配置/统计、服务注册与会话注销、启动停止、集群控制、共享 NodeLink、Flow、UDP session 路由、拓扑 | `node`，集群相关另标 `cluster` |
| `proxy/` | HTTP、CONNECT、SOCKS5 TCP/UDP、无认证协商和出口访问策略、报文边界与关联隔离、配置默认值和容量上限、408/504 超时、停止与监听回滚。Linux 非共享库构建另测 DNS 合并、独立超时和双栈回退 | `proxy`、`unit`、`integration` |
| `integration/` | 单/多节点 TCP/TLS/UDP/DTLS、恢复、迁移及 Proxy 完整链路 | `end_to_end`、`integration` |
| `deployment/` | Deb 维护脚本与依赖、CPack ZIP 布局、签发与加密备份、证书安装及回滚 | `deployment`、`integration` |
| `tools/` | ICMP/TLS 手动诊断、真实 Dashboard 服务 smoke | 手动运行，不注册 CTest |
| `support/` | 公共夹具和资源定位 | 不单独运行 |
| `data/` | 测试证书和配置样本 | 只供测试使用 |

`unit` 用例不要求网络权限；使用真实 socket、跨执行域异步交互或进程的用例标为
`integration`。组件标签与运行类型可以组合筛选。Dashboard 的 Python 测试保留在
`dashboard/`，与该模块的 Python 导入和依赖环境一起运行。

[Linux 下的 hev、mapdns 与 RelayWeave TLS 互操作](integration/hev/README.md) 需要外部 hev、TUN 和隔离网络，单独运行。

## 构建与运行

Linux 签发和部署测试需要 Bash、OpenSSL CLI、tar、zip、unzip、gpg。Deb 测试需要 CPack、dpkg-dev 和 C 编译器。Windows ZIP 布局测试在临时目录用 C++ 小程序执行实际的 CPack 规则，检查三个包的文件清单、更换 OpenSSL 根目录后导入库和 DLL 的选择、缺失 DLL 的报错以及切回静态模式后不残留 DLL。测试使用占位库。Windows 上还要分别执行 `scripts/build_zip.ps1` 和 `scripts/build_zip.ps1 -OpenSSLRoot <开发包目录>`，在干净系统上解压验证。

Windows 下请从所用 Visual Studio 版本的 x64 开发者终端启动全量 CTest。`openssl_build` 会单独配置临时 CMake 工程，即使主工程使用动态 OpenSSL，测试进程仍需能找到 `cl`、`nmake`、原生 Perl 和 NASM。动态链接时将对应 OpenSSL 的 `bin` 加入当前终端 PATH。

```console
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON
cmake --build build --config Debug --parallel 1
ctest --test-dir build -C Debug --output-on-failure

# 仅纯单元测试 / 某个组件 / 完整业务链路
ctest --test-dir build -C Debug -L unit --output-on-failure
ctest --test-dir build -C Debug -L protocol --output-on-failure
ctest --test-dir build -C Debug -L proxy --output-on-failure
ctest --test-dir build -C Debug -L end_to_end --output-on-failure

# 普通路由测试和需要原始 socket 权限的 ICMP 分开运行
ctest --test-dir build -C Debug -L routing -LE icmp --output-on-failure
ctest --test-dir build -C Debug -L icmp --output-on-failure

# 部署测试可独立运行；Linux 有 Python3 时也自动加入 CTest
python3 -m unittest discover -s test/deployment -p '*_test.py' -v

# Dashboard 的环境须安装 dashboard/requirements.txt
python3 -m unittest discover -s dashboard -p 'test_*.py'
python3 test/tools/dashboard_service_smoke.py --build-dir build --two-nodes
```

每个自动测试都有超时。`probe_integration` 只在原始 socket 权限不足时返回 77 并跳过，
其他失败仍报错；跳过不能替代具有 CAP_NET_RAW 权限的验证。
证书和配置统一从源码的 `test/data/` 读取，移动测试执行文件无需复制一份资源；
路由 HTML 报告等运行产物写入构建目录。

手动诊断工具位于构建目录中对应的分组：

```console
build/test/tools/test_icmp 127.0.0.1 4
build/test/tools/test_tls_channel_peer server 18443
build/test/tools/test_tls_channel_peer client localhost 18443
```

`test_tls_channel_peer` 的客户端和服务端都借用工具内的只读 `debug_config`。两端握手后可分别输入 `quit`，先后顺序不限。即使对端已断开，本端也保持事件循环运行，直到收到 `quit` 或输入结束。

多配置生成器的可执行文件可能位于分组下的 `Debug/` 或 `Release/` 子目录；CTest 自动定位它们。
性能基准的构建、运行和产物目录见 [benchmark/README.md](../benchmark/README.md)。

## Windows 路径 MTU 验证

在支持 `IP_USER_MTU` 的 Windows 上，以管理员权限运行 `probe_integration`。测试读取回环 TCP 主动端的 MSS，验证首次连接使用探测结果，新连接复用缓存，收发数据后已建立连接仍保留原上限。被动端使用系统默认分段策略。

## Linux 路径 MTU 验证

需要启用用户和网络命名空间，并安装 `unshare`、`ip`、`ethtool`、`nft` 和支持 netem 的 `tc`。在项目根目录执行以下命令。

```console
cmake --build build --target test_icmp test_probe_integration test_udp_relay_integration test_relay_paths
test/integration/path_mtu_linux.sh build
```

脚本仅修改临时网络命名空间。先将回环 MTU 降到 1300，断言 ICMP 探测值并运行单跳和多跳中继，覆盖 UDP、DTLS 与双向最大数据报。然后恢复到 1500、关闭分段与聚合卸载，静默丢弃超过 1300 字节的 ICMP、TCP 和指定中继地址的 UDP 包。再次运行中继测试，检查 ICMP 超限计数大于零，TCP 和中继 UDP 超限计数均为零。

大包超时期间，脚本检查连续 4 次小包质量采样均能成功，并确认 PMTU 为 1300。随后在约 100 ms RTT、超过 1100 字节的 ICMP 静默丢包条件下，连续发起 100 次即时查询及三次带时限查询。短时限调用者应在探测完成前返回 576，另外两个等待整批探测结束后获得 1100。计数器应只观察到一次 40 字节请求和一次 1500 字节请求。

最后丢弃全部 ICMP，验证首次连接和立即重连均采用 576 字节，检查 TCP 两端的 MSS 和普通 Echo 超时耗时。另验证短时限探测独立超时、沉默目标不影响后续发送、关闭时取消的探测不计丢包。重新启动测试进程，验证冷缓存和 576 字节保守上限下的 TLS 控制连接及 UDP/DTLS 中继，并确认普通 Echo 无应答时不再发送尺寸探测包。

### 异构多跳与建连时的固定分片大小

另需 Python 3.12 以上版本和 OpenSSL 命令行工具。脚本自动创建临时用户和网络命名空间，在其中启动两个 Agent 和三个 Node。证书和日志位于临时目录，失败时输出各进程的末尾日志。

```console
cmake --build build --target relayweave_agent relayweave_node
python3 test/integration/path_mtu_chain.py build
```

四段 veth 链路的初始 MTU 依次为 1500、1400、1300、1500。脚本检查两个中继段双向报文的实际 IPv4 长度，并在重组前丢弃 IP 分片。将两段 NodeLink 都调至 1500 后，保持原 UDP 会话活跃，跨过一次周期刷新，检查纯 Producer 向主节点发出的普通 Echo 和 1500 字节刷新包，验证原会话仍发 1300 字节的包，新会话采用 1500 字节。随后将第二段降至 1100，刷新后再次建立 UDP 会话并验证报文大小。全程保留原 TLS 连接并检查双向数据完整性。另用独立设备证书在 1300 和 1100 两个 MTU 下建立三跳 DTLS 会话，验证双向长度和完整性。

## 回归边界与整理原则

- 控制通道（`tls_channel_mtls`）在编译期验证构造函数接受配置左值，拒绝省略配置和传入右值。运行时使用 `async_receive()` 验证对端已关闭，接收超时视为失败。另用真实 TLS 对端接收 `close_notify` 后不回复，调用方请求关闭并立即释放引用，验证关闭超时生效且执行域自然排空后弱引用失效。通道在异步操作期间持续读取配置。返回通道的辅助函数应使用 [tls_test_config.h](support/tls_test_config.h) 中的只读配置或其他能覆盖通道生命周期的对象，避免引用函数局部变量。

- 链路质量与拓扑（`link_quality`、`topology`、`agent_routing`）覆盖零 RTT、全丢包、EMA 重置后保留成功时间、不可用链路保留诊断成本、RTT 和抖动成对传输，以及带宽信息缺失和过期。Dashboard 的 `test_dashboard.py` 另测成对解析与 API 输出。
- 拓扑停机（`topology`、`probe_set`）在 DNS 刷新期间重复调用同步 `stop()`，验证控制执行域能自然退出，停止后不会再发布拓扑报告。

- Agent 主连接（`node_connection`）在真实 mTLS 握手后等待节点识别，十个逻辑入口共用一条主控连接。测试验证无序批量注册、请求号从 UINT64_MAX 回绕到 1、回复超时、过期和重复回复、按错误码筛选重试项、冲突窗口，以及等待回复和退避时断线后的全量重注册。旧主控收到关闭请求后延迟回复，验证新主控能在旧通道存活期间就绪，旧通道最终释放且不会影响新连接。另在等待节点识别时停止，验证执行域排空后主控通道已释放。`agent_path_cache` 检查本机服务先注册再查询，`relay_integration` 验证混合成功与冲突、容量上限及幂等重发。
- Agent 停止（`agent_lifecycle`）检查固定模块不可拷贝、不可移动，覆盖部分启动失败、无工作线程时启动前停止、重复调用和未连接时的本地监听。尝试启动后，所有者等待两个执行域处理停止请求，先释放传输守卫并等待线程退出，再释放控制守卫并等待线程退出。
- 路由探测（`probe_integration`）覆盖运行期间更换探测地址，以及已有 ICMP 周期任务时在 DNS 刷新过程中同步停止。测试将路由对象保留到控制线程自然退出。
- Agent 进程（`agent_process`）覆盖 SIGTERM、SIGINT、监听端口释放与启动失败保留原始错误。只提供服务时，在主控 TLS 握手期间发送 SIGTERM，确认两个线程都能退出。
- Agent 会话（`agent_session`）：正常关闭保留本地双向排空，数据完成后无需等待额外控制关闭；错误原因、终结通知字段及原建立期限保持正确。等待 `relay.ready` 时断开主控，挂起的会话不会延长旧通道的生命周期。
- Agent 集群控制（`agent_cluster_control`）：十入口单主控并发，Producer/Node 晚上线及 UDP 单次首包按需建立；主控断开关闭旧业务、重连重新建立；Single 接入等待、缺失端超时、按请求号取消和远端释放；Multi 同类场景由 `relay_paths` 覆盖。


- 公共控制（`cluster_integration`）：本地/远端发现、状态与拓扑查询、认证来源与路由字段清理、非 Master 拓扑响应拒绝、错误 requester 和关闭会话的迟到响应；重启后重复验证。拓扑请求只到 Master，所有广播统一排除认证来源（含 Master）；真实对端通过有序屏障检查普通通知、响应、大报文及冒用其他成员 source 的广播不回送。相同服务、相同请求号在不同连接上独立查询和回送。显式自单播仍可到达 Slave 和 Master；Master 独有服务配合后续自单播验证本机广播未执行本地查询。成员发布先应用到本机 Master 后广播其他节点，覆盖单节点启动、加入和退出。发送结果区分停止、未连接和非法消息；Master 出站队列溢出关闭控制连接并丢弃待发消息。
  仅 Master 构造集群房间。接收循环启动前停止，房间保持为空。运行中同步停止时保留尚在握手的会话并关闭连接，控制线程退出后房间仅剩本地参与者。出站队列溢出后重复停止仍返回失败。Slave 测试覆盖循环启动前、拒连重试期间和 TLS 握手期间的同步停止，验证停止后拒绝发送，控制线程能自然退出。Master 重启后的重新加入与查询使用真实控制链路。
  未匹配会话的非法 cancel/reject 关闭对应 Agent 连接，健康 Agent 可继续查询；非法 peer.close 被隔离后，同一集群连接继续处理状态查询。
  最大 256 字节身份与接近 16 MiB − 1 KiB 上限的输入可单播和广播；本地超限提交被拒绝，绕过发送入口的远端超限消息被丢弃，来源及健康目标仍能继续通信。
- 控制消息减量（`node_flows`、`node_links`、`lnk_channel_flows`）覆盖单节点空广播、34 条三节点路径共享 Link 建链失败、进入 Prepare 后的全路径回滚、关闭消息的目标端，以及异常只上报一次终止事件。
- 控制编解码（`relay_protocol`）：混合数据类型的保守大小估算和超限拒绝；单帧、分片及拒绝后恢复继续由既有编解码回归覆盖。
- 运行指标（`node_metrics`）：启动前的无效队列值和运行时间、三个执行域采样、分别用本地服务流量和中继转发流量使带宽饱和，检查首轮可用率已计入本轮采样值，分域取消后回调释放且不重调度；`node_flows` 继续验证真实转发计数。
- IPv4 黑名单（`peer_blacklist`、`node_blacklist`）：非回环地址的共同分钟轮次、五次阈值、30 轮首次封禁、每次拒绝续一轮及 720 轮剩余上限、容量和入口隔离；`127.0.0.0/8` 全网段豁免且不占用容量，相邻网段及私网地址仍参与封禁。真实 socket 覆盖四个 TCP 入口，验证回环来源的 EOF/RST、超时、证书和协议错误仍被拒绝，但不累计失败或封禁，后续合法控制连接及停机排空正常。Windows 的 socket 用例使用 `127.0.0.1`，其他平台还使用 `127.0.0.2` 和 `127.0.0.3`。`peer_blacklist` 在各平台独立验证整个回环网段的边界。
- 生命周期（`node_lifecycle`）验证 `RelayNode` 禁止拷贝和移动、可直接构造并启停，并在编译期检查节点配置只读。单独构造模块时，测试须提供符合加载器约束的配置，并保证配置对象比借用它的模块存活更久。数据线程退出前仍可向 `control_io` 投递事件，控制线程处理完剩余任务并退出后才释放 `RelayNode`。
- 关闭（`node_shutdown`）覆盖运行故障、启动失败清理、重复停止和返回失败后继续关闭其他模块。测试预先占用 Master 控制端口，触发数据监听器启动后的绑定错误，停机后检查 TCP、UDP 端口能否重新绑定。Master 队列溢出只通知所有者一次并保留失败退出结果，覆盖通知到达时所有者已开始停机的情况。`node_flows` 验证溢出断连在所有者停机前释放远端 Flow 接收者。
- 进程（`node_process`，Unix/Python）：真实 SIGTERM、未完成 TCP/TLS setup、启动失败退出码与端口重绑，验证线程 join 收尾。

- TCP 复制：两侧读/写失败和限速等待中的对向失败必须排空；正常 EOF 保留反向回传，校验原始异常和实际流量。
- 单节点集成（`relay_integration`）：前半段直接验证控制连接，后半段构造 Agent 做端到端转发。TCP 精确计数在同一有限期限内查询，客户端收包不作为发送完成计费的同步屏障。
- Agent UDP（`forwarder`、`udp_relay_integration`、`relay_paths`）：单次首包与空首包缓存、建立期间后续包丢弃；同 IP 不同端口、不同 IP、多个监听器与多跳的独立会话及延迟回包；建立并发上限、建立超时、双向 idle、服务变更和停止排空。
- `udp_relay` 验证双向分片大小固定、首包为业务分片及单字节末片。通过回环套接字检查乱序与重复、超长和无效分片、空包和单片直通、序号回绕、长时间只发小包后恢复分片、两个大报文交错分片按收齐顺序交付、第三个大报文淘汰最旧重组，以及连续缺片后立即交付 131 片的最大报文。
- `dtls_relay` 使用真实回环 UDP 与双向 X.509。丢弃首个 ClientHello 和服务确认，检查早到业务包不改变重试和超时，跨片发送不重置截止时间。Linux 还用本地数据报套接字填满发送队列，验证握手、服务请求重试、首次确认受阻时的超时和主动取消，以及转发后迟到确认与分片发送的缓冲隔离。数据阶段覆盖密文篡改、重放、记录逆序、缺片后继续交付、最低 MTU 下 132 片重组和超限拒绝。
- `dtls_relay_integration` 与 `udp_relay_integration` 复用同一组单节点场景，覆盖 16,376 和 16,377 字节记录边界、最大报文、空包、多客户端和空闲回收。`relay_paths` 覆盖多跳和路径回退。运行 `ctest --test-dir build -R 'dtls|udp_relay|tls_x509|relay_paths' --output-on-failure` 可复测。基准 `benchmark_udp_relay` 同时输出 UDP、DTLS 往返和饱和负载结果，DTLS 握手与服务确认另计。
- UDP 复制：零长度、4097 字节及最大合法载荷双向保持原样；短头、错误 session、超限包丢弃后仍能处理后续包；两侧 I/O 失败都能排空。`udp_session_routing` 在有界期限内查询精确计数，不将客户端收包当作发送完成统计的屏障；成功和断言失败都先排空 Node 再退出执行器线程，保留原始错误；活动会话的空取消原因不会被后续非空取消或清理错误覆盖。
- Flow 流控（`lnk_flow_control`）：按本地 TCP 准入、数量上限、UDP 丢包、信用批次、真实 wire 和三跳恢复归类。
  空、1 字节及 257 字节 DATA 按实际长度分配，在三跳双向连续发送超过初始窗口，验证信用扣还、本地占额释放、DATA/FIN 顺序与排空。
  `pooled_buffer` 验证移动、自移动、空载荷和原尺寸析构归还；`lnk_flow_receive` 验证小载荷计费、交付指针不变及池的独立生命周期。
  批次检查直接驱动真实端点的 `poll(now)`，覆盖初始授信、20 ms 精确期限、跨 Flow/方向共享、阈值/耗尽即时刷新、待发合并与关闭，不依赖 sleep。
  满 DATA 窗口仍能排入唯一 FIN；数量场景覆盖 TCP、UDP、混合各 1000 Flow、第 1001 个拒绝和退休身份到期后复用；固定并发重复建立、传输和关闭时记录 RSS 趋势。三跳停读保持有界，恢复保持 DATA/FIN 顺序，健康流继续推进。
- 业务任务准入（`node_relay_capacity`）：暂停数据执行域时，按 TCP/TLS 和 UDP/DTLS 两组的 `max_relays` 限制建立中及关闭未排空任务，排空后恢复名额。模拟 Agent 通知失败后暂停 TCP 执行域，验证有效凭据的迟到 attach 不会提交授权，重复取消后会话仍能排空。
  通过 unique_ptr<NodeSession> 覆盖 SingleSession、MultiSession ingress/egress 在任务启动前取消时仅运行控制执行器即可结束、非空/空首因保留与暂存计费释放，以及端点安装前的重复请求、参数冲突、peer 身份匹配、关闭中消息消费，以及控制断线、epoch 和集群失败的实例取消范围。
  业务入口校验 cancel/reject 的编号、原因及 peer.close 的诊断字段。取消只允许请求号或 UUID 之一，拒绝只允许 UUID。覆盖身份和角色隔离、无效编号、首次原因保留，以及旧任务排空时不误删已复用的请求号。
  `relay_paths` 启动时将节点 `b` 的 TCP 转发上限设为 1。第一条请求占满额度后，验证新请求被拒绝，已有请求仍重发完整且一致的端点与票据，冲突仍返回原校验错误。
- 配对生命周期（`relay_pair`）：准备与激活分离；共享访问者的两个本地配对中，重复关闭其中一个不会移除另一个的计数；远端绑定挂起期间关闭后，晚交付的端口仍被回收，失败准备不会安装流量计数。测试使用派生夹具控制交付顺序，不修改生产接口或增加定时等待。
- 会话数据任务（`session_transfer`）：通过 RelayTransport 基类引用运行真实 TCP/UDP socket，控制与数据线程实际分离；验证 TCP 与 UDP 同时分配的中继 ID 不冲突，关闭后分配器不再保留这些 ID。覆盖 TCP 和 UDP 任务未启动时重复停止、双向 FIN、接入重放与冲突、绑定原始错误、安装未确认时停止、准备超时、激活前停止、转发等待取消和 UDP 激活屏障；暂停数据线程后确定性注入任务入口前取消，另检查安装失败的完成确认与原始错误。独立调度两个执行域，覆盖数据任务先失败、停止先于完成回调执行、任务对象销毁后才处理取消信号的时序。每次停止检查 pair、UDP bindings、UUID 与访问者回收。单节点流式任务正常 Finished 后保留访问者计数，直到 NodeSession 发起关闭。创建 activate/transfer 等待对象不提前登记访问者或开始 TCP 转发，真正等待后完整交付之前缓冲的载荷；Prepared 后取消控制协程，紧接着的激活等待仍不得产生访问者，覆盖移除单独关闭检查后的原生取消路径。
- 缓冲池（`pooled_buffer`）：完整载荷独占移动、稳定信用计费、资源跨线程生命周期；通过 PMR 上游资源统计分配和归还。两个线程分别预热后，20,000 次取块归还不增加上游分配，销毁时核对地址、大小和对齐。
  分配计数仅在该测试可执行文件中拦截全局分配；实际分配失败通过测试侧资源验证，不向生产池增加故障接口。UDP 拥塞通过拒绝准入和健康 Flow 继续收发验证。
- 端点交付（`lnk_flow_receive`）：保持调用方执行器及载荷地址；socket 写完成通知后才归还信用；关闭、取消唤醒挂起交接并排空任务，迟到通知不复活 Flow，业务缓冲可晚于协议销毁。
  单向 FIN 保留反向传输；FIN 后对向错误保留真实原因，接收失败取消信用等待中的发送者。
- Flow 控制事务（`node_flows`）：2/3/8 节点确认位图、精简后的生产报文及实际 CBOR 大小；重复/冲突 Prepare、错误来源与事务身份、错误阶段、未知 Commit/Close、迟到确认和关闭释放。真实转发同时验证错误的精简 Close 不会关闭健康 Flow；测试使用既有成员访问夹具，不增加生产接口或测试开关。
  远端请求通过公开 open_flow 和非 Master 拓扑验证惰性启动、等待退出后移除管理器按值持有的条目、未接受请求发送关闭，以及迟到应答不能恢复已退出的请求。
  覆盖取消后成功应答先于等待恢复到达、远端拒绝及发送失败；关闭请求保留原 epoch/flow_id，发送失败不留条目或补发关闭。
  控制报文回归验证所有相邻 Link 在等待前并行启动、反序/重复就绪、建立中共享 Link 的单路径取消、等待其他 Link 时及时失败、迟到就绪不恢复失败事务，以及成功/失败远端结果各回复一次；本地取消关闭所属路径并保留共享 Link，停机检查实际事务表清空。
- 共享 Link（`lnk_channel_flows`、`node_links`）：并发响应、FIN/RESET、准备期限、Flow 隔离、物理 writer 失败取消 reader 并清理依赖 Flow。 独立 Link 的启动和有界状态观察仅放在测试辅助代码，不为测试保留生产等待接口或通知事件。
  跨流交错后按被测 Flow 的接收计数等待积压到达；Link 关闭检查本队列排空、相邻队列关联帧删除，以及健康 Flow 的帧和信用保留。
- 公平队列（`fair_queue`）：三种候选与生产版本的独立模型对拍、穷举/随机轨迹、有限状态进展、只可移动数据、哈希冲突及 LnkFrame 所有权；`lnk_flow_control` 的 wire 场景验证真实写出交错和关闭隔离。
- 多节点 UDP：65467 字节载荷在共享 Link 和多跳路径中双向完整转发；65468 字节在接入时丢弃；最大长度的非法帧不会妨碍后续合法帧；各处队列满立即丢包，不创建 stream 状态或消费确认。
- 单节点 TLS 和多节点 TCP/TLS：请求半关闭后，服务方仍能完整返回超过两个最大 DATA 载荷的连续字节流，并正常传递反向 EOF。
- 流式控制绑定：真实 AgentPeer、角色和票据授权，明文数据 socket 只下发连接编号；错角色控制会话不能占用另一角色，重复请求幂等，非法编号不关闭健康控制会话。关闭未绑定 socket 或 Node 停止后回收接入容量。
- `tls_x509` 验证独立客户端和服务端证书的 TLS 1.3 与 DTLS 1.2 握手，以及错误 CA、缺少客户端证书和错误 EKU 拒绝。
- `device_identity` 运行真实 Node 与 Agent，验证启动时的证书角色和有效期检查、服务范围、Producer ID、纯 Consumer 可选清单、吊销、重载失败和证书到期断连。
- TLS 1.3 双向 X.509：DATA/FIN 业务半关闭、反向排空；未收到业务 FIN 的异常截断及非法长度必须失败并排空对向。
- 限速与计数：快路径不能重复扣费，失败试扣不能吃掉令牌，预留债务必须累积，空包与无限速不等待；并发计数/采样不丢字节，计数溢出饱和。
- 控制与生命周期：并发/重复停止、取消后排空、超时、旧 request/epoch、断线恢复、服务迁移及对象释放继续保留独立回归。
- Relay 数量准入同时验证入口/出口共用多跳额度、关闭未排空仍占用额度、排空后恢复，以及多跳数量上限不限制单跳准入；TCP/TLS 共用流式额度，UDP/DTLS 共用数据报额度。
- 保留旧配置拒绝用例：`node_config_legacy.json` 验证旧字段不能绕过当前配置校验。生成的配置放在临时目录，先验证有效基线能通过，再逐项检查非法字段。
- UDP 集成测试删除旧 `PROXY_UDP_9000_PPS` 分支，容量测量由独立 Node 基准承担；复制层回归从业务集成用例移入协议组。
- 路径缓存测试删除与业务行为无关的日志等级/措辞断言；编解码测试不再混入限速和计数测试。

新增测试应验证可观察的业务结果、边界或真实故障，优先使用协议对端和公开接口。
必要的状态构造或检查放在 `support/` 或测试翻译单元中；不为测试增加业务友元、开关或诊断接口。

公平队列的手动 Release 容器对比见 [FairQueue 设计](../docs/RelayWeave设计.md#55-近似公平队列调度算法-fairqueue)。`fair_queue_compare` 与
`fair_queue_memory` 分离计时和分配计数，独立于 CTest 和[业务流程与通道基准](../benchmark/README.md)。

- 多地址组件（`node_address`）：固定四槽、标签与地址校验、规范化比较、共同标签和默认回退、旧宣告拒绝。
- 标签接入：`relay_integration`、`agent_cluster_control`、`udp_relay_integration` 检查两端真实 TCP/TLS/UDP socket 的远端地址；`agent_routing` 检查地址更新后的探测目标和路径缓存失效。
