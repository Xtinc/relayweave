# 测试目录

测试按被验证的组件分组；需要完整 Agent、Node 或 Proxy 链路的场景归入 `integration/`。
测试夹具、私有状态访问和参考实现只存在于测试目录，不给业务类增加测试接口。

| 目录 | 内容 | CTest 标签 |
|---|---|---|
| `common/` | 双索引容器、LRU、缓冲池、AsyncEvent、令牌桶、流量计数 | `common`、`unit` |
| `protocol/` | 控制/二进制编解码、节点事件日志、mTLS、FlowProtocol/NodeLink、Stream/Datagram 端点、TCP/TLS/UDP/DTLS 复制 | `protocol`，按用例区分 `unit` / `integration` |
| `route/` | 链路质量、路径算法、DNS 探测生命周期、真实 ICMP | `routing`，真实 ICMP 另标 `icmp` |
| `agent/` | Agent/Session/Forwarder 生命周期、唯一主控制连接、路由组装和缓存 | `agent`，路由相关另标 `routing` |
| `node/` | 配置/统计、服务注册与会话注销、启动停止、集群控制、共享 NodeLink、Flow、UDP session 路由、拓扑 | `node`，集群相关另标 `cluster` |
| `proxy/` | HTTP、CONNECT、SOCKS5 TCP/UDP、无认证协商和出口访问策略、报文边界与关联隔离、配置默认值和容量上限、408/504 超时、停止与监听回滚。Linux 非共享库构建另测 DNS 合并、独立超时和双栈回退 | `proxy`、`integration` |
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

Schema 和跨配置回归分别需要 Python jsonschema 和 cryptography，缺少时对应测试跳过。Linux 签发和部署测试需要 Bash、OpenSSL CLI、tar、zip、unzip、gpg。Deb 测试需要 CPack、dpkg-dev 和 C 编译器。Windows ZIP 布局测试在临时目录用 C++ 小程序执行实际的 CPack 规则，检查三个包的文件清单、更换 OpenSSL 根目录后导入库和 DLL 的选择、缺失 DLL 的报错以及切回静态模式后不残留 DLL。测试使用占位库。Windows 上还要分别执行 `scripts/build_zip.ps1` 和 `scripts/build_zip.ps1 -OpenSSLRoot <开发包目录>`，在干净系统上解压验证。

Windows 下请从所用 Visual Studio 版本的 x64 开发者终端启动全量 CTest。`openssl_build` 会单独配置临时 CMake 工程，即使主工程使用动态 OpenSSL，测试进程仍需能找到 `cl`、`nmake`、原生 Perl 和 NASM。动态链接时将对应 OpenSSL 的 `bin` 加入当前终端 PATH。

```console
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON
cmake --build build --config Debug --parallel 1
ctest --test-dir build -C Debug --output-on-failure

# 日常回归可排除慢测试。提交前仍建议跑一次全量。
ctest --test-dir build -C Debug -LE slow --output-on-failure
ctest --test-dir build -C Debug -L slow --output-on-failure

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
python3 test/integration/preflight_test.py build/node/relayweave-node build/agent/relayweave-agent build/proxy/relayweave-proxy --dashboard
```

`slow` 标出需要真实超时、集群重连、大报文或外部构建的场景，包括 `tcp_relay`、`node_links`、`node_flows`、`cluster_integration`、`relay_paths`、`device_identity` 及部署测试。标签只用于筛选，默认运行全部测试。

每个自动测试都有超时。`probe_integration` 只在原始 socket 权限不足时返回 77 并跳过，
其他失败仍报错；跳过不能替代具有 CAP_NET_RAW 权限的验证。
证书和配置统一从源码的 `test/data/` 读取，移动测试执行文件无需复制一份资源。

手动诊断工具按需构建。

```console
cmake --build build --config Debug --target test_icmp test_tls_channel_peer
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

## 按问题定位测试

| 关注点 | 建议先跑的用例 | 覆盖边界 |
|---|---|---|
| 配置与协议 | `node_config`、`relay_protocol`、`node_address` | 对有效配置逐项引入非法字段。控制消息覆盖 CBOR 单帧、分片上限与错误恢复，NodeLink 覆盖固定字节序、类型和非法字段，UDP 覆盖会话头和 MTU 预算 |
| 路由与缓存 | `routing`、`agent_routing`、`topology` | 与穷举路径比较成本、节点预算与等成本选择。检查跨服务共享空结果、15 秒到期、刷新不续期、节点地址和 epoch 变化 |
| 服务发现 | `node_connection`、`agent_cluster`、`agent_cluster_control` | 主控识别、批量注册与分类重试、本机服务先注册再查询、迟到回复、服务迁移和重连 |
| 连接与证书 | `tls_channel_mtls`、`tls_x509`、`device_identity` | 关闭超时与引用释放，TLS/DTLS 双向证书、首条命令校验、按角色自动同步、服务白名单（省略、空数组和指定设备）、吊销和到期断连 |
| 生命周期与容量 | `agent_lifecycle`、`node_shutdown`、`session_transfer`、`node_relay_capacity` | 启动失败回滚、重复停止、迟到事件、取消排空、访问者计数和流式/数据报额度归还 |
| 集群与共享链路 | `cluster_integration`、`node_links`、`node_flows`、`lnk_channel_flows` | 广播与查询隔离、心跳超时、建链失败回滚、已提交 Flow 空闲后继续转发、控制断开唤醒接收者 |
| 调度与背压 | `fair_queue`、`lnk_flow_control`、`lnk_flow_receive`、`pooled_buffer` | 生产队列与独立模型对拍，按方向保序、关闭隔离、信用批次、满额收发、载荷与分配器生命周期 |
| 中继 | `tcp_relay`、`tls_relay`、`udp_relay`、`dtls_relay` | 半关闭、错误与反向取消，数据报分片、乱序、重复、空包、握手重试和记录边界 |
| 完整链路 | `relay_integration`、`udp_relay_integration`、`dtls_relay_integration`、`relay_paths`、`proxy_relay_integration` | 真实业务载荷、标签选址、流量计数、单跳与多跳、路径回退、Proxy 出口 |

## 编写回归测试

- 优先验证协议对端和公开接口可观察的结果。需要检查内部状态时，在测试夹具或测试翻译单元中访问，并遵守对象所属执行域。
- 计时逻辑优先使用已有的时钟参数。真实超时只在验证计时器触发、取消和排空时等待。异步结果使用有界条件等待。
- 返回 TLS 通道的辅助函数可使用 [tls_test_config.h](support/tls_test_config.h) 中的只读配置。借用的配置必须在通道和异步任务结束后才能销毁。
- 证书、网络命名空间和第三方工具有独立的运行条件。性能、RSS 和长时间负载测量见 [benchmark](../benchmark/README.md)。
