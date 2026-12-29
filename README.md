# RelayWeave

RelayWeave 把内网服务发布给持证设备。两端 Agent 主动连接 Node，使用服务名发现对端。适合跨网络访问开发环境、管理页面和 TCP / UDP 服务。多节点部署可根据链路质量选路。TLS / DTLS 在两端 Agent 间加密，Node 转发密文。普通 TCP / UDP 业务没有这层保护。

**贡献前请阅读 [CONTRIBUTING.md 中的 C++ / Asio 编码约束和日志规范](CONTRIBUTING.md)。**

```text
浏览器 → Consumer Agent ══ 单节点或多节点中继 ══ Producer Agent → Web / Proxy
               │              Node ↔ Node               │
               └── 控制 mTLS ────┬────── 控制 mTLS ─────┘
                                Master ← 本机 Dashboard（可选）
```

**升级到 1.1.1 时，请同步升级所有 Node 和 Agent。** 五种中继通知都要求携带完整的业务协议，不能与 1.1.0 混用。回退时也需要整组回退。详见[控制协议](docs/RelayWeave设计.md#a21-relay-业务控制消息-agent---node)。

**Linux UDP / DTLS 部署**　升级前在各主机核对接收缓冲上限和默认值。

```sh
sysctl net.core.rmem_max
sysctl net.core.rmem_default
```

建议 `net.core.rmem_max` 至少为 2097152 B（Node 或 Node 与 Agent 同机），仅部署 Agent 时至少为 524288 B。保留已有更高值，无需同步调高 `rmem_default`。上限不足时程序继续运行并记录 `[INF] ... SO_RCVBUF limited`。安装包不会自动修改内核参数。详见[打包与安装](docs/RelayWeave打包与安装.md#52-linux-udp-接收缓冲)。

## 快速开始

准备一台服务器和一台客户机。服务器运行 Master、Producer 和测试网页，客户机运行 Consumer。完成后，在**客户机**访问 `http://127.0.0.1:18080/`，就能看到服务器上的网页。

```text
客户机                                  服务器
浏览器 → Consumer ─── demo-web/tls ───→ Master → Producer → 网页
        127.0.0.1:18080                192.168.1.10       127.0.0.1:8000
```

两台机器均为全新安装的 Debian / Ubuntu，使用 systemd，具备 sudo 权限和可用的 APT 软件源。安装包和证书由其他机器提供，两端都不需要源码。

本例假设客户机能直接访问服务器网卡上的 IPv4 地址 **`192.168.1.10`**。请将本文中的这个地址替换为服务器实际 IP，签发证书时也使用该 IP。服务器防火墙只需允许客户机访问 TCP **18443**（控制连接）和 **18444**（TLS 数据）。无需对外开放网页端口、集群端口或 UDP 端口。

### 1. 两台机器分别接收文件

在两台机器上分别查看架构并创建接收目录。

```bash
dpkg --print-architecture
mkdir -m 700 "$HOME/relayweave-demo"
```

请提供方按下表将文件传到各自的 `~/relayweave-demo/`。所有 [Deb 包](docs/RelayWeave打包与安装.md)使用同一版本，分别匹配各机的发行版和 CPU 架构。每种包只保留一个版本。

| 接收方 | 安装包 | 证书包 |
|---|---|---|
| 服务器 | `relayweave-node_*.deb`、`relayweave-agent_*.deb` | `node-master-1.zip`、`agent-demo-producer.zip` |
| 客户机 | `relayweave-agent_*.deb` | `agent-demo-consumer.zip` |

[签发方](docs/证书制作与部署.md#2-离线签发)为这个新集群签发三份证书。节点 ID 为 `master-1`，证书的 IP SAN 必须包含服务器实际 IP。设备 `demo-producer` 和 `demo-consumer` 的角色分别为 `producer` 和 `consumer`。ZIP 含运行私钥，只向对应机器安全分发。CA 私钥和口令留在签发机。

### 2. 服务器安装 Node 和 Agent

以下步骤在**服务器**执行。首次安装不会自动启动服务。确认两个程序的版本一致。

```bash
cd "$HOME/relayweave-demo"
sudo apt update
sudo apt install ./relayweave-node_*.deb ./relayweave-agent_*.deb openssl python3 curl nano
relayweave-node --version
relayweave-agent --version
```

### 3. 服务器配置并启动 Master

复制包内的最小模板，用编辑器修改副本。

```bash
cp /usr/share/relayweave-node/node.minimal.example.json node.json
nano node.json
```

将以下三个字段改成服务器实际 IP。保留 `cluster.address` 和 `udp.address` 的 `127.0.0.1`。在 nano 中按 Ctrl+O、回车保存，按 Ctrl+X 退出。

| 字段 | 示例值 | 用途 |
|---|---|---|
| `control.address` | `"192.168.1.10"` | 接收两个 Agent 的控制连接 |
| `tcp.address` | `"192.168.1.10"` | 接收 TLS 业务连接 |
| `network_ports[0].address` | `"192.168.1.10"` | 向两个 Agent 宣告数据入口，保留 `label` 为 `default` |

先检查集群参数，再安装节点证书并核验实际 IP。第一条命令成功时无输出。

```bash
relayweave-node --check-cluster-config ./node.json
sudo relayweave-provision-node --install-certs ./node-master-1.zip --verify-host 192.168.1.10
```

部署配置并创建 Master 的吊销清单。**仅全新集群首次部署可用 `--init-revoked`。已有集群必须使用当前可信清单。**

```bash
sudo relayweave-provision-node --config ./node.json --init-revoked
sudo relayweave-node --check-config /etc/relayweave/node.json
```

确认输出包含 `Node role=master node_id=master-1`，且 `control` 和 `tcp` 分别指向服务器 IP 的 18443 和 18444 端口。启动后确认状态为 `active (running)`。

```bash
sudo systemctl start relayweave-node
sudo systemctl status relayweave-node --no-pager
```

### 4. 服务器用 Producer 发布网页

在**服务器另开一个终端**，用普通用户启动测试网页，保持前台运行。只发布新建的 `www` 目录，避免暴露证书包。

```bash
mkdir "$HOME/relayweave-demo/www"
echo 'hello relayweave' > "$HOME/relayweave-demo/www/index.html"
python3 -m http.server 8000 --bind 127.0.0.1 --directory "$HOME/relayweave-demo/www"
```

回到服务器原终端，直连网页应返回 `hello relayweave`。

```bash
curl --noproxy '*' -fsS --max-time 5 http://127.0.0.1:8000/
```

复制发布端模板。**只改 `server.host`**，填入服务器 IP `"192.168.1.10"`。保留 `services[0].target_host` 为 `"127.0.0.1"`，因为网页和 Producer 在同一台服务器上。模板已授权 `demo-consumer` 访问 `demo-web/tls`。

```bash
cp /usr/share/relayweave-agent/agent.producer.example.json agent.json
nano agent.json
```

安装发布端证书，部署配置，并从 Master 的清单初始化发布端独立的 `agent-revoked.json`。

```bash
sudo relayweave-provision-agent --install-certs ./agent-demo-producer.zip --verify-certs
sudo relayweave-provision-agent --config ./agent.json --revoked-file /etc/relayweave/revoked.json
sudo relayweave-agent --check-config /etc/relayweave/agent.json
```

确认输出包含 `Agent role=producer device=demo-producer` 和 `services=1`，再启动发布端。

```bash
sudo systemctl start relayweave-agent
sudo journalctl -u relayweave-agent -n 50 -f
```

看到 `Service registered service=demo-web/tls` 后按 Ctrl+C 退出日志查看。保持服务器上的服务和网页运行，转到客户机。

### 5. 客户机安装并启动 Consumer

以下命令在**客户机**执行。只安装 Agent，确认版本与服务器一致。

```bash
cd "$HOME/relayweave-demo"
sudo apt update
sudo apt install ./relayweave-agent_*.deb openssl curl nano
relayweave-agent --version
```

复制消费端模板。**只改 `server.host`**，填入服务器 IP `"192.168.1.10"`。保留 `forwards[0].listen_address` 为 `"127.0.0.1"`，使入口只供客户机本地应用访问。保留 `peer_id` 为 `"demo-producer"`。

```bash
cp /usr/share/relayweave-agent/agent.consumer.example.json agent.json
nano agent.json
```

安装消费端证书并部署配置。纯 Consumer 首次连接后会自动缓存吊销清单。

```bash
sudo relayweave-provision-agent --install-certs ./agent-demo-consumer.zip --verify-certs
sudo relayweave-provision-agent --config ./agent.json
sudo relayweave-agent --check-config /etc/relayweave/agent.json
```

确认输出包含 `Agent role=consumer device=demo-consumer` 和 `demo-web/tls listen=127.0.0.1:18080`，再启动消费端。

```bash
sudo systemctl start relayweave-agent
sudo journalctl -u relayweave-agent -n 50 -f
```

看到 `Service located service=demo-web/tls` 后按 Ctrl+C 退出日志查看。

### 6. 在客户机验证转发

在**客户机**浏览器打开 [http://127.0.0.1:18080/](http://127.0.0.1:18080/)，或执行以下命令。

```bash
curl --noproxy '*' -fsS --max-time 5 http://127.0.0.1:18080/
```

收到 `hello relayweave` 即验证成功。若客户机连不上 Master，先检查 `server.host`、节点证书的 IP SAN 和 TCP 18443。若已发现服务但访问失败，检查 `network_ports` 宣告地址、TCP 18444 和服务器上的网页，详见[故障定位](#故障定位)。

本例使用 `systemctl start`，未启用开机自启。实验结束后，先在**客户机**停止 Consumer。

```bash
sudo systemctl stop relayweave-agent
```

再在**服务器**停止 Producer 和 Master，并在网页终端按 Ctrl+C。

```bash
sudo systemctl stop relayweave-agent relayweave-node
```

## 配置参考

[公共段](#公共段) · [证书与吊销](#谁信任谁) · [Node](#node) · [Agent](#agent) · [Proxy](#proxy) · [Dashboard](#dashboard) · [配置检查](#编辑与跨实例检查) · [健康判据](#分阶段判断健康状态)

[examples/](examples/) 集中存放各组件的配置模板和新集群的空吊销清单。每个进程只需选择一份适用的配置模板，复制到自己的运行目录后修改。

每个进程读取一个 JSON 对象。同一对象内不允许重复键。表中用点号表示嵌套字段，`[]` 表示数组元素。**必填**指所在对象出现时必须填写，**可选**后的值是省略时的程序默认值。示例文件会覆盖部分默认值。除 Dashboard 明列的兼容项外，解析器拒绝未知字段。

- **端口**均为整数 `1–65535`。同一进程中，同传输协议、同 IP 族、同端口的监听地址不能相同或与通配地址重叠。TCP 与 UDP 可以用相同端口号。
- **毫秒**字段均为整数 `1–3600000`，范围含两端。**无符号 64 位整数**范围为 `0–18446744073709551615`。
- **服务名**为 1–64 个 ASCII 字母、数字、点、下划线或连字符。**设备 ID** 使用相同字符集和长度，首字符还必须是字母或数字。**Node ID** 是独立的标识，长 1–256 字节，不能为保留值 `all`。

### 公共段

`log` 和 `channel` 均为可选对象，省略等同于 `{}`。`log` 适用于 Node、Agent 和 Proxy。`channel` 适用于 Node 和 Agent 的控制连接，包括节点间控制连接。Dashboard 只使用其中的握手超时。

| 字段 | 要求与默认值 | 有效范围 | 含义 |
|---|---|---|---|
| `log.debug_enable` | 可选，`false` | 布尔值 | 输出调试日志 |
| `channel.handshake_timeout_ms` | 可选，`5000` | 1–3600000 | TLS 握手及后续身份确认各阶段的等待期限 |
| `channel.disconnect_timeout_ms` | 可选，`3000` | 1–3600000 | 等待 TLS 正常关闭的期限 |
| `channel.heartbeat_interval_ms` | 可选，`5000` | 1–3600000，须小于心跳超时 | 发送心跳的间隔 |
| `channel.heartbeat_timeout_ms` | 可选，`30000` | 1–3600000，须大于心跳间隔 | 持续收不到完整控制帧时断开连接的期限 |
| `channel.max_queued_messages` | 可选，`100` | 1–10000 | 每条控制连接的收、发队列各自的容量，任一队列溢出时关闭连接 |

## 谁信任谁

Node、Agent、Dashboard **必填** `certificate` 对象。下表的 CA 列对应其中的同名字段，列出文件名的字段均为**必填**。Server CA 和 Client CA 必须分开。每台设备独用密钥。

| 组件 | 本机证书 | `ca_file` | `server_ca_file` | `business_ca_file` |
|---|---|---|---|---|
| Node（Master / Slave） | Server CA 签发的节点证书 | `client-ca.pem` 验证 Agent 和 Dashboard | `server-ca.pem` 验证集群节点和本机证书链 | 不接受 |
| Agent（发布 / 消费 / 双向） | Client CA 签发的设备证书 | `server-ca.pem` 验证入口 Node | 不接受 | `client-ca.pem` 验证业务对端和本机证书链，即使只用明文业务也必填 |
| Dashboard | Client CA 签发的独立 `dashboard` 证书 | `server-ca.pem` 验证入口 Node | 不接受 | 可选，默认省略，忽略其值 |
| 独立 Proxy | 无 | 不接受 | 不接受 | 不接受 |

CA、证书链、私钥和显式指定的吊销清单均使用已有文件的非空路径，相对路径从 **JSON 所在目录** 解析。

| `certificate` 字段 | 要求与默认值 | 有效值与用途 |
|---|---|---|
| `certificate_chain` | 必填 | PEM 证书链，叶证书在前。Node 证书需含 IP 或 DNS SAN，设备证书的 URI SAN 标识角色和设备 ID |
| `private_key` | 必填 | 与本机叶证书匹配的 PEM 私钥 |
| `server_name`（Agent） | 可选，默认 `server.host` | 字符串，控制 TLS SNI。空串关闭 SNI。入口证书始终按 `server.host` 校验 |
| `server_name`（Dashboard） | 可选，默认空串 | 非空时用该名称校验入口证书，省略或空串时用 `server.host`。填入的 IP 或 DNS 名应与 SAN 匹配 |

Node 不接受 `server_name`。Dashboard 若在 `certificate_chain` 同目录找到 `client-ca.pem`，会调用 OpenSSL 校验本机证书链并检查两个 CA 是否分离。缺少该文件时跳过本机链验证，仍检查角色、用途、有效期和密钥。

### 吊销清单

| 组件 | `certificate.revoked_file` 要求与默认值 | 用途 |
|---|---|---|
| Master / Slave | 必填，已有的清单文件 | Master 维护权威清单，Slave 从 Master 同步到本机 |
| 发布服务的 Agent（含双向） | 必填，已有的清单文件 | 只要 `services` 非空就必须提供，启动时读取，连接后同步 |
| 无发布服务的 Agent（含纯 Consumer） | 可选，默认在配置文件全名后追加 `.revoked.json` | 例如 `agent.json.revoked.json`。自动缓存存在时读取，缺失时从版本 0 开始，首次同步后创建。显式指定时文件必须已存在 |
| Dashboard | 可选，默认省略，任意值均忽略 | 通过控制连接查询清单，无本地吊销缓存 |

各进程独用可更新的清单文件，目录应可写。`--check-config` 不创建自动缓存。新集群可从 [revoked.example.json](examples/revoked.example.json) 初始化，已有集群应分发当前可信清单。

## Node

[本机最小 Master](examples/node.minimal.example.json) · [Master 完整示例](examples/node.example.json) · [Slave 示例](examples/node.slave.example.json)

**必填**顶层字段为 `bandwidth_mbps`、`cluster`、`network_ports`、`control`、`tcp`、`udp` 和 [`certificate`](#谁信任谁)。可选 [`log`、`channel`](#公共段)。单节点也要配置集群端口，角色选 `master`。

### 集群与宣告地址

| 字段 | 要求 | 有效范围与含义 |
|---|---|---|
| `bandwidth_mbps` | 必填 | 正的无符号 64 位整数，单位 Mbit/s。用于估算可用带宽比例和选路，实际限速由下方收发速率控制 |
| `cluster.role` | 必填 | `master` 监听集群控制连接，`slave` 主动连接 Master |
| `cluster.node_id` | 必填 | 集群内唯一的 Node ID，用于成员识别和路径选择 |
| `cluster.address` | 必填 | Master 填本机监听 IPv4，可用 `0.0.0.0`。Slave 填可达的 Master IP 或主机名，同时用于校验 Master 证书 |
| `cluster.control_port` | 必填 | 集群控制 TCP 端口。Slave 填 Master 监听的端口，区别于 Agent 使用的 `control.port` |
| `cluster.tcp_port` | 必填 | 节点间 TCP 数据端口，绑定本机 `tcp.address`，全群一致 |
| `cluster.udp_port` | 必填 | 节点间 UDP 数据端口，绑定本机 `udp.address`，全群一致 |
| `network_ports` | 必填 | 1–4 个宣告地址对象。与 `node_id` 一起编码为 CBOR 后不得超过 2048 字节 |
| `network_ports[].label` | 必填 | 非空字符串，节点内唯一，必须有一个 `default` |
| `network_ports[].address` | 必填 | 该网络中可达的单播 IPv4，排除 `0.0.0.0`、组播和 `255.255.255.255`。仅 `default` 还可填主机名 |

`network_ports` 只宣告地址。Agent 探测或接入数据端口时，按自身 `network_label` 精确匹配每个 Node，未命中就用该节点的 `default`。两个 Node 互连时，取双方共有的非 `default` 标签中字典序最小的一个，没有则用 `default`。数组顺序不影响选择，控制连接仍使用显式配置的入口地址。

### 控制与数据监听

| 字段 | 要求与默认值 | 有效范围与含义 |
|---|---|---|
| `control.address`、`control.port` | 均必填 | 本机 IPv4 和 TCP 端口，接受 Agent、Dashboard 的 mTLS 控制连接 |
| `control.max_connections` | 可选，`1000` | 1–1000，控制会话上限，同时限制多节点中继会话数 |
| `control.max_services` | 可选，`256` | 1–256，本节点注册服务总数上限 |
| `control.max_services_per_session` | 可选，`16` | 1–256，每条控制会话的注册上限，不得超过 `max_services` |
| `control.dashboard_admin_id` | 可选，默认省略，只读 | 仅 Master 可填合法设备 ID。仅当 `dashboard` 证书 ID 匹配且经本机回环直连 Master 时允许管理吊销 |
| `tcp.address`、`tcp.port` | 均必填 | 本机 IPv4 和 TCP 端口，供 `tcp`、`tls` 业务共用 |
| `udp.address`、`udp.port` | 均必填 | 本机 IPv4 或 IPv6 和 UDP 端口，供 `udp`、`dtls` 业务共用 |
| `tcp.max_setup_connections` | 可选，`1000` | 1–1000，等待绑定到中继的 TCP 连接数上限 |
| `tcp.max_relays` | 可选，`512` | 1–10000，TCP 和 TLS 共用的并发中继上限 |
| `udp.max_relays` | 必填 | 1–10000，UDP 和 DTLS 共用的并发中继上限 |
| `tcp.setup_timeout_ms`、`udp.setup_timeout_ms` | 可选，各 `8000` | 1–3600000，分别限制中继建立时间，TCP 还用它限制未绑定连接的等待时间 |

升级时，旧配置中显式填写的 `tcp.max_relays` 仍然生效。512 条单跳 TCP/TLS 中继仅在 Node 上就需要 1024 个数据连接描述符，控制连接和监听端口还需额外空间。Deb 包为 Node、Agent 和 Proxy 分别设置了 4096 的软上限，详见[文件描述符上限](docs/RelayWeave打包与安装.md#文件描述符上限)。

### 双向限速

以下四个字段直接写在 `tcp` 或 `udp` 对象内，按中继会话、方向独立计量。速率单位为字节/秒，突发容量单位为字节。

| 字段 | 要求与默认值 | 有效范围与含义 |
|---|---|---|
| `rx_bytes_per_second` | 可选，`0` | 无符号 64 位整数，Producer → Consumer，0 不限速 |
| `tx_bytes_per_second` | 可选，`0` | 无符号 64 位整数，Consumer → Producer，0 不限速 |
| `rx_max_burst_bytes` | 可选，`0`，UDP 接收限速时必填 | 无符号 64 位整数，接收方向令牌桶容量 |
| `tx_max_burst_bytes` | 可选，`0`，UDP 发送限速时必填 | 无符号 64 位整数，发送方向令牌桶容量 |

TCP 令牌不足时等待。UDP 必须一次扣足整个数据报的令牌，否则丢包。**UDP 任一方向速率非零时，必须显式配置同方向的正数突发容量**。容量为零会丢弃所有非空数据报，容量小于单个报文时该报文也永远无法通过。

## Agent

[Producer 示例](examples/agent.producer.example.json) · [Consumer 示例](examples/agent.consumer.example.json) · [完整示例](examples/agent.example.json)

**必填**对象为 `server` 和 [`certificate`](#谁信任谁)。角色来自设备证书。`producer` 只能发布，`consumer` 只能消费 `tls`、`dtls`，完整 `agent` 可同时发布和消费四种协议。`dashboard` 证书不能运行 Agent。

### 入口与超时

[`log`、`channel`](#公共段)、`routing`、`relay`、`reconnect` 均为可选对象，默认 `{}`。

| 字段 | 要求与默认值 | 有效范围与含义 |
|---|---|---|
| `server.host` | 必填 | 非空 IP 或主机名，指向入口 Node，必须与入口证书 SAN 匹配 |
| `server.port` | 必填 | 入口 Node 的 `control.port` |
| `server.connect_timeout_ms` | 可选，`5000` | 1–3600000，解析和连接入口、数据端口及目标时各阶段的超时，业务建立还受总期限约束 |
| `network_label` | 可选，`"default"` | 非空字符串，选择 Node 的[探测和数据地址](#集群与宣告地址) |
| `routing.max_nodes` | 可选，`4` | 1–8，路径的节点数上限，包含数据入口和服务所在节点 |
| `relay.open_timeout_ms` | 可选，`8000` | 1–3600000，建立一次中继的总期限 |
| `relay.udp_idle_timeout_ms` | 可选，`60000` | 1–3600000，回收空闲 UDP / DTLS 会话的时间阈值 |
| `reconnect.initial_delay_ms` | 可选，`500` | 1–3600000，控制连接首次重试前的等待时间，不能大于 `max_delay_ms` |
| `reconnect.max_delay_ms` | 可选，`10000` | 1–3600000，连续失败时等待时间逐次翻倍至此上限，连接成功后重置 |

### 发布与消费

每个 Agent 最多同时保留 **750 条 TCP/TLS 会话**和 **250 条 UDP/DTLS 会话**。发布端和消费端共享所属传输类型的名额，两类名额互不借用。所有 UDP/DTLS 监听器合计最多同时建立 100 条消费端关联，已就绪的关联只占用会话名额。

`services` 和 `forwards` 均为可选对象数组，默认各为 `[]`。发布端和消费端须匹配**服务名和协议**。协议必填，取小写 `tcp`、`tls`、`udp` 或 `dtls`。前两种连接本地 TCP 服务，后两种连接本地 UDP 服务。`tls`、`dtls` 的加密和设备认证在两端 Agent 之间完成。

| 发布字段 | 要求与默认值 | 有效范围与含义 |
|---|---|---|
| `services` | 可选，`[]` | 0–256 个服务，实际注册还受 Node 的总量和单会话上限约束。非空时必须配置 [`revoked_file`](#吊销清单) |
| `services[].name` | 必填 | 服务名，同一配置内不可重复，即使协议不同也不可重名 |
| `services[].target_host` | 必填 | 非空 IP 或主机名，由发布端 Agent 解析和访问 |
| `services[].target_port` | 必填 | 目标应用监听的端口 |
| `services[].protocol` | 必填 | 四种业务协议之一，决定传输方式与是否加密 |
| `services[].allowed_peer_ids` | 可选，默认省略 | 仅 `tls`、`dtls` 可填，值为不重复的设备 ID 数组 |

发布端按对端证书判断 `allowed_peer_ids`，三种写法的权限不同。

| 写法 | 可访问该服务的设备 |
|---|---|
| 省略 | 仅完整 `agent`，受限 `consumer` 无权访问 |
| `[]` | 拒绝所有设备 |
| `["phone-042", "admin-laptop"]` | 仅列出的 `agent` 或 `consumer`，未列出的完整 `agent` 也会被拒绝 |

| 消费字段 | 要求与默认值 | 有效范围与含义 |
|---|---|---|
| `forwards` | 可选，`[]` | 零个或多个本地监听映射，解析器未设条数上限 |
| `forwards[].service` | 必填 | 待发现的服务名，对应发布端 `services[].name` |
| `forwards[].protocol` | 必填 | 与发布端相同的业务协议，决定本地监听 TCP 还是 UDP |
| `forwards[].listen_address` | 必填 | 本机 IPv4 或 IPv6 地址。仅供本机应用使用时填回环地址 |
| `forwards[].listen_port` | 必填 | 本地应用连接的端口，须避免与其他映射的同类监听重叠 |
| `forwards[].peer_id` | `tls`、`dtls` 必填，`tcp`、`udp` 禁填 | 期望的**发布端设备 ID**，必须与对端证书匹配 |
| `forwards[].path` | 可选，`[]` | 0–8 个不重复的 **Node ID**，空数组自动选路，非空时给出完整优先路径 |

例如 `"path": ["edge", "core", "service-node"]` 表示从 `edge` 接入数据，经 `core` 到达服务所在的 `service-node`。主控 Node 可以不在路径中。运行时若路径超过 `routing.max_nodes`、末项与发现结果不符、拓扑过期或探测显示不可达，Agent 会回退到自动选路。`peer_id` 校验始终独立于选路。

## Proxy

[Proxy 示例](examples/proxy.example.json) 提供 HTTP 和 SOCKS5 出口。**必填** `proxy` 对象，可用 `{}` 接受默认值。[`log`](#公共段) 可选。`socks5`、`http` 各为可选对象，省略即关闭对应监听，**至少配置一个**。Proxy 本身不做用户认证，建议绑定回环地址，通过 Agent 的加密服务限制访问。

| 字段 | 要求与默认值 | 有效范围与含义 |
|---|---|---|
| `proxy.max_connections` | 可选，`512` | 1–1000，两个监听共用的并发会话上限 |
| `proxy.handshake_timeout_ms` | 可选，`10000` | 1–3600000，等待客户端 HTTP 请求头或 SOCKS5 协商的期限 |
| `proxy.connect_timeout_ms` | 可选，`10000` | 1–3600000，解析并连接上游的期限，也用于 UDP 目标解析 |
| `proxy.udp_max_targets` | 可选，`256` | 1–4096，每个 SOCKS5 UDP 关联可记录的目标数及域名解析缓存条数上限 |
| `proxy.udp_target_timeout_ms` | 可选，`60000` | 1–3600000，UDP 关联内的目标记录和域名缓存有效期。进程共享的 DNS 成功结果缓存还受 30 秒上限约束 |
| `socks5.address`、`socks5.port` | 启用时均必填 | 本机 IPv4 或 IPv6 地址与 SOCKS5 TCP 监听端口 |
| `socks5.allow_udp` | 可选，无白名单时 `true`，有白名单时 `false` | 布尔值，允许或禁止 UDP ASSOCIATE |
| `socks5.allowed_targets` | 可选，默认省略，不限制目标 | SOCKS5 CONNECT 目标数组，`[]` 拒绝全部，非空时仅允许匹配的 IP 和端口 |
| `socks5.allowed_targets[].address` | 必填 | 目标 IPv4 或 IPv6 字面量。客户端请求域名时按解析结果逐个过滤 |
| `socks5.allowed_targets[].port` | 必填 | 与该 IP 配对的目标端口 |
| `http.address`、`http.port` | 启用时均必填 | 本机 IPv4 或 IPv6 地址与 HTTP 代理的 TCP 监听端口 |
| `http.max_header_bytes` | 可选，`32768` | 1024–1048576 字节，限制 HTTP 头和分块解析缓冲区大小 |

**启用 UDP 与配置 `allowed_targets` 互斥**。只要出现该列表（包括 `[]`），`allow_udp` 就只能省略或写 `false`。白名单不限制 HTTP 出口，需要限制全部出口时应同时检查是否启用了 `http`。

## Dashboard

[Dashboard 示例](examples/dashboard.example.json) 使用独立的控制连接采集集群状态。**必填**对象为 `server` 和 [`certificate`](#谁信任谁)，可选对象 `channel` 默认为 `{}`。生效的字符串字段均不能包含空字符（NUL）。HTTP 固定监听 `127.0.0.1`。

| 生效字段 | 要求与默认值 | 有效范围与含义 |
|---|---|---|
| `server.host`、`server.port` | 均必填 | 入口 Node 的非空主机名或 IP 和 `control.port`。吊销管理需经回环连接 Master |
| `server.connect_timeout_ms` | 可选，`5000` | 1–3600000，建立 TCP 连接的超时 |
| `channel.handshake_timeout_ms` | 可选，`5000` | 1–3600000，TLS 握手和节点身份确认的等待期限 |
| `certificate.ca_file`、`certificate.certificate_chain`、`certificate.private_key` | 均必填 | Server CA、Dashboard 证书链及对应私钥的文件路径 |
| `certificate.server_name` | 可选，默认空串 | 字符串，非空时覆盖入口证书校验名称，否则使用 `server.host` |

为兼容 Agent 格式，下列字段均**可选，默认省略**。Dashboard 接受任意 JSON 值，忽略其内容，不使用 Agent 的默认值或范围。

- 顶层的 `log`、`network_label`、`routing`、`relay`、`reconnect`、`services`、`forwards`。
- `certificate.business_ca_file`、`certificate.revoked_file`。
- `channel.disconnect_timeout_ms`、`channel.heartbeat_interval_ms`、`channel.heartbeat_timeout_ms`、`channel.max_queued_messages`。

### Dashboard 命令行

用 `relayweave-dashboard [选项] FILE` 启动，源码运行时用 `python3 dashboard/dashboard.py [选项] FILE`。配置路径 `FILE` 必填，查看帮助或版本时除外。

| 选项 | 要求与默认值 | 范围与含义 |
|---|---|---|
| `--http-port` | 可选，`5000` | 1–65535，本机 HTTP 端口 |
| `--poll-interval` | 可选，`2` 秒 | 有限数，`0 < 秒数 ≤ 3600`，集群查询间隔 |
| `--database` | 可选，程序目录下的 `dashboard.sqlite3` | SQLite 文件路径。相对路径从工作目录解析，systemd 服务指定 `/var/lib/relayweave-dashboard/history.sqlite3` |
| `--max-db-bytes` | 可选，`52428800`（50 MiB） | 正整数，超过阈值时定期清理较旧样本。历史最多保留 7 天 |
| `--disable-ip-lookup` | 可选，默认允许查询 | 无参数，禁止对外查询 IP 位置 |
| `--check-config` | 可选，默认正常启动 | 无参数，只检查配置与证书，不连接 Node、不监听、不打开或创建 SQLite |
| `-h` / `--help`、`--version` | 可选，默认关闭 | 无参数，打印帮助或版本后退出 |

## 分阶段判断健康状态

| 阶段 | 成功信号 | 失败时先查 |
|---|---|---|
| 本机 | 四组件均可运行 `--check-config FILE`，成功返回 0 | 78 表示配置、证书或清单错误，修正后手动启动。预检不占端口，不探测远端 |
| 控制 | Agent 日志出现 `Control [+]` | Master 是否启动、入口可达性、双 CA 方向、实际连接地址的 SAN、时钟 |
| 发现 | 发布端 `Service registered`，消费端 `Service located` | 服务名、协议、重名注册与清单版本 |
| 业务 | `Relay [+]` 且收到目标响应 | 本地端口、业务证书、peer_id、发布端授权日志和目标可达性 |
| 可选监控 | 访问本机 `/api/health`，HTTP 200 表示接口响应，JSON 的 `ok: true` 才表示连接有效且所有已知节点近期均有报告 | 检查入口连接与未更新的节点 |

## 编辑与跨实例检查

VS Code 通过 [.vscode/settings.json](.vscode/settings.json) 为 `node.json`、`agent.json`、`proxy.json`、`dashboard.json` 和对应示例自动关联 [四份 JSON Schema](schemas/)。配置中不要写 `$schema`。Schema 提供字段提示和基本校验，启动前还要用对应组件检查实际文件、跨字段约束和本机证书。

```sh
relayweave-node --check-config /path/to/node.json
relayweave-agent --check-config /path/to/agent.json
relayweave-proxy --check-config /path/to/proxy.json
relayweave-dashboard --check-config /path/to/dashboard.json
```

同一集群的各份配置可再用 [离线检查器](scripts/check_cluster_configs.py) 比对。需要 Python 3 和 cryptography。将下列路径替换为实际文件路径。

```sh
python3 scripts/check_cluster_configs.py \
  --node /path/to/node.json \
  --agent /path/to/producer/agent.json \
  --agent /path/to/consumer/agent.json
```

每个参数可重复，按 `--node 主机名=路径`、`--agent 主机名=路径`、`--dashboard 主机名=路径` 标注部署主机，省略时归入同一台 local。传入所有相关发布端和消费端，检查 Dashboard 时须同时提供 Master。工具按配置相对路径读取叶证书，比较服务、协议、peer_id、授权和同机清单路径，并检查节点 ID 是否重复、集群数据端口是否一致、Slave 的控制端口是否与 Master 一致。管理模式另比较 Dashboard 身份、回环入口和 Master SAN。它不读私钥、不验签、不解析外部 DNS、不连接节点，也无法推断未提供的实例或被改写的部署路径。冲突返回 78。

添加 `--check-revocations` 可只读比较一个 Master 和所提供实例的本地吊销文件。请先逐份预检。规则按设备 ID 和指纹集合比较，忽略顺序及 Master 的设备标签。同版本不同规则或本地版本领先时返回 78。落后时提示等待同步，缺失的隐式缓存可跳过。该选项不会修复文件或修改版本。

检查器还会对照 Master SAN 检查 Slave 的 `cluster.address`。Agent 和只读 Dashboard 仅在回环同机或具体监听地址和端口能唯一对应 Node 时检查证书名称。遇到 NAT、外部 DNS 或有多个候选时，请根据提示在对应 Node 部署时用 `--verify-host` 明确检查。无需把全部宣告地址加入 SAN。

## 故障定位

| 现象或日志 | 首先检查 |
|---|---|
| systemd 退出码 78 | 用实际运行账户执行 `--check-config`，Dashboard 另看历史库错误。修正后手动启动 |
| `Consumer credential cannot configure services` | 使用 [Consumer 示例](examples/agent.consumer.example.json)，移除发布服务 |
| `peer_id mismatch` | 将消费端 `peer_id` 与发布端证书中的设备 ID 逐字核对 |
| `mode=agent-only` 或 `mode=deny-all` | 发布端省略了白名单或使用了空数组。受限 Consumer 需显式授权 |
| TCP/TLS 消费端报 `attach: End of file` | 连接编号尚未读完，数据连接就已关闭。查实际入口 Node 的 `Transfer rejected TCP setting_up=` 和 `tcp.max_setup_connections`。使用 1.1.0 发布版 Node 时，另查同一来源 IP 的 `Blacklist ban listener=agent-data` |
| TCP/TLS 在 `validate` 或 `bind` 阶段报 `relay capacity reached` | 查相关 Node 的 `Relay capacity reached` 日志或 `relay.capacity` 事件。对照 `tcp.max_relays` 查看建立中（`opening`）、已就绪（`active`）和清理中（`closing`）的数量 |
| `business setup failed` 或等待业务确认失败 | 按服务名和时间查 Producer 日志，核对授权及目标端口 |
| `Revocation changes require a newer version` | 用 `--check-revocations` 对比可信 Master 快照，切勿重置线上清单 |
| Dashboard 只能查看 | 核实 Dashboard 证书 ID 与 Master 的 `control.dashboard_admin_id` 一致，并通过本机回环连接 |
| 控制握手报未知命令或缺失字段 | 在 Node、Agent、Dashboard 分别运行 `--version`，核对升级范围 |
| UDP 小包正常、大包丢失 | 核对相应方向的 burst、报文长度和路径 MTU。预检会提示低于最小分片预算的非零限速容量 |

## 常见问题与文档

- **没有证书时如何检查端口规划？** 用 `relayweave-node --check-cluster-config FILE`。实际端口占用须在启动时确认。多节点使用 [Slave 示例](examples/node.slave.example.json)，修改 Master 地址和自身宣告地址，统一集群数据端口。
- **换证是否会撤销旧证？** 不会。见[证书签发、续签、授权与吊销](docs/证书制作与部署.md)。不要用空模板覆盖线上清单。
- **如何安装和升级？** 见 [Linux Deb / Windows ZIP、构建与部署](docs/RelayWeave打包与安装.md)。Node、Agent、Dashboard 按同版本协同升级。
- **如何发布管理界面？** 见 [Dashboard 部署](dashboard/README.md)和[独立发布配置](examples/agent.dashboard.example.json)。只允许指定管理员设备，避免在同机部署通用 Proxy。
- [Producer](examples/agent.producer.example.json) · [Consumer](examples/agent.consumer.example.json) · [完整 Agent](examples/agent.example.json) · [HTTP 与 SOCKS5](docs/SOCKS5代理设计.md)
- [架构、路由、流控、配置参考与控制协议](docs/RelayWeave设计.md) · [测试入口](test/README.md) · [性能基准](benchmark/README.md)
