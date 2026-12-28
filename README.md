# RelayWeave

RelayWeave 把内网服务发布给持证设备。两端 Agent 主动连接 Node，使用服务名发现对端。适合跨网络访问开发环境、管理页面和 TCP / UDP 服务。多节点部署可根据链路质量选路。TLS / DTLS 在两端 Agent 间加密，Node 转发密文。普通 TCP / UDP 业务没有这层保护。

**贡献前请阅读 [CONTRIBUTING.md 中的 C++ / Asio 编码约束和日志规范](CONTRIBUTING.md)。**

```text
浏览器 → Consumer Agent ══ 单节点或多节点中继 ══ Producer Agent → Web / Proxy
               │              Node ↔ Node               │
               └── 控制 mTLS ────┬────── 控制 mTLS ─────┘
                                Master ← 本机 Dashboard（可选）
```

## 快速开始

在一台空闲的 Linux 测试机上，用一个 Master 和两个独立身份跑通 `demo-web/tls`。浏览器访问 Consumer 的 `127.0.0.1:18080`，Producer 将请求交给本机 `127.0.0.1:8000`。无需 Dashboard 或 Proxy。

在仓库根目录用 Bash 执行。先[构建或安装](docs/RelayWeave打包与安装.md) Node 和 Agent，准备 Python 3、OpenSSL、GnuPG、GNU tar、zip、unzip 和 curl。若使用本地构建，先执行 `export PATH="$PWD/build/node:$PWD/build/agent:$PATH"`。请确保端口 8000、18080 和 18443–18448 空闲。

**仅用于新建测试集群。** 以下命令生成一次性 CA 口令，无法用于后续增发。三个实例各用独立目录和密钥，空清单只用于这次实验。生产部署请按[离线签发说明](docs/证书制作与部署.md)保管 CA 和当前吊销清单。

```bash
(
set -eu
lab=$(mktemp -d)
echo "实验目录 $lab"
cat > "$lab/plan.json" <<EOF
{"output":"$lab/pki","nodes":[{"id":"master-1","sans":["127.0.0.1"]}],
 "devices":[{"id":"demo-producer","role":"producer"},{"id":"demo-consumer","role":"consumer"}]}
EOF
PROXY_SERVER_CA_PASSWORD="$(openssl rand -hex 24)" PROXY_CLIENT_CA_PASSWORD="$(openssl rand -hex 24)" \
  bash scripts/generate_certificates.sh --manifest "$lab/plan.json"
mkdir "$lab"/{node,producer,consumer,www}
cp node/node.minimal.example.json "$lab/node/node.json"
unzip -q "$lab/pki/deploy/node-master-1.zip" -d "$lab/node/certs"
cp revoked.example.json "$lab/node/revoked.json"
cp revoked.example.json "$lab/producer/agent-revoked.json"
relayweave-node --check-config "$lab/node/node.json"
for role in producer consumer; do
  cp "agent/agent.$role.example.json" "$lab/$role/agent.json"
  unzip -q "$lab/pki/deploy/agent-demo-$role.zip" -d "$lab/$role/certs"
  relayweave-agent --check-config "$lab/$role/agent.json"
done

echo 'hello relayweave' > "$lab/www/index.html"
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true; wait' EXIT
python3 -m http.server 8000 --bind 127.0.0.1 --directory "$lab/www" >"$lab/web.log" 2>&1 &
pids+=("$!")
relayweave-node "$lab/node/node.json" >"$lab/node.log" 2>&1 &
pids+=("$!")
for role in producer consumer; do
  relayweave-agent "$lab/$role/agent.json" >"$lab/$role.log" 2>&1 &
  pids+=("$!")
done
for attempt in {1..30}; do
  grep -q 'Service located service=demo-web/tls' "$lab/consumer.log" && break
  sleep 1
done
curl --noproxy '*' -fsS --max-time 5 http://127.0.0.1:18080/
)
```

收到 `hello relayweave` 即已完成端到端转发。命令结束时停止本次启动的进程。若未成功，请查看实验目录下的 `node.log`、`producer.log`、`consumer.log` 和 `web.log`，对照[故障定位表](#故障定位)。实验目录含私钥，排查完成后请删除该目录。

## 配置参考

[公共段](#公共段) · [证书与吊销](#谁信任谁) · [Node](#node) · [Agent](#agent) · [Proxy](#proxy) · [Dashboard](#dashboard) · [配置检查](#编辑与跨实例检查) · [健康判据](#分阶段判断健康状态)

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
| `channel.disconnect_timeout_ms` | 可选，`5000` | 1–3600000 | 等待 TLS 正常关闭的期限 |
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

各进程独用可更新的清单文件，目录应可写。`--check-config` 不创建自动缓存。新集群可从 [revoked.example.json](revoked.example.json) 初始化，已有集群应分发当前可信清单。

## Node

[本机最小 Master](node/node.minimal.example.json) · [Master 完整示例](node/node.example.json) · [Slave 示例](node/node.slave.example.json)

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
| `tcp.max_relays`、`udp.max_relays` | 均必填 | 各 1–10000，分别限制流式和数据报中继的并发数 |
| `tcp.setup_timeout_ms`、`udp.setup_timeout_ms` | 可选，各 `10000` | 1–3600000，分别限制中继建立时间，TCP 还用它限制未绑定连接的等待时间 |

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

[Producer 示例](agent/agent.producer.example.json) · [Consumer 示例](agent/agent.consumer.example.json) · [完整示例](agent/agent.example.json)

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
| `relay.open_timeout_ms` | 可选，`10000` | 1–3600000，建立一次中继的总期限 |
| `relay.udp_idle_timeout_ms` | 可选，`60000` | 1–3600000，回收空闲 UDP / DTLS 会话的时间阈值 |
| `reconnect.initial_delay_ms` | 可选，`500` | 1–3600000，控制连接首次重试前的等待时间，不能大于 `max_delay_ms` |
| `reconnect.max_delay_ms` | 可选，`10000` | 1–3600000，连续失败时等待时间逐次翻倍至此上限，连接成功后重置 |

### 发布与消费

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

[Proxy 示例](proxy/proxy.example.json) 提供 HTTP 和 SOCKS5 出口。**必填** `proxy` 对象，可用 `{}` 接受默认值。[`log`](#公共段) 可选。`socks5`、`http` 各为可选对象，省略即关闭对应监听，**至少配置一个**。Proxy 本身不做用户认证，建议绑定回环地址，通过 Agent 的加密服务限制访问。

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

[Dashboard 示例](dashboard/dashboard.example.json) 使用独立的控制连接采集集群状态。**必填**对象为 `server` 和 [`certificate`](#谁信任谁)，可选对象 `channel` 默认为 `{}`。生效的字符串字段均不能包含空字符（NUL）。HTTP 固定监听 `127.0.0.1`。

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
| `Consumer credential cannot configure services` | 使用 [Consumer 示例](agent/agent.consumer.example.json)，移除发布服务 |
| `peer_id mismatch` | 将消费端 `peer_id` 与发布端证书中的设备 ID 逐字核对 |
| `mode=agent-only` 或 `mode=deny-all` | 发布端省略了白名单或使用了空数组。受限 Consumer 需显式授权 |
| `business setup failed` 或等待业务确认失败 | 按服务名和时间查 Producer 日志，核对授权及目标端口 |
| `Revocation changes require a newer version` | 用 `--check-revocations` 对比可信 Master 快照，切勿重置线上清单 |
| Dashboard 只能查看 | 核实 Dashboard 证书 ID 与 Master 的 `control.dashboard_admin_id` 一致，并通过本机回环连接 |
| 控制握手报未知命令或缺失字段 | 在 Node、Agent、Dashboard 分别运行 `--version`，核对升级范围 |
| UDP 小包正常、大包丢失 | 核对相应方向的 burst、报文长度和路径 MTU。预检会提示低于最小分片预算的非零限速容量 |

## 常见问题与文档

- **没有证书时如何检查端口规划？** 用 `relayweave-node --check-cluster-config FILE`。实际端口占用须在启动时确认。多节点使用 [Slave 示例](node/node.slave.example.json)，修改 Master 地址和自身宣告地址，统一集群数据端口。
- **换证是否会撤销旧证？** 不会。见[证书签发、续签、授权与吊销](docs/证书制作与部署.md)。不要用空模板覆盖线上清单。
- **如何安装和升级？** 见 [Linux Deb / Windows ZIP、构建与部署](docs/RelayWeave打包与安装.md)。Node、Agent、Dashboard 按同版本协同升级。
- **如何发布管理界面？** 见 [Dashboard 部署](dashboard/README.md)和[独立发布配置](agent/agent.dashboard.example.json)。只允许指定管理员设备，避免在同机部署通用 Proxy。
- [Producer](agent/agent.producer.example.json) · [Consumer](agent/agent.consumer.example.json) · [完整 Agent](agent/agent.example.json) · [HTTP 与 SOCKS5](docs/SOCKS5代理设计.md)
- [架构、路由、流控、配置参考与控制协议](docs/RelayWeave设计.md) · [测试入口](test/README.md) · [性能基准](benchmark/README.md)
