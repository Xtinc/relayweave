# RelayWeave

RelayWeave 把内网服务发布给持证设备。两端 Agent 主动连接 Node，使用服务名发现对端。适合跨网络访问开发环境、管理页面和 TCP / UDP 服务。多节点部署可根据链路质量选路。TLS / DTLS 在两端 Agent 间加密，Node 转发密文。普通 TCP / UDP 业务没有这层保护。

**贡献前请阅读 [CONTRIBUTING.md 中的 C++ / Asio 编码约束和日志规范](CONTRIBUTING.md)。**

```text
浏览器 → Consumer Agent ══ 单节点或多节点中继 ══ Producer Agent → Web / Proxy
               │              Node ↔ Node               │
               └── 控制 mTLS ────┬────── 控制 mTLS ─────┘
                                Master ← 本机 Dashboard（可选）
```

## 谁信任谁

| 组件 | 本机证书 | ca_file | server_ca_file | business_ca_file |
|---|---|---|---|---|
| Node（Master / Slave） | Server CA 签发的 server.pem | client-ca.pem，验证设备 | server-ca.pem，验证集群节点 | — |
| Agent（发布 / 消费 / 双向） | Client CA 签发的 client.pem | server-ca.pem，验证入口 | — | client-ca.pem，验证业务对端 |
| Dashboard | Client CA 签发的 dashboard 身份 | server-ca.pem，验证入口 | — | — |
| 独立 Proxy | 无，提供 HTTP 和 SOCKS5 出口 | — | — | — |

每台设备独用密钥。发布端的 TLS / DTLS 服务省略 `allowed_peer_ids` 时只接受完整 `agent`，空数组拒绝所有设备。受限 Consumer 必须被显式列入，且在 `peer_id` 指定 Producer。Dashboard 默认只读，仅在 Master 上显式指定本机管理员 ID 后才可管理吊销。

## 5 分钟 Quick Start · 单节点 TLS

使用已安装 Node 和 Agent 的隔离 Linux 测试机，在仓库根目录打开 Bash。需要 Python 3、OpenSSL、GnuPG、zip、unzip 和 curl。若已自行构建，可先执行 `export PATH="$PWD/build/node:$PWD/build/agent:$PATH"`。仅用于全新测试集群，集群数据端口可能监听所有接口，请限制外部访问。生产环境在离线机签发，按角色分发 ZIP，私有备份不下发。

**1. 创建全新工作目录并签发三个独立身份。** 以下命令只为本次临时实验生成随机 CA 口令，退出后无法再用备份续签。

```bash
set -eu
lab=$(mktemp -d)
echo "$lab"
cat >"$lab/plan.json" <<EOF
{"output":"$lab/pki","nodes":[{"id":"master-1","sans":["127.0.0.1"]}],
 "devices":[{"id":"demo-producer","role":"producer"},{"id":"demo-consumer","role":"consumer"}]}
EOF
PROXY_SERVER_CA_PASSWORD="$(openssl rand -hex 24)" PROXY_CLIENT_CA_PASSWORD="$(openssl rand -hex 24)" \
  bash scripts/generate_certificates.sh --manifest "$lab/plan.json"
mkdir "$lab"/{node,producer,consumer,www}
unzip -q "$lab/pki/deploy/node-master-1.zip" -d "$lab/node/certs"
for role in producer consumer; do
  unzip -q "$lab/pki/deploy/agent-demo-$role.zip" -d "$lab/$role/certs"
  cp "agent/agent.$role.example.json" "$lab/$role/agent.json"
done
sed -e 's/203\.0\.113\.10/127.0.0.1/g' -e 's/0\.0\.0\.0/127.0.0.1/g' node/node.example.json >"$lab/node/node.json"
cp revoked.example.json "$lab/node/revoked.json"
cp revoked.example.json "$lab/producer/agent-revoked.json"
echo 'hello relayweave' >"$lab/www/index.html"
```

**2. 在同一终端预检并启动。** 纯 Consumer 省略吊销文件，首次同步后才会创建缓存。已有集群必须导入当前可信清单，各进程独用文件。

```bash
relayweave-node --check-config "$lab/node/node.json"
for role in producer consumer; do relayweave-agent --check-config "$lab/$role/agent.json"; done
python3 -m http.server 8000 --bind 127.0.0.1 --directory "$lab/www" >"$lab/web.log" 2>&1 & web=$!
relayweave-node "$lab/node/node.json" >"$lab/node.log" 2>&1 & node=$!
relayweave-agent "$lab/producer/agent.json" >"$lab/producer.log" 2>&1 & producer=$!
relayweave-agent "$lab/consumer/agent.json" >"$lab/consumer.log" 2>&1 & consumer=$!
for attempt in {1..30}; do
  grep -q 'Service located service=demo-web/tls' "$lab/consumer.log" && break
  sleep 1
done
curl -fsS --noproxy '*' --retry 15 --retry-all-errors --retry-delay 1 --max-time 5 http://127.0.0.1:18080/
```

看到 `hello relayweave` 表示本地 HTTP 请求经 `demo-web/tls` 抵达目标。完成后在原终端执行 `kill "$consumer" "$producer" "$node" "$web"`，妥善清理含私钥的实验目录。测试无需部署 Dashboard 或 Proxy。

## 分阶段判断健康状态

| 阶段 | 成功信号 | 失败时先查 |
|---|---|---|
| 本机 | 四组件均可运行 `--check-config FILE`，成功返回 0 | 78 表示配置、证书或清单错误，修正后手动启动。预检不占端口，不探测远端 |
| 控制 | Agent 日志出现 `Control [+]` | Master 是否启动、入口可达性、双 CA 方向、实际连接地址的 SAN、时钟 |
| 发现 | 发布端 `Service registered`，消费端 `Service located` | 服务名、协议、重名注册与清单版本 |
| 业务 | `Relay [+]` 且收到目标响应 | 本地端口、业务证书、peer_id、发布端授权日志和目标可达性 |
| 可选监控 | 访问本机 `/api/health`，HTTP 200 表示接口响应，JSON 的 `ok: true` 才表示连接有效且所有已知节点近期均有报告 | 检查入口连接与未更新的节点 |

## 编辑与跨实例检查

VS Code 通过 [.vscode/settings.json](.vscode/settings.json) 自动关联 [四份 Schema](schemas/)。请沿用组件文件名，配置中不要写 `$schema`。提示只辅助编辑，启动前逐份运行组件的 `--check-config`。

同一集群的各份配置可再用 [离线检查器](scripts/check_cluster_configs.py) 比对。需要 Python 3 和 cryptography。以下命令可直接用于上面的实验目录。

```sh
python3 scripts/check_cluster_configs.py --node "$lab/node/node.json" \
  --agent "$lab/producer/agent.json" --agent "$lab/consumer/agent.json"
```

每个参数可重复，按 `--node 主机名=路径`、`--agent 主机名=路径`、`--dashboard 主机名=路径` 标注部署主机，省略时归入同一台 local。传入所有相关发布端和消费端。工具按配置相对路径读取叶证书，比较服务、协议、peer_id、授权和同机清单路径，并检查节点 ID 是否重复、集群数据端口是否一致、Slave 的控制端口是否与 Master 一致。管理模式另比较 Dashboard 身份、回环入口和 Master SAN。它不读私钥、不验签、不解析外部 DNS、不连接节点，也无法推断未提供的实例或被改写的部署路径。冲突返回 78。

## 常见问题与文档

- **没有证书时如何检查端口规划？** 用 `relayweave-node --check-cluster-config FILE`。实际端口占用须在启动时确认。多节点使用 [Slave 示例](node/node.slave.example.json)，修改 Master 地址和自身宣告地址，统一集群数据端口。
- **换证是否会撤销旧证？** 不会。见[证书签发、续签、授权与吊销](docs/证书制作与部署.md)。不要用空模板覆盖线上清单。
- **如何安装和升级？** 见 [Linux Deb / Windows ZIP、构建与部署](docs/RelayWeave打包与安装.md)。Node、Agent、Dashboard 按同版本协同升级。
- **如何发布管理界面？** 见 [Dashboard 部署](dashboard/README.md)和[独立发布配置](agent/agent.dashboard.example.json)。只允许指定管理员设备，避免在同机部署通用 Proxy。
- [Producer](agent/agent.producer.example.json) · [Consumer](agent/agent.consumer.example.json) · [完整 Agent](agent/agent.example.json) · [HTTP 与 SOCKS5](docs/SOCKS5代理设计.md)
- [架构、路由、流控、配置参考与控制协议](docs/RelayWeave设计.md) · [测试入口](test/README.md) · [性能基准](benchmark/README.md)
