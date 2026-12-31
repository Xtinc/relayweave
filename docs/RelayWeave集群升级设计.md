# RelayWeave 集群升级设计

适用于 Deb 和 systemd 管理的单 Master、多 Slave 集群。首次接入与打包见[集群升级操作](RelayWeave集群升级操作.md)。

管理员在 Dashboard 上传部署包，点击 **升级准备**。全员通过暂存预检后，核对目标和回退能力，点击一次 **确认升级**。确认前旧服务继续运行，可直接取消。确认后系统在维护窗口内自动停服、安装、重连和验收，期间中继和看板连接会中断。

## 1. 职责与范围

| 组件 | 职责 |
| --- | --- |
| Dashboard | 在进程内用独立后台模块管理 Deploy 连接、按清单分发文件、调度线性步骤，用 SQLite 保存进度。文件传输不阻塞现有控制连接和看板请求 |
| Deploy | 每台主机运行同一个独立 Python 服务，主动连接 Dashboard，验收文件、独立执行本机脚本、保存结果。网络中断或看板退出不影响已启动的任务 |
| 部署包 | 清单定义适用版本、架构、组件、文件和步骤。脚本负责本机预检、安装、配置迁移、启停、检查和回退 |
| Node 和 Agent | 复用现有服务发布、转发和跨机 TLS 管道，不改控制协议 |

首版升级 Node、Agent 和 Master 上的 Dashboard，默认排除 `relayweave-proxy`。Deploy 使用 Python 标准库，由 systemd 独立管理，调用系统 OpenSSL 完成节点身份认证，不随本批替换。首次使用前部署支持升级的 Dashboard、各机 Deploy 和转发配置，登记现有版本和回退材料。

## 2. 连接与身份

```mermaid
flowchart LR
    M["Master 本机的 Deploy"] -->|"本机 Unix 套接字"| D["Dashboard 部署模块"]
    S1["Slave 1 的 Deploy"] -->|"本机 TCP 19091"| A1["Slave 1 Agent"]
    S2["Slave 2 的 Deploy"] -->|"本机 TCP 19091"| A2["Slave 2 Agent"]
    A1 -->|"RelayWeave TLS"| A["Master Agent · deploy.master"]
    A2 -->|"RelayWeave TLS"| A
    A -->|"本机 TCP 19090"| D
```

箭头表示建连方向。每个 Deploy 保持一条双向长连接，Dashboard 推送任务，Deploy 原路回报。空闲只做存活检测，断线退避重连。Python 只读写本机套接字，跨机加密由 RelayWeave 完成。

### 2.1 一次配置，自动登记

Master Agent 保留[原看板服务](../examples/agent.dashboard.example.json)，在 `services` 中追加唯一的部署服务，目标是 Dashboard 的本机监听端口。每台 Slave Agent 采用相同的 `forwards`。示例中 `master-1` 是 Master **Node ID**，`deploy-master` 是发布服务的 **Agent ID**，部署时分别换成实际值。

```json
{
  "services": [
    {"name": "deploy.master", "protocol": "tls", "target_host": "127.0.0.1", "target_port": 19090}
  ]
}
```

```json
{
  "forwards": [
    {
      "service": "deploy.master", "protocol": "tls", "peer_id": "deploy-master",
      "listen_address": "127.0.0.1", "listen_port": 19091, "path": ["master-1"]
    }
  ]
}
```

省略 `allowed_peer_ids` 时，[仅完整 Agent 角色可接入](../agent/inc/agent_config.h)。新增 Slave 只配置新机。Dashboard 将认证后的 Node ID 与拓扑核对，保留已登记的离线成员。仅在空闲或已结单且拓扑有效时，管理员可移除同时离开拓扑和部署通道的非 Master 成员。准备时冻结全体目标，恢复时仍按原清单接纳尚未启动 Node 的 Slave。

Agent 保持原来的控制连接。Slave Agent 可以始终连接本机 Node，无需临时直连 Master。示例中的 `path` 仅指定优先数据路径，[不可用时会回退自动选路](../agent/src/agent_routing.cpp#L272)。Dashboard 记录各 Agent 实际注册在哪个 Node 上，升级后按原位置验收。

### 2.2 认证只对本次连接有效

- **Master 本机**只通过 Dashboard 监听的 `/run/relayweave-dashboard/deploy.sock` 登记，校验本机进程身份。[Dashboard unit](../packaging/dashboard/relayweave-dashboard.service) 配置了 `RuntimeDirectory=relayweave-dashboard` 和 `RuntimeDirectoryMode=0700`，确保执行账户可访问。TCP 入口拒绝 Master 身份和管理命令。
- **Slave** 经本机 19091 接入。现有 [Agent 转发](../agent/src/stream_session.cpp)不传递远端证书身份，因此 Dashboard 在连接上发起一次轻量挑战。认证通过前只允许握手。

1. 所有 Deploy 首帧报告 `protocol_version`、`deploy_version` 和 `node_id`。Dashboard 检查协议版本，仅对 Slave 连接生成一次性 32 字节随机 `nonce`，并限定应答时间。
2. Deploy 按本机 [node.json 的路径规则](../node/src/node_config.cpp#L165)读取 `certificate.certificate_chain` 和 `certificate.private_key`（通常是 `server.pem` 和 `server.key`），相对路径以配置目录为准。用 Node 私钥签署按固定顺序和明确字段长度编码的用途标签 `relayweave/deploy.master/auth`、协议版本、`nonce` 和本机 `cluster.node_id`，仅回传证书链和签名。
3. Dashboard 用已配置的 Server CA 校验证书链、有效期和 `clientAuth` 用途，验证签名及本连接的挑战。叶证书须有唯一 CN，且 `CN == cluster.node_id`，与登记 ID 完全一致。挑战用后作废。该连接只能回报分配给本节点的任务，断线即解除绑定，重连重新挑战。认证成功后新会话替换同名旧连接，丢弃旧回执。空闲每 15 秒心跳，响应超时 20 秒，Deploy 读超时 90 秒。

**接入前和升级预检都要核对证书 CN。** [规范签发脚本](../scripts/generate_certificates.sh#L395)使用 Node ID 作为 CN。历史手工签发的证书若与配置不一致，须先补签一致的节点证书再接入。Deploy 仅在本机受限权限下使用私钥，私钥不出机。

## 3. 清单与线性步骤

部署包以 `manifest.json` 开头，清单的 SHA-256 作为包 ID。信任通过管理员令牌授权上传的包，逐文件校验长度和 SHA-256，摘要不证明发布来源。`schema_version` 表示清单格式，`protocol_version` 表示连接协议，`deploy_version` 表示执行程序版本。新旧 Dashboard 都要能与本批保留的 Deploy 通信。

打包工具把本机操作放在一个 `release.py` 中，按标准输入的 `step` 和 `role` 执行。`confirm` 等待管理员确认，`disconnect` 表示任务可能切断自己的管理连接。

```json
{
  "schema_version": 1,
  "workflow": [
    {"id": "prepare", "target": "all", "script": "release.py"},
    {"id": "confirm"},
    {"id": "upgrade", "target": "all", "script": "release.py", "mode": "disconnect"},
    {"id": "verify", "target": "all", "script": "release.py"}
  ],
  "rollback": "release.py"
}
```

清单声明目标 Deb 版本、按架构和组件选择必需文件的规则、允许的脚本及每个文件的路径、长度和 SHA-256。默认 `from_versions: ["older"]` 表示每台主机使用 `dpkg --compare-versions` 核验目标完整版本严格高于已安装版本。明确指定的来源列表可进一步限制升级范围。首次接入允许 Master 已预装目标 Dashboard。回退入口也必须是清单内的脚本。Dashboard 不接受任意命令，Deploy 不解释集群流程。

## 4. 升级准备与确认

### 4.1 prepare · 只暂存，不安装

1. **核对目标。** Dashboard 确认一台 Master、拓扑与登记清单一致、全员在线，核对证书 CN、部署通道、协议和版本兼容范围。保存运行 ID、清单摘要、目标及各机任务 ID。同一集群只允许一个活动升级。
2. **按需分发。** Waitress 和 Dashboard 限制请求体为 1 GiB。写盘前预留两倍上传大小和 64 MiB 余量，空间不足返回 507。Dashboard 分块核对长度，在私有目录解包一次，先检查清单，再核对文件，拒绝越界路径、链接、重复项和未声明文件。只向每台主机发送清单、所需脚本和匹配的 Deb。Deploy 不处理外层 tar，独立核对清单摘要，按本机架构和已选组件计算必需集合，逐文件核对路径、长度和 SHA-256，缺件即失败。
3. **预演安装。** 用 `dpkg-deb -x` 解压到每次运行独立的暂存目录。检查包名、架构、完整版本、磁盘、包管理器状态、依赖模拟及 systemd 所需能力（含 `CAP_NET_RAW`）。首版要求切换所需依赖本地已就绪，不触发大范围系统更新。模拟不能保证维护脚本执行成功。
4. **预检迁移。** 从现有配置生成暂存候选，保持节点身份、证书路径、吊销策略和原启停意图。显式调用暂存目录中的新版 Node、Agent 和 Dashboard 执行 `--check-config`。Dashboard 用 Python 启动暂存的 `dashboard.py`，以 `--upgrade-config` 显式指定现场升级配置，避开[指向已安装版本的包装脚本](../packaging/dashboard/relayweave-dashboard)。[配置检查不会打开 SQLite](../dashboard/dashboard.py#L568)，另用一致性快照验证 `history.sqlite3` 和工作流库兼容性。
5. **检查回退基线。** 各机核实当前版本对应的原始 Deb、清单、配置和权限备份。首次接入不能假设 APT 缓存有旧包。首次缺基线可在准备前导入。仍缺失时明确显示受影响主机及**无法自动降级回退**，确认时单独提示风险。

准备期间不修改 `/usr/bin`、`/usr/lib/relayweave` 或 `/etc/relayweave`，不停止服务。全部成功后进入「待确认」。取消只清理本次暂存内容，保留回退基线。

### 4.2 confirm · 切换前复检

发起和确认时都实时校验看板操作者的管理权限及请求来源，不能仅凭只读访问权或 Dashboard 的设备身份授权。点击确认后复检配置、证书及有效期、吊销清单、成员与连接、磁盘、依赖和回退基线。发生漂移则暂停，更新候选并重新确认。确认授权按操作人、时间、目标和清单摘要落盘。复检通过后才允许 Arm。

准备后 24 小时内确认。确认时为尚未创建的复检、Arm 和首次 Go 设置新的 24 小时有效期，恢复时沿用原值。查询、验收、提交、取消、回退及人工结单不受此期限限制。自动步骤超时 30 分钟后暂停。

## 5. 升级和验收

### 5.1 upgrade · 每机一个独立任务

1. **Arm**　Dashboard 向所有 Deploy（含 Master）下发完整的本机任务。各机复核部署包并持久化任务，回复 `armed`，服务照常运行。全员就绪且成员、注册和吊销策略仍匹配，Dashboard 才将 Go 决定写入 SQLite。
2. **Go**　Dashboard 先并行向所有 Slave 下发 Go，最后触发 Master。发送前记录 `unconfirmed`，不等待 Slave 重新入会。Deploy 只接受与已登记任务匹配的有效 Go，落盘后通过 `systemd-run` 独立执行。连接中断不等于成功或失败。
3. **本机切换**　先停 Dashboard（仅 Master）、Agent、Node。安装已验 Deb，保留现场 conffile，按预检结果原子应用候选配置和权限并校验。依次启动 Node、Agent、Dashboard（仅 Master）。每次变更前记录本机阶段，以 systemd 启动条件和持久化标记保护尚未完成安装的组件。
4. **本机检查**　检查 Deb 版本、systemd 启动时间和 `/proc/<MainPID>/exe` 摘要。Master 另核实 Dashboard 启动版本、构建标识及本机部署入口。Slave 不等待 Master 上线。安装或本机启动失败时脚本就地尝试回退，Deploy 记录失败供核对。

### 5.2 verify · 全员验收

Dashboard 重启后按原任务 ID 查询各机结果。只有所有本机升级成功、原成员与 Deploy 回归、各目标 Agent 回到原注册节点、Master 的 `deploy.master/tls` 恢复后，才复核各机运行版本、吊销策略及跨机 TLS 往返。验收时校验清单和执行脚本，直接检查运行中的程序，无需再通读 Deb。外部业务服务不参与升级门禁。通过后提交升级并清理暂存文件。提交按运行 ID 核对 `releases.json`，断电后补齐本机关闭标记和回执，不重复轮换基线。

**Arm 齐全不保证 Go 全部送达。** 保留失联节点，重连后仅对仍处于 `armed` 且决定有效的任务补发原 Go。超时暂停。若旧 Slave Node 无法加入新版 Master 且部署通道无法恢复，须带外核实任务并恢复匹配版本。

## 6. 恢复与回退

| 位置 | 保存内容与恢复规则 |
| --- | --- |
| Dashboard 的 `workflow.sqlite3` | 与 `history.sqlite3` 隔离。记录冻结清单、授权、步骤、各机任务、Arm 回执、Go 决定和执行结果。首版工作流库只支持 schema 1，发布时明确升级和回退两端可读范围。未知 schema 暂停调度并提供诊断，禁止重建或跳过 |
| 各机 Deploy 的 `tasks/<task-id>/state.json` | 保存请求摘要、systemd 单元名和执行结果。本机阶段另存于 `runs/<运行 ID>/phase.json`。写临时文件 → 文件 `fsync` → `os.replace` → 父目录 `fsync`。保留近期历史任务和全部未结任务，按 ID 去重，同 ID 不同内容拒绝。每机同时只允许一个写任务 |
| 各机持久化包缓存 | 保留当前与上一成功版本的 Deb 和清单，全员验收通过后才轮换。配置、权限备份和日志独立保存 |

- **Dashboard 重启。** 先恢复两个连接入口与本机健康检查，再按持久化授权续跑原步骤。只允许恢复已确认的范围，待确认仍须人工确认。控制连接暂时断开不撤销已确认决定，也不授予新的写权限。若提交后未收到回执，先用原 ID 查本机记录，禁止直接创建新任务。
- **主机断电。** Deploy 启动后核对 systemd 任务。执行单元已消失但状态仍为运行中时，标记 `interrupted`，保留启动保护，不重复安装。按本机阶段、包管理器状态和实际进程人工核查。
- **切换失败。** 记录原始错误和逐组件恢复结果，未确认完整的组件保留启动保护。集群回退同样先发 Slave，后发 Master，发送前记录 `unconfirmed`。重连查原任务，仅收到身份匹配的 `missing` 才补发同 ID 的回退命令。回退只需新版清单和回退脚本，逐组件核验旧清单与旧 Deb。**回退禁止覆盖吊销清单**，保留当前证书和吊销策略。
- **带外恢复。** 检查本机 `--status`，修复完成后可用 `--resolve <run-id>` 核验并关闭本机运行。通道恢复后管理员在暂停页选择 **Close recovered run**，各机核对工作单元、安装和服务状态，全部通过才进入独立终态 `resolved`。保留原始回执，不记作升级成功，不自动轮换基线。
