# RelayWeave 集群升级操作

适用于单 Master、多 Slave 的 Deb / systemd 部署。预检按 Debian 规则比较完整版本号，常规升级只允许升到更高版本。确认升级会中断中继和看板，先安排维护窗口并确认有带外登录手段。协议和恢复规则见[设计说明](RelayWeave集群升级设计.md)。

## 一次性接入

1. 在打包机运行 `scripts/build_deb.sh`。五台主机安装同一份 Deploy Deb。打包和部署均无需发布密钥。若此前装过要求包签名的试用版，请先同步更换所有 Deploy 和 Master Dashboard，并重新打包。
2. 在 Master 先安装包含升级功能的 Dashboard，各机安装独立的 `relayweave-deploy`。已有 1.1.0 Dashboard 无法自行发起首次升级。保持 Node、Agent 运行，按[连接示例](RelayWeave集群升级设计.md#21-一次配置自动登记)配置 Master 发布和 Slave 转发，应用 Agent 配置。Slave Agent 保留原来的 `server` 配置，可始终连接本机 Node。各机 Node 证书必须由 Server CA 签发，含 `clientAuth` 且 CN 等于本机 Node ID。
3. 按[示例](../examples/deploy.example.json)检查 `/etc/relayweave/deploy.json`。在 Master 的 `node.json` 中为看板证书的设备 ID 配置 `control.dashboard_admin_id`，按现有部署流程使其生效。为每个操作员生成随机令牌，安全交付第一行，只把第二行摘要写入配置。

   ```sh
   python3 -c 'import hashlib,secrets; t=secrets.token_hex(32); print(t); print(hashlib.sha256(t.encode()).hexdigest())'
   ```

4. Master 新建 `/etc/relayweave/upgrade.json`，属主和组为 `root:relayweave-dashboard`，权限 `0640`。替换实际 Master Node ID、用户名和摘要。未配置时不启用升级入口。

   ```json
   {
     "master": "master-1",
     "operators": {"ops": "<64 位小写 SHA-256 摘要>"}
   }
   ```

5. 在 Master 执行 `relayweave-dashboard --check-config /etc/relayweave/dashboard.json`，同时校验同目录的 `upgrade.json`，通过后重启 Dashboard。各机用 `relayweave-deploy --check-config` 检查身份，再以 root 执行 `systemctl enable --now relayweave-deploy`。通过本机回环地址或现有 TLS 转发打开 `http://127.0.0.1:<端口>/#upgrade`，确认所有成员在线。保留登记过的离线成员，缺席时不能启动升级。

**退役主机**　等待拓扑刷新，确认退役 Slave 已退出拓扑且 Deploy 离线。空闲时选择 **Retired node**，输入操作员和令牌，点击 **Remove offline member**。此操作只移除升级登记。临时掉线请恢复连接。

## 打包与升级

RelayWeave Builder 全量构建后，直接上传 `Dashboard upload` 指向的 `upgrade-*.tar`。无需填写旧版本号。普通 Deb 归档和编译工具包不能直接上传。

手动打包时从仓库根目录执行以下命令，文件名按实际 Deb 调整。加入各目标架构的 Node 和 Agent、一个 Dashboard，不含 Proxy 和 Deploy。

```sh
python3 scripts/build_upgrade.py --output upgrade.tar \
  build-package/packages/relayweave-{node,agent}_1.1.1-3_*.deb \
  build-package/packages/relayweave-dashboard_1.1.1-3_all.deb
```

只上传可信构建产物。管理员令牌授权后，包内脚本会在各机以 root 身份执行。Dashboard 和 Deploy 核对清单及每个文件的 SHA-256，用于检测文件损坏，无法验证发布来源。

目标版本直接读取 Deb 元数据。需要额外限制来源时才传 `--from-version`，可重复指定完整版本。首次接入允许 Master 已预装目标 Dashboard。配置迁移、依赖和服务检查仍须通过。

**配置迁移**由部署包内 [release.py](../deploy/release.py) 的 `migrate_config` 完成。准备时每个组件调用一次，保存原始备份 `*.old` 和候选 `*.new`。1.1.0 和 1.1.1 之间原样返回配置。仅 `*.check.json` 将相对路径展开供暂存程序校验。确认时复检已生成的候选，切换使用 `*.new`，回退使用 `*.old`。以后有字段变化时修改该函数并重新打包。

**首次回退基线**可用相同命令对当前版本原始 Deb 打包。在打包机将自己生成的包解到独立目录，传至对应主机，启动准备前用 `relayweave-deploy --baseline /绝对路径/目录` 导入。只导入匹配架构和角色的文件，核对文件摘要和安装版本。首次预装目标 Dashboard 导致 Master 版本混合时，无法用单一旧版本包建立该机完整基线。需备好带外回退材料。后续验收成功后 Deploy 自动登记当前和上次成功包。

1. 在 **Upgrade** 选择 tar（不压缩，最大 1 GiB），输入用户名和令牌，点击 **Prepare upgrade**。准备期间可继续使用旧服务。工作目录须有两倍包大小加 64 MiB 的可用空间，另留 Waitress 临时缓存空间。空间不足返回 507。
2. 核对成员、目标版本和缺基线警告。缺少基线意味着对应主机无法自动降级。24 小时内再次输入令牌，点击 **Confirm upgrade**。确认后切换有效期重新计时，已执行切换的验收和提交不受此期限影响。切换前环境有变化时，取消本次准备，修正后重新准备并确认。
3. 所有 Deploy 就绪后，先向 Slave 下发 Go，最后触发 Master。各机独立升级，期间看板和经 Agent 转发的 SSH 会断开。等待页面自动重连。完成后确认 **Upgrade complete**，再实测现场业务。内置跨机探测走 `deploy.master`，外部业务服务上下线不阻塞验收。

**文件清理**　每次预检结束即删除检查配置和数据库快照。全员准备成功后 Dashboard 删除解包副本。各机在升级成功、取消或回退完成后清理暂存文件，保留当前与上一成功版本的安装包，以及最近一次成功切换前的配置和权限备份。清理时保留最近两次已结束任务批次、仍在重试有效期内的回执及所有未结任务。

## 故障处理

- 超时或失联后核对原任务，连接恢复可用 **Reconcile & resume**。已失败或中断的安装不会靠重试重复运行。确认前可取消，切换失败时按基线情况选择 **Roll back** 或带外修复。
- Dashboard 的 `workflow.sqlite3` 位于历史库旁。Deploy 在 `/var/lib/relayweave-deploy/` 下记录 `tasks/<任务 ID>/state.json`、`output.log`、`runs/<运行 ID>/phase.json` 和 `releases.json`。可同时查看 `journalctl -u relayweave-deploy`。不要删除进度库或手工放行未知状态的 `hold-*` 标记。
- Go 瞬间失联且旧 Slave Node 无法加入新 Master 时，须带外恢复匹配版本和管理通道。保留当前证书、吊销清单和权限，核对安装状态与实际进程后再验收。
- 回退同样先 Slave 后 Master。页面显示升级原始错误、已恢复组件及各组件的失败原因。无需补齐损坏的新版 Deb，需保留本次清单、回退脚本和旧版回退材料。
- 带外修复时以 root 运行 `relayweave-deploy --status` 查看运行 ID、任务、阶段、安装版本、服务和保护标记。先修复不完整的安装与配置，核对版本。若部署通道尚未恢复，可执行 `relayweave-deploy --resolve <run-id>`。命令拒绝正在执行的任务，检查安装和配置，尝试启动受保护的组件，核对服务后关闭本机运行。
- 全员重连后在暂停页输入令牌，点击 **Close recovered run**。已恢复的主机可直接通过 Dashboard 结单，无需逐机执行命令。核验未通过时修正问题并点击 **Reconcile & resume**。结单状态为 `resolved`，保留原始错误，需单独确认回退基线与现场版本匹配。
