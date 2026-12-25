# 路线 B 的 Linux 互操作测试

`interop.py` 用真实 Linux TUN、hev、Consumer Agent、单 Node、Producer Agent 和 Proxy
验证 TLS 业务链路。所有进程运行在临时网络命名空间中。只有 Proxy 的子挂载命名空间将
`/etc/resolv.conf` 指向测试 DNS。测试不使用真实医院数据，也不修改宿主机路由或 DNS。

## 复现

在仓库根目录执行。需要已编译的 RelayWeave、Python 3.10+、OpenSSL CLI、iproute2、
util-linux、可用的 `/dev/net/tun` 以及创建用户、网络和挂载命名空间的权限。
测试单独运行，不让默认 CTest 下载上游依赖。将 `build` 替换为实际构建目录。

```sh
work=$(mktemp -d)
git clone https://github.com/heiher/hev-socks5-tunnel.git "$work/hev"
git -C "$work/hev" checkout --detach c6e985795197a32c0371b266963b94b278811fd5
git -C "$work/hev" submodule update --init --recursive
make -C "$work/hev" -j2
cp "$work/hev/bin/hev-socks5-tunnel" "$work/stock"
git -C "$work/hev" apply "$PWD/test/integration/hev/mapdns-only.patch"
make -C "$work/hev" -j2
unshare -Urnm python3 test/integration/hev/interop.py build "$work/stock" --stock
unshare -Urnm python3 test/integration/hev/interop.py build "$work/hev/bin/hev-socks5-tunnel"
unshare -Urnm python3 test/integration/hev/interop.py build "$work/hev/bin/hev-socks5-tunnel" --anonymous
```

上游版本锁定了四个子模块。只在外部源码目录应用测试补丁。补丁为 `socks5.udp` 增加
`'off'`，在 mapdns 匹配之后、创建常规 UDP 任务之前复用已有的丢弃回调。
普通 `udp` 和 `tcp` 模式保留。原版对 `'off'` 仍尝试 UDP-in-TCP。
使用上游其他版本时需要重新确认这一行为。

## 关键配置与断言

- hev 使用 `rwtest`、MTU 1500、地址 `198.18.0.1`，SOCKS5 服务位于 `127.0.0.1:1080`，
  `pipeline: false`、`udp: 'off'`。只将虚拟 DNS 和映射网段路由到 TUN。
- mapdns 使用 `198.18.0.2:53`、`100.64.0.0/10`、10000 个缓存槽。
  直接向虚拟 DNS 查询 `his.hospital.test` 两次，检查映射稳定且出口尚未收到查询。
  AAAA 查询没有合成记录。生产环境需另行核对地址冲突和应用的 DNS 使用方式。
- Consumer 将本地 1080 转发至 `lly-sock5` 的 `tls` 服务，Producer 连接出口
  `127.0.0.1:11080`。目标白名单只允许回环地址的 8080 和 8443，禁止 UDP ASSOCIATE。
  通过 Fake-IP 发起一次 HTTP 和 8 次 HTTPS 请求（并发度 4），校验 Host 和测试域名证书。
  断言出口日志保留目标域名且只有出口 DNS 收到真实 A 查询。原始 Fake-IP 不在白名单中。
- 分别向 Fake-IP 的 UDP 443、UDP 53 和虚拟 DNS 的 UDP 5353 发送报文。
  检查无回复、隔离网络的 TCP ActiveOpens 计数变化和随后 mapdns 仍然可用。
  原版应有新增 TCP 建连，补丁版应为零。丢弃不产生 ICMP 拒绝回复。
- 默认运行使用随机设备密码，随后清空账号表并发送 SIGHUP，验证下一次 HTTPS 建连失败。
  `--anonymous` 单独验证原有无认证入口。

在本次 Linux arm64 实测中，两版均完成 HTTP 和 HTTPS，出口各收到一次 A 查询。
三次额外 UDP 发送在原版触发 12 次 TCP 主动建连，在补丁版触发 0 次。
计数是整个隔离网络中各段 TCP 连接的总和，不能当作 Relay 会话数。

该测试覆盖普通 UDP A 查询、域名 CONNECT 和 TCP。Android 私人 DNS、应用内 DoH、
Fake-IP 淘汰后的长缓存行为、QUIC 回退和蜂窝网络切换需单独做真机验证。
