# HTTP 与 SOCKS5 代理设计

`relayweave-proxy` 提供两个可独立启用的 TCP 入口。HTTP 入口支持普通 HTTP 请求和 CONNECT 隧道，SOCKS5 入口支持匿名或用户名密码协商、TCP CONNECT 和 UDP ASSOCIATE。
TCP 和 UDP 的目标地址均可为 IPv4、IPv6 或域名；域名在代理出口解析。
HTTP 入口不验证客户端身份。SOCKS5 未实现 BIND 和 GSSAPI 认证。
协议依据为 [RFC 1928](https://www.rfc-editor.org/rfc/rfc1928.txt) 和 [RFC 1929](https://www.rfc-editor.org/rfc/rfc1929)。

## 代理入口与 TCP 建连

示例配置仅绑定回环地址，适合同机应用或 Producer Agent 访问。通过 Agent 的 `tls` 服务发布时，Agent 之间的加密在 Producer 终止，Proxy 接收普通 TCP 字节。HTTP CONNECT 成功后，客户端和目标可以在隧道内自行协商 TLS。

配置文件可以省略 `http` 或 `socks5`，至少保留一个监听器。地址必须是数字 IP，端口范围为 1 到 65535。
两个入口可在不同的具体 IP 上使用同一端口。同端口且地址相同，或其中一方为通配地址时，配置校验失败。
全部绑定成功后才开始接收连接。任一绑定失败会释放之前的监听器。

HTTP 和 SOCKS5 共用一个执行器和连接配额。每个入口接收失败后等待 100 ms 重试，停机时立即取消等待。
接收失败和超额拒连分别按入口限频，每秒各记录至多一次。客户端及上游 TCP 连接都尝试开启 `TCP_NODELAY`。

- 协商阶段使用一个 `handshake_timeout_ms` 期限。SOCKS5 方法选择、命令及分段读取共用这一期限。
  HTTP 请求头还受 `http.max_header_bytes` 限制。HTTP 读头超时后可用独立的 1 秒预算回复 408。
- 数字 IP 直接建连。域名解析和后续 TCP 尝试共享 `connect_timeout_ms`，超时返回 HTTP 504 或 SOCKS5 0x04。
  双栈结果按系统解析顺序选择首选地址族，另一族最多等待 200 ms 或剩余预算的一半，首选族失败会提前唤醒。
  每族内部串行尝试，最多并发两个套接字，成功后关闭另一端并等待其退出。
- 成功建连后，协议回复、CONNECT 预读数据或普通 HTTP 上游请求头写入使用新的 `handshake_timeout_ms` 期限。
  HTTP CONNECT 和 SOCKS5 CONNECT 在进入双向 TCP 转发前释放协商缓冲。

## SOCKS5 设备认证与吊销

原有 [proxy.example.json](../proxy/proxy.example.json) 保持匿名模式。移动设备部署可从
[proxy.auth.example.json](../proxy/proxy.auth.example.json) 和
[socks5.users.example.json](../proxy/socks5.users.example.json) 开始。后者仅有禁用的占位账号。
先替换目标 IP、端口和账号摘要，再启用设备。仅发布 Agent 的 `tls` 服务，避免同时开放不受这些策略限制的 HTTP 或其他入口。

| 配置 | 行为 |
|---|---|
| 省略 `socks5.auth_file` | 只选择 `0x00`，兼容已有匿名客户端 |
| 指定 `socks5.auth_file` | 只选择 `0x02`。客户端即使同时提供 `0x00` 也必须认证。文件路径相对于主配置文件目录 |
| `socks5.allow_udp` | 默认允许标准 UDP ASSOCIATE。设为 `false` 后返回 `0x02`，不创建 UDP 关联 |
| `socks5.allowed_targets` | 可选的 TCP 出口白名单。每项为数字 IP 和端口，省略时不限，空数组拒绝所有 CONNECT。配置此项时自动禁用 UDP，显式开启 UDP 会导致配置加载失败 |

白名单对该 SOCKS5 入口的全部账号生效。域名仍由出口系统解析，连接前逐一过滤 IPv4、IPv6 候选地址。
直接 IP 按相同规则处理。白名单不限制域名查询本身，也不核实同一目标上的 HTTP Host 或 TLS SNI。
目标被策略拒绝时返回 `0x02`。需要不同权限组时可以分别部署受限入口。

### 配置一台设备

账号文件根对象必须包含 `users` 数组。每项包括唯一的 `username`、64 位十六进制 `password_sha256`
和可选布尔值 `enabled`（默认 `true`）。用户名区分大小写，只允许 1～255 个可见、无空白的 ASCII 字符
（`0x21`～`0x7E`）。空格、换行、制表符、其他控制字符和非 ASCII 字符会导致整个账号文件校验失败，包括禁用的账号。
密码长度为 1～255 字节，不受用户名字符集限制。
RFC 1929 密码字段使用**独立生成的高熵设备令牌**。服务端只存其 SHA-256 摘要。这是快速摘要，不能用来存储人工选择的弱口令。
在可信管理终端为每台设备分别生成一份令牌与摘要，下面的命令只将摘要打印到终端。

```sh
umask 077
openssl rand -hex 32 | tr -d '\n' > device-001.token
openssl dgst -sha256 -r device-001.token
```

将输出第一列填入账号文件，手机使用令牌文件中的 64 个 ASCII 字节作为密码，不能附加换行。
令牌应通过安全渠道单独交付，避免出现在 APK、命令行参数、日志和版本库中。
RFC 1929 明文传递凭据，Agent 间的 TLS 不覆盖两侧回环接口。限制本机访问，确保本地监听绑定成功后才启动 hev。

### 禁用、删除和换密

1. 更新账号文件。禁用时设 `enabled: false`，也可以删除该条目。换密时替换摘要。用同目录临时文件原子替换，保留权限。
2. Linux 使用 `systemctl reload relayweave-proxy` 或给该进程发送 `SIGHUP`。检查服务日志中的 `SOCKS5 credentials reloaded`。发信号成功仅代表请求送达。
3. 禁用、删除或换密会关闭对应设备已认证的 TCP、UDP 和等待命令的连接。尚未收齐凭据的连接使用新表。其他设备及 HTTP 会话继续工作。
4. 启动时文件缺失或无效会失败。重载失败会保留全部旧账号及会话，在统一的 `[ERR]` 日志中记录 `SOCKS5 reload failed` 和 `reason=` 原因。修复后须再次重载。有效的空数组会吊销全部设备，入口仍要求认证。

认证成功后，TCP 建连、断连、连接失败及 UDP 关联建立、关闭和拒绝日志附带 `user=<username>`，
可用 `user=device-001` 追踪设备。匿名和 HTTP 会话不添加该字段。未通过认证的客户端提交的用户名不会用于审计。
日志不记录密码、令牌或密码摘要，账号文件错误不回显原始 JSON 片段或未知字段名。

重载只读取原路径的账号文件。修改监听、认证模式、文件路径、UDP 开关、目标策略或在不支持 SIGHUP 的平台部署时，需要重启。
账号文件由管理员维护，服务只需读权限。systemd 单元使用 DynamicUser，需确保服务用户可读文件及其父目录。
部署脚本只复制主配置，请独立部署账号文件。设备吊销只作用于本 Proxy，若多个出口共享设备权限，须同步更新各实例。
这不会撤销 Agent 证书或共享 RPK，也不会撤回已投递的请求。登录失败时统一返回非零状态并断开，认证过程与方法选择、命令读取共用原有握手截止时间。

## DNS 查询与缓存

代理进程使用两个 Asio 后台解析线程。HTTP、SOCKS5 TCP 和 UDP 对相同域名合并在途查询，
每个等待者独立超时或取消。服务端 LRU 最多保存 512 条成功记录，期限取 30 秒与
`udp_target_timeout_ms` 的较小值。另存最多 128 条域名不存在的记录，期限 2 秒。临时错误和超时不缓存。
共享结果只包含地址，各会话单独使用目标端口。最后一个等待者退出后，迟到的解析结果会被丢弃。
两个解析线程都繁忙时新查询仍会排队，进程退出也可能需要等待系统解析调用返回。

## HTTP 请求与响应

`http_proxy::negotiate` 接受 HTTP/1.0 和 HTTP/1.1 请求。CONNECT 要求显式端口，IPv6 字面量使用方括号。代理写出 `200 Connection Established` 后，先将读头时多读的字节发给上游，再交给 `relay_tcp` 双向转发。

普通 HTTP 每条连接只转发一次请求。绝对 URI 必须使用 `http://`，省略端口时使用 80。路径形式和 `*` 使用 Host 选择上游。代理将绝对 URI 改为路径和查询串，重建 Host 与 Content-Length，移除 Proxy-Authorization、Proxy-Connection 和 Connection 指定的逐跳字段，再发送 `Connection: close`。

请求头冲突、同时声明 Content-Length 和 Transfer-Encoding、最终传输编码不为 chunked 等情况返回 400。读头超过容量返回 431，读头超时返回 408。上游建连超时返回 504，其他建连失败返回 502。错误响应最多等待 1 秒。请求体损坏且尚未开始向客户端发送响应时可以回复 400。

没有请求体时，发完头部即向上游半关闭写方向，单协程读取响应，每次读写取得进展后重新计算 1 分钟空闲期限。
有请求体时按 Content-Length 或最终为 chunked 的传输编码流式转发，支持 `100 Continue` 和提前响应。
分块长度行和尾部字段受请求头容量限制，已校验的连续字节在需要更多输入或消息结束时合并写出，不转发第二条请求。

源站拒绝上传时，代理继续转发已经收到的响应。响应结束后先向客户端发送 FIN，再停止未完成的上传，
按 8 KiB 缓冲读取并丢弃剩余数据，累计达到 1 MiB 或等待达到 100 ms 时停止。源站复位仍按异常记录，无法恢复被源站复位丢弃的未送达字节。

## UDP 关联与所有权

客户端在 SOCKS5 TCP 连接上完成协商并发送 UDP ASSOCIATE。
请求中的地址和端口描述客户端的 UDP 来源，未知时可填写全零。非零 IP 必须匹配 TCP 对端，域名解析结果必须包含该对端。来源不匹配或来源域名解析失败时返回 `0x02`。
代理在 TCP 控制连接的本地地址上绑定独立 UDP 动态端口，并将绑定结果回复给客户端。客户端随后向该端点发送 SOCKS5 UDP 报文。

`ProxyServer` 通过 `unique_ptr` 独占活动 `ProxySession`；UDP Session 按值持有唯一 `Socks5UdpAssociation`。
关联借用所属 Session 的 TCP socket，直接持有客户端接收 socket、IPv4/IPv6 出口 socket、
独立的解析等待定时器和两个有界 LRU 缓存。关联状态只在 Proxy 的单线程执行器访问。
优先创建 IPv4 出口，首次需要 IPv6 时创建仅收发 IPv6 的出口。IPv4 出口不可用时直接尝试 IPv6。
IPv4 映射地址会先转回 IPv4，客户端来源校验和出口选择使用相同的地址表示。

`run()` 使用独立的 TCP 生命周期、客户端收包、域名解析、IPv4/IPv6 目标收包协程链。
任何链结束后取消并等待其他链完成，Session 才能被移除；TCP EOF 和 Proxy stop 都关闭 UDP socket
并取消解析任务。TCP 半关闭写方向同样结束关联。UDP 空闲不会单独解除仍存活的 TCP 关联。

会话根任务及完成处理器借用会话地址，取消只请求结束，不立即删除容器项或释放容量；所有并行收发
汇合后，完成处理器才记录结果并移除会话。移除时用末项填补空位并更新其索引，其他会话的对象地址保持稳定。
启动失败回滚容器登记，不额外引入共享会话所有权。
跨模块所有权和排空约束见 [设计文档附录 C](RelayWeave设计.md#附录-c-会话工程约束与所有权审计-engineering-invariants)。

## UDP 报文与隔离

请求和回复的 UDP 封装为：

```text
RSV(2) | FRAG(1) | ATYP(1) | 地址(可变) | 端口(2) | 载荷
```

- 只接受 `RSV=0`、`FRAG=0`。不实现可选的 SOCKS5 应用层分片重组，非零 FRAG 丢弃。
- 支持 IPv4、IPv6 和 1～255 字节的可见 ASCII 域名。拒绝截断头、非法地址类型及业务目标端口零。出口跳过未指定地址和多播地址。
- UDP 来源 IP 必须等于 TCP 对端。请求给出非零来源端口时必须匹配；未知端口在第一个头部有效的
  客户端报文上固定，同一关联不接受其他来源端口抢占。
- 客户端与目标使用不同 socket 收包。出口只向本关联近期请求过的目标发送回复，防止未请求的来源注入。
- 每个关联拥有独立的入口端口和出口 socket，多个客户端及同源 IP 的不同关联互相隔离。
- 回复保留目标实际来源 IP 和端口；不把代理入口地址当成目标来源。
- 单个 SOCKS5 UDP 报文上限为 65507 字节，IPv4 头开销为 10 字节，IPv6 为 22 字节；
  载荷和头部合计超限时丢弃。支持空 UDP 载荷。
- 解析失败、目标不可达或报文不合法时丢弃当前报文；合法后续报文仍可使用关联。

## 容量与配置

IP 目标和域名缓存命中可直接发送。每个关联用一个独立协程处理解析未命中的报文。
同一域名的不同目标端口共享一次查询和缓存结果，回复授权仍按 IP 和端口分别检查。
UDP 目标在 IPv4 出口可用时优先采用首个 IPv4 地址，否则选取首个 IPv6 地址。每次只向一个地址发送，不执行 TCP 的双栈并发尝试。
等待队列最多容纳 32 个报文、合计 128 KiB 载荷。超过上限时丢弃新入队报文，
等待时间计入解析期限。域名之间可能因缓存和解析耗时发生乱序。

配置文件必须有 `proxy` 对象，可用 `{}` 采用默认值。启用的入口必须填写 `address` 和 `port`。未知字段会导致配置加载失败。完整示例见 [proxy.example.json](../proxy/proxy.example.json)。

| 可选字段 | 默认值 | 范围与用途 |
|---|---:|---|
| `log.debug_enable` | `false` | 布尔值，控制调试日志 |
| `proxy.max_connections` | 512 | 1～1000，两个入口共享的活动会话名额 |
| `proxy.handshake_timeout_ms` | 10000 | 1～3600000 毫秒，协商与建连后的回复分别计时 |
| `proxy.connect_timeout_ms` | 10000 | 1～3600000 毫秒，TCP 解析和建连的总预算，也用于 UDP 域名查询 |
| `proxy.udp_max_targets` | 256 | 1～4096，每个关联的域名缓存与目标授权缓存各自的容量 |
| `proxy.udp_target_timeout_ms` | 60000 | 1～3600000 毫秒，两个关联缓存的 TTL，也限制共享正缓存的期限 |
| `http.max_header_bytes` | 32768 | 1024～1048576 字节，限制请求头、分块长度行和尾部字段 |

目标授权在客户端发送时刷新 TTL，收到回复不会延长授权。解析缓存命中只更新 LRU 顺序，
不延长 DNS 缓存 TTL。关联缓存按共享解析结果的原始完成时间计时，独立于进程正缓存的 30 秒上限。
两种 TTL 都是本地策略，不读取 DNS 响应中的 TTL，过期项在访问时清理。
超过容量时淘汰最近最少使用条目。每个 UDP 关联占用一个 `max_connections` 名额，
与 HTTP、TCP CONNECT 共用容量限制。解析超时沿用 `connect_timeout_ms`。

这里的目标缓存 TTL 只控制目标授权与解析结果，不是 UDP 关联的空闲期限。普通 RelayAgent UDP forward
的首包缓存、固定 100 个建立并发和 60 秒 idle 属于另一条接入路径，不套用于 SOCKS5 UDP ASSOCIATE；
本关联始终受 TCP 控制连接寿命及 Proxy 容量约束。

Linux 等待套接字可读后才借用约 64 KiB 缓冲。每个并发发送独占缓冲直到发送完成，
代理线程最多保留 16 个空闲缓冲。非阻塞发送遇到队列满时转为异步等待。其他平台使用独立的异步接收缓冲。
回复头使用固定 22 字节数组，按地址类型只发送其中的 10 或 22 字节。
容量估算须同时计入会话、缓存、收发任务和 socket 缓冲，不能只按 `udp_max_targets` 推算总内存。

## 使用方式

从仓库根目录使用示例配置启动代理。

```console
./build/proxy/relayweave-proxy proxy/proxy.example.json
```

HTTP 客户端使用 `http://127.0.0.1:11081`。SOCKS5 客户端使用 `127.0.0.1:11080`，需要代理端解析目标时应传入域名。两个端口均来自示例配置。

使用 UDP 时，客户端连接 SOCKS5 TCP 入口，完成所配置的协商后发送
UDP ASSOCIATE。客户端读取成功回复中的 BND.ADDR/BND.PORT，再直接向该 UDP 端点发送带目标地址的报文。
客户端须保持 TCP 控制连接打开；服务端返回的 UDP 地址和端口须能从客户端访问。

回复中的动态端口由每个关联独立绑定，结束关联后释放。数据收发遵循标准 SOCKS5 UDP 格式，
不提供 UDP-over-TCP 等私有扩展。只通过 Agent 发布 SOCKS5 的 TCP 监听端口时，远端客户端无法借该流式隧道访问动态 UDP 端口。代理看到的 TCP 对端也会是 Producer 的连接地址。

## 验证

Linux 真实 TUN 和 hev 的独立互操作步骤见 [路线 B 测试说明](../test/integration/hev/README.md)。
`socks5_auth_config`、`socks5_auth` 和 `proxy_relay_auth` 覆盖账号校验、方法选择、拒绝降级、热吊销、目标策略和经过 TLS 的域名 CONNECT。

启用 `BUILD_TESTING` 并完成构建后，执行 `ctest --test-dir build -L proxy --output-on-failure`。

`socks5_udp` 测试通过真实 TCP/UDP socket 验证 IPv4/IPv6 入口、跨地址族转发、域名、空载荷和最大报文，
以及非法头、分片丢弃、来源端口固定、多关联隔离、回复来源检查、缓存容量/过期、TCP 关闭和 Proxy stop。
`proxy` 覆盖 HTTP 请求体边界、分块与尾部字段、大上传期间的 413 与复位、CONNECT、
SOCKS5 分段握手、单入口配置、监听冲突及停机。
Linux 静态构建在 `proxy_dns` 中替换 `getaddrinfo`，检查慢查询隔离、独立超时、跨协议合并、
负缓存、IPv6 连接阻塞时的 IPv4 回退及关联关闭后的结果丢弃。
`socks5_udp` 通过链接时替换 `socket` 模拟 IPv4 UDP 不可用。代理程序使用系统实现。
`proxy_relay_integration` 验证 HTTP 和 SOCKS5 TCP 经 RelayWeave TLS 隧道转发。

软件包与服务管理见 [RelayWeave 打包与安装](RelayWeave打包与安装.md)。
