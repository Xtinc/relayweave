# 业务流程与通道 benchmark

[UDP 黑盒长测](udp_soak.md)在两端各启动一次，加 `--hour` 约一小时跑完 20 个阶段，自动生成含每阶段独立时间曲线和中文阶段对比图的 Markdown 报告与 `report.zip`。

测量用户可见的首响和吞吐时运行 `business`。定位单个转发环节的开销时运行对应的通道基准。所有入口手动运行，与功能 CTest 分开，不设置跨机器通用性能门槛。

| 文件 / 可执行目标 | 测量问题 | 关键指标 |
|---|---|---|
| [`service_scale.py`](#多服务注册发现与并发接入) | 多服务、多消费端同时发现，以及突发或分批接入 | 注册拒绝、发现耗时、控制断线、首响与复用 RTT、各进程 RSS / FD、线程 CPU |
| [`run_cloud_mix.sh`](#云端混合负载) | 双核单节点或双节点的 SOCKS5、HTTP CONNECT、UDP 混合负载 | 代理并发、新建连接、有效带宽、丢包位置、单向时延、CPU、RSS 和 socket 内存 |
| `business_benchmark.cpp` / `benchmark_business` | 应用经 Consumer Agent、单个 Node、Producer Agent 访问目标 | 首次往返、TCP/TLS 双向吞吐和应用 EOF、UDP 往返分位数 |
| `tcp_relay_benchmark.cpp` / `benchmark_tcp_relay` | TCP relay 相对直连的转发成本；1400 B / 32 KiB 块 | 双向业务吞吐、块/秒、CPU 时间；直连使用相同生成与校验逻辑 |
| `tls_relay_benchmark.cpp` / `benchmark_tls_relay` | 两端生产 `relay_tls` 的 TCP ↔ TLS 1.3 X.509 ↔ TCP 成本 | 双向业务吞吐、CPU 时间；握手单独计时，记录协商版本和密码套件 |
| `udp_relay_benchmark.cpp` / `benchmark_udp_relay` | UDP/DTLS 两端分片封装与重组的往返成本（1400 B / 4096 B）和双向饱和负载（1400 B） | DTLS 握手与服务确认、RTT p50/p95/p99、发包/转发 pps、业务吞吐、各方向接收量、丢包率、乱序数 |
| `flow_benchmark.cpp` / `benchmark_flow` | 多跳吞吐、分阶段调速、单流暂停与恢复 | 终点吞吐、每流等待分位数、收敛时间、公平性、CPU、RSS、窗口占用和资源排空 |

`benchmark_flow` 默认不限速。用 `--rates-mbps` 指定各阶段速率，用 `--pause-flow-ms` 暂停一条流。runner 的 `--cases flow` 和 `--cases congestion` 分别运行不限速和拥塞场景，结果目录保持独立。

`benchmark.h` 统一输出；`relay_workload.h` 复用 socket 建立、收发与完整性校验；`flow_workload.h` 复用真实 FlowProtocol/NodeLink 拓扑、采样与资源检查。实验入口负责定义各自的负载和默认参数。

## 构建和运行

```sh
cmake -S . -B build-flow-perf -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF -DBUILD_BENCHMARKS=ON
cmake --build build-flow-perf --target benchmarks --parallel 2

# 只验证真实单节点业务。
python3 benchmark/run_benchmarks.py --build-dir build-flow-perf --quick --cases business

# 五个可执行文件，共七个短时场景。
python3 benchmark/run_benchmarks.py --build-dir build-flow-perf --quick

# 业务和 Relay 各重复三次。Flow 预热 2 秒，吞吐和调速每阶段测量 5 秒。
# 拥塞场景另运行一次单流暂停实验（暂停 3 秒，测量 8 秒）。
python3 benchmark/run_benchmarks.py --build-dir build-flow-perf

# 只运行指定通道。
python3 benchmark/run_benchmarks.py --build-dir build-flow-perf --cases tcp_relay tls_relay
```

runner 为每次运行创建独立目录，默认位于 `<build-dir>/benchmark/results/<UTC 时间戳>/`，记录环境、构建参数、源码摘要、Git 状态、实际命令和日志。`relays.csv` 保存业务和通道各项中位数，包括各轮 UDP RTT 分位数的中位数、发包率与丢包率，`phases.csv` 保存 Flow/拥塞各阶段统计，`报告.md` 与 `flow-report.md` 便于查阅。失败或超时返回非零，原始记录仍保留。`--output DIRECTORY` 可指定新的运行目录，`--timeout-seconds` 默认 120 秒。

业务和三个 Relay 入口均支持 `--iterations N --repeats N --output FILE.json`。TCP/TLS 的 iterations 表示每个方向的业务块数，UDP 表示往返次数和饱和实验每方向的发包数；JSON 的 operations 分别为完成的方向块数、握手数、往返数或成功转发报文数。默认业务为 1024，TCP/TLS 微基准为 4096，UDP 微基准为 65536。默认重复三次。

## 多服务注册、发现与并发接入

Linux 和 Python 3.11+。从仓库根目录运行，使用真实 Node、发布 Agent 和消费 Agent 进程、仓库测试证书及 IPv4 回环临时端口。各服务共用一个回显目标。每组实验须使用新的输出目录。

```sh
cmake --build build-flow-perf --target relayweave_node relayweave_agent --parallel 2
run_service_scale() { python3 benchmark/service_scale.py --build-dir build-flow-perf "$@"; }

# 先测二进制默认值，再单独提高每个发布会话的注册上限。
run_service_scale --services 16 17 256 --output benchmark/results/registration
run_service_scale --per-session 256 --services 99 100 101 256 --output benchmark/results/discovery

# 8 个消费端各自查找全部服务。单消费端时可继续发业务流量。
run_service_scale --per-session 256 --agent-queue 512 --node-queue 512 --consumers 8 \
  --services 16 256 --output benchmark/results/fanout
run_service_scale --per-session 256 --agent-queue 512 --node-queue 512 --services 1 64 256 \
  --protocol tcp tls udp dtls --connections 256 --batch 32 --rounds 10 --repeats 3 --echo-rcvbuf 4194304 \
  --output benchmark/results/echo
```

默认保留二进制的注册和队列配置，UDP 中继上限显式设为 1024，收发不限速。注册未全部成功时跳过发现，发现阶段连续两次断开时记录失败。未指定 `--connections` 时只测控制面。接入按顺序轮转各服务，默认一次发起全部连接，`--batch` 设定每批大小，上一批完成首响后才启动下一批，成功的连接保持到复用阶段。每条连接再串行回显 `--rounds` 次，每次 `--size` 字节（默认 64）。每次回显默认等待 3 秒，失败后该连接退出本轮。

UDP / DTLS 每个客户端只发一次首包。分阶段的 `udp_drops` 记录 Linux 对 Node 和回显目标两个共享 socket 的丢包计数增量。`--echo-rcvbuf` 只设置压测回显目标的 `SO_RCVBUF`，默认沿用系统设置，`echo_rcvbuf` 保存内核返回的有效值。

`args.json` 和每轮目录保留参数、配置和日志。`results.jsonl` 每行一轮，容量拒绝、断线与请求失败属于实验结果。发布和发现时间从启动对应进程算到观测到全部日志，含进程启动、mTLS 和约 1 ms 轮询误差。`first` 和 `steady` 分别统计首次往返、复用往返的成功数、错误和成功样本分位数。线程 CPU 来自 Linux `/proc`，`driver` 含压测客户端和回显目标，若接近占满一核，测得的请求速率也受压测端限制。RSS 不含内核 socket 缓冲。

## 单节点业务流程

```sh
build-flow-perf/benchmark/benchmark_business --iterations 1024 --repeats 3 \
  --output build-flow-perf/benchmark/results/business.json
```

一个进程在 IPv4 回环上启动真实的 `RelayNode` 与两个 `RelayAgent`。Node 的四个执行域和每个 Agent 的两个执行域各用一个线程，应用与目标共用主线程。使用仓库测试证书完成控制面 mTLS、服务注册和发现。基准只在所属执行域读取就绪与排空状态，不注入路由、端点或服务记录。三项服务都发现后才开始测量，每轮重建业务会话，复用控制连接。

| JSON 用例后缀 | 计时范围与校验 |
|---|---|
| `first_reply` | 从 TCP 连接或 UDP 首包开始，目标收到并校验 64 字节请求，应用收到并校验 64 字节回复后结束。包含选路、建流、接入和目标访问。TLS 还包括双向 X.509 握手和加密服务名确认，UDP 包括首包缓存与分片协商。 |
| `duplex` | TCP/TLS 各方向并发传输 `iterations` 个 32 KiB 业务块。按序号、方向和内容校验，双向完整交付后停止，首响和关闭均不计入。 |
| `application_eof` | 两端应用半关闭写端至两端读到 EOF。额外字节或非正常 EOF 使实验失败。TLS 内部收尾和会话排空可能晚于应用 EOF。 |
| `roundtrip/1400`、`roundtrip/4096` | 同一 UDP 关联各执行 `iterations` 次单在途往返。目标修改末字节后回复，检查完整内容、源端点稳定性和顺序。每次只计一条请求和一条回复的业务字节，分片及协议头不计入。 |

每种协议结束后等待两端 Agent 和 Node 的业务会话全部移除。基准将 Consumer UDP 空闲回收设为 500 ms，排空等待不计入吞吐。每轮有 30 秒保护期限。三种协议的首响各采样一次，每轮共九项记录。runner 校验阶段是否齐全、重复次数、操作数和载荷字节数。各阶段 CPU 是进程总 CPU，包含控制线程、流量生成和校验。

## 多跳 Flow

```sh
# A → B → C，100 条 Flow 复用两条真实 TCP NodeLink，不限速。
build-flow-perf/benchmark/benchmark_flow --nodes 3 --flows 100 \
  --warmup-seconds 2 --phase-seconds 5 --output build-flow-perf/benchmark/results/flow-3nodes

# 对照：分别修改 --nodes 2/3/5，--flows 1/10/100，--chunk-bytes 4096/32768。
# 每次只改一个变量并使用新的输出目录；--duplex 1 测量双向传输。
```

支持 2–8 个节点、1–100 条 Flow、16–65467 B 数据块、1–120 秒测量阶段。`--nodes` 是端点在内的节点数，跳数为 nodes−1。吞吐按终点完成消费的时间归属阶段，预热和排空不计入阶段吞吐。runner 逐阶段核对 `timeline.csv` 和 `flows.csv` 的接收字节总数。

## 带宽拥塞与背压

```sh
# 终点消费带宽：1 Gbps → 100 Mbps → 500 Mbps → 1 Gbps。
build-flow-perf/benchmark/benchmark_flow --nodes 3 --flows 100 \
  --rates-mbps 1000,100,500,1000 --phase-seconds 5 \
  --output build-flow-perf/benchmark/results/congestion-steps

# 单条流暂停，其余流继续；观察背压隔离及恢复。
build-flow-perf/benchmark/benchmark_flow --flows 100 --rates-mbps 0 \
  --pause-flow-ms 3000 --phase-seconds 8 \
  --output build-flow-perf/benchmark/results/congestion-slow-flow

# 真实网络瓶颈：每跳 RTT 100 ms，按阶段改变每条 NodeLink 两方向的带宽。
python3 benchmark/run_congestion_network.py \
  --benchmark build-flow-perf/benchmark/benchmark_flow \
  --nodes 3 --flows 100 --rtt-ms 100 --rates-mbps 1000,100,500,1000 \
  --warmup-seconds 5 --phase-seconds 5 \
  --output build-flow-perf/benchmark/results/congestion-network

# 单个实验目录或包含多个实验的父目录均可；--plot 额外需要 matplotlib。
python3 benchmark/flow_report.py build-flow-perf/benchmark/results/congestion-steps --plot
```

终点消费实验使用生产 TokenBucket，按每流等分目标速率，观察应用层信用周转；它模拟下游消费速度，不代表物理链路拥塞。真实网络实验在一次性 user/network namespace 内用 HTB 调带宽、IFB/netem 加接收延迟，建链前即应用整形，保存实际切换时间、TCP 状态及 qdisc 统计。要求 Linux、`unshare`、`ip`、`tc`、`ss`、用户命名空间与 IFB 支持；不可用时明确失败，不操作宿主网卡。它测量 Flow 信用控制与内核 TCP 拥塞控制共同作用的结果。

CLI 的 Mbps 是每方向聚合目标，0 表示不限速；双向实验的汇总吞吐和目标均为两个方向之和。每个实验输出 `timeline.csv`（100 ms 采样）、`flows.csv`（每流每阶段字节数和等待分位数）、`metadata.json`、`summary.json`。

排空预算为 10 秒加上预计传输时间的两倍，预计时间按未消费载荷（含每流一个可能尚未完成交接的数据块）和末阶段速率计算。网络模式取两个方向中较大的积压；消费限速模式按积压最多的流及其等分速率计算；不限速模式保留 10 秒。`drain.json` 在排空开始时发布预算，网络 runner 使用同一预算等待退出；`summary.json` 记录积压上界、超时预算和实际排空耗时。

收敛定义为至少 500 ms 的滑动窗口连续三次进入目标 ±10%，包含约 0.7 秒的统计观察下限。后半阶段吞吐用于稳态比较；未达到目标保留原始结果，不等同于功能失败。`phases.csv` 另存正向超额字节、阶段净超额字节、Jain 公平指数（1 表示等份）及健康流最低/最高吞吐，`flows.csv` 的等待分位数为直方图微秒上界。

流控的数学模型、固定容量参数、节点 20 ms 批次与各场景扫描结论统一见
[RelayWeave 逐跳信用流控机制](../docs/RelayWeave设计.md#54-逐跳信用流控机制-hop-by-hop-credit-flow-control)。
精确期限、即时刷新及多 Flow 批次隔离由 `lnk_flow_control` 回归验证；
本目录的普通 Flow、拥塞与网络基准用于测量吞吐、等待和实际内存。

## 测量边界

- TCP/TLS 通道微基准使用真实本机 socket，socket 建立、证书加载不计入转发时间。TLS 单列握手，两端均运行生产转发协程，业务 FIN 计入转发，TLS 关闭在转发计时结束后执行。此入口不执行 Node 绑定及服务名确认。
- UDP/DTLS 通道微基准使用两组 `relay_udp_connected` 和已激活的 `UdpChannel`，双向每片用户载荷上限固定为 1456 字节。1400 字节走单片，4096 字节触发多片重组。DTLS 握手与服务确认单独计时。实际业务的分片预算由建流协商决定。
- 单在途 UDP 只用于观察往返。饱和实验双向独立收发，注入结束后继续接收 200 ms，计时截止点取最后一次注入与最后一次有效交付中较晚者。空等时间剔除，丢包按实际接收量记录。重复序号、数据损坏或任一方向无进展均为失败。
- Flow 采样检查每方向信用窗口。排空并释放端点和协议持有者后，通过一次执行器交接让末尾回调退出，再以弱引用检查池最终销毁，结果写入 `pool_resources_released_after_cleanup`。旧字段 `payloads_released_after_stop` 仅表示在用载荷已归还。RSS 不含内核 socket 和整形队列。
- 四个通道基准均采用单进程、单 io_context、单线程。多跳 Flow 测量不包含 Agent、控制面建路或 TLS 接入。单节点业务和多跳 Flow 的结果不能直接相加推算多跳业务性能。

## 云端混合负载

[`run_cloud_mix.sh`](run_cloud_mix.sh) 在临时 Linux 用户和网络命名空间中运行 [`cloud_mix.py`](cloud_mix.py)，只启用 MTU 1500 的回环网卡，使测试进程能够执行项目自带的 ICMP 探测。需要 Python 3.11+、`unshare`、`taskset`、`ip`、`ss` 和 Linux `/proc`。双 Node 实验还使用 OpenSSL CLI 创建一次性测试证书，限速实验需要 `tc` 和 netem。

```sh
cmake --build build-flow-perf --target relayweave_node relayweave_agent relayweave_proxy --parallel 2
run_cloud_workload() { benchmark/run_cloud_mix.sh --build-dir build-flow-perf "$@"; }

# 200 个服务，两个热点代理各 50 条 TLS 隧道，一个 UDP 服务有 2 个关联。
run_cloud_workload --services 200 --connections 100 --flows 2 --loads 0+0 40+60 100+100 \
  --seconds 5 --output benchmark/results/cloud-shared
# 复用上述默认服务和连接数，比较 TLS 短连接对同一 Agent 上 UDP 的影响。
run_cloud_workload --opens 20 --loads 40+60 --output benchmark/results/cloud-churn
run_cloud_workload --opens 20 --split-udp --loads 40+60 --output benchmark/results/cloud-split
# 由两个真实 Node 组成指定路径。
run_cloud_workload --layout dual --loads 40+60 --output benchmark/results/cloud-dual
# 整形参数必须在命令开头。只对 Node 发出的 TCP/UDP 业务流量共用一个队列。
benchmark/run_cloud_mix.sh --egress-mbps 100 --build-dir build-flow-perf \
  --loads 30+40 40+50 40+60 --output benchmark/results/cloud-shaped
```

- 默认把 Node、发布 Agent、Proxy 绑在 `--cloud 2,3`，消费 Agent 和驱动绑在 `--peer 0,1`。根据测试机允许的 CPU 列表调整。`--layout node` 只把 Node 放到服务端核组，`--layout dual` 在对侧核组再放一个入口 Node。`--split-udp` 在两端分别拆出承载 UDP 的 Agent。绑核不施加内存硬限制。
- `--loads` 每项为代理合计 Mbps 加 UDP 合计 Mbps，业务从目标向消费端发送。每个代理客户端执行 SOCKS5 CONNECT 或 HTTP CONNECT，再校验隧道对应关系。代理载荷为 16 KiB，UDP 默认 1400 B，可改 `--packet` 或选 `--datagram dtls`。其余服务仅发布和发现。单会话服务上限设为 256，控制队列默认 512。指定 `--example-rates` 时采用 Node 完整示例中每方向每中继 2 MB/s 的限速。
- 常驻连接每批 16 个。`--opens` 以每秒五批额外创建短隧道，记录实际完成数和成功首响分位数。`--slow-mib` 在常规阶段结束后向前 `--slow-clients` 条不再读取的连接各发送指定 MiB，检查积压。这会额外占用内存，按测试环境选择负载。
- 输出目录须为新目录。`args.json` 保存参数，`results.jsonl` 每行一个阶段。`cpu_pct` 中 100 表示一核，`memory` 为阶段结束快照，`socket_bytes` 按测试进程的 socket inode 汇总 `ss -m` 的 r、w、f、o 字段，用于估算队列占用。流量阶段的时延为同机单向应用交付时间。`goodput_mbps` 只算阶段内收到的有效载荷，成功计数包含末尾排空，UDP 丢失在额外等待后统计。生成端、接收端和同机调度都会影响结果。


### Agent 1.1.1 传输线程对照

`relayweave-agent` 的三个执行器各由一个线程运行。`benchmark_business` 也分别启动 TCP 和 UDP 工作线程，分别在所属执行器核对服务发现与会话排空。`BUILD_BENCHMARKS=ON` 允许混合压测启用 Agent 定时器采样。普通构建不包含该采样器。

```sh
benchmark/run_cloud_mix.sh --build-dir build-service-scale --output benchmark/results/mix/agent-tls60 \
  --loads 40+60 --seconds 6 --opens 60 --worker-delay
benchmark/run_cloud_mix.sh --build-dir build-service-scale --output benchmark/results/mix/agent-dtls16 \
  --loads 40+60 --seconds 6 --datagram dtls --dtls-opens 16 --worker-delay
```

- `--opens` 每秒分五批新建代理隧道。`--dtls-opens N` 每秒在独立 DTLS 服务上同时创建 N 条关联，可叠加于 UDP 或 DTLS 常驻流量。新建模式保留各批客户端 socket，避免端口复用。加 `--dtls-reuse` 时，消费端空闲超时改为 350 ms，下批复用同一组源端口。该模式应保持常驻流持续发包。两类突发互斥，每个 DTLS 突发实验只测一个负载档，全部关联数受测试 Node 的 128 条上限约束。
- `--uplink` 仅反转 UDP 流量方向。`--producer-binary` 和 `--consumer-binary` 可为某一端替换同协议的 Agent 二进制，方便单独验证接收缓冲。原始 1.1.0 与当前 1.1.1 必须分别使用完整配套的 Node 和 Agent。
- 每轮使用新目录。`results.jsonl` 内 `traffic.churn` 分开报告计划、实际发起、窗口内完成、晚到和失败数。短隧道在完成代理握手并收到校验回复时记为成功。TLS 批次如遇协议错误或超时，整轮以非零状态退出，不应当作成功样本。
- `--worker-delay` 在每个工作线程设置 5 ms 单次定时器，回调后重新计时。`*.delay` 记录单调时钟的回调时刻和延误，单位均为微秒。`worker_delay` 只汇总负载窗口内完成的回调，`p100_ms` 是最大值。旧版无探针时输出空表。
- `socket_drops` 以 inode 关联负载前后可见的 IPv4 UDP socket，`udp_rx_sampled_peak_bytes` 每 50 ms 采样一次，有可能错过更短的积压。`closed_udp_inodes` 标记已消失的 socket，不能据此还原其生命周期丢包。`ss` 在部分隔离网络中没有 UDP 内存数据，此时从 `/proc/net/udp` 获取队列和丢包，`receive_limit` 留空，以进程日志中的 `SO_RCVBUF` 回读为准。`mem_available_kib` 为负载结束时整台测试机的可用内存。进程 PSS、FD 和内核队列为快照，不能替代长期内存峰值。

**本地验收口径**　仅适用于上面的每秒 60 条 TLS 新建连接场景。使用相同的机器、绑核、证书和构建选项，基线与候选版本交替各跑五轮。每轮 6 秒，100 条常驻隧道、2 条 UDP 关联、1400 B 包，无出口整形。结果见[云端性能评估](../docs/RelayWeave云端性能评估与优化建议.md#36-agent-传输线程隔离)。

- 每轮检查发布端、消费端的 UDP 接收 socket，要求两端各自零丢弃。对照窗口内若有 socket 消失且缺少关闭前计数，不能据此判定零丢弃。按唯一序号计算的应用丢包率须低于 1%，360 条短连接至少 342 条在窗口内完成。
- 吞吐和时延取各轮指标的中位数，另列最差轮。UDP 交付 p95 低于 15 ms，代理有效吞吐至少为基线的 95%，常驻代理交付和短连接首响的 p95 分别不超过基线的 110%。
- 功能回归覆盖配额、排空和启动异常。可用 `ctest --test-dir build -R 'datagram_start|forwarder|udp_receive_buffer'` 复核。Linux 的 `udp_receive_buffer` 以当前内核上限验证五类 socket 的首次打开和重建。要复测受限情况，可在一次性虚拟机中分别设定 `rmem_max` 为 128 KiB、1 MiB 和 4 MiB，预期分别有 5、2、0 类记录 `limited`。

### 离线汇总与归档

每轮用独立子目录保存 `args.json` 和 `results.jsonl`。例如，将上面的两个场景分别输出到 `benchmark/results/mix/agent-tls60` 和 `benchmark/results/mix/agent-dtls16` 后，运行以下命令。多轮对照按实际轮数调整 `--expect-runs`，可用 `--exclude 目录名` 排除冒烟测试。

```sh
python3 benchmark/summarize.py benchmark/results/mix --expect-runs 2 --csv benchmark/results/mix.csv
python3 benchmark/package_cloud_results.py benchmark/results/mix --expect-runs 2 --output benchmark/results/mix.zip

raw_dir=$(mktemp -d)
python3 -m zipfile -e benchmark/results/mix.zip "$raw_dir"
python3 "$raw_dir/summarize.py" "$raw_dir" --expect-runs 2 --csv "$raw_dir/rebuilt.csv"
cmp "$raw_dir/rebuilt.csv" "$raw_dir/summary.csv"
python3 -B test/tools/cloud_summary_test.py
```

[汇总器](summarize.py)按目录名排序，每个 `traffic` 窗口输出一行。按 `ready.affinity` 选择绑定在服务端核组的进程，从 `cpu_pct` 逐轮求和得到 `cloud_cpu`，再按组统计中位数和最差轮。进程列 `proc_*_cpu` 已包含对应的 `thread_*_cpu` 线程值。缺少服务端进程测量、两侧核组重叠或窗口不完整会报错。未启用的独立 UDP 进程及未采集的线程列留空。

[打包脚本](package_cloud_results.py)保留原始记录、去除本机绝对路径的参数、定时器采样、缓冲日志摘录及离线工具，不包含证书、进程配置或完整运行日志。ZIP 存在本地，Git 检出不包含该文件。离线复算只需 Python 3.11 和标准库。
