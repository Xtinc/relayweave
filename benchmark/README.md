# 业务流程与通道 benchmark

[UDP 黑盒长测](udp_soak.md)在两端各启动一次，加 `--hour` 约一小时跑完 20 个阶段，自动生成含每阶段独立时间曲线和中文阶段对比图的 Markdown 报告与 `report.zip`。

测量用户可见的首响和吞吐时运行 `business`。定位单个转发环节的开销时运行五个通道基准。所有入口手动运行，与功能 CTest 分开，不设置跨机器通用性能门槛。

| 文件 / 可执行目标 | 测量问题 | 关键指标 |
|---|---|---|
| `business_benchmark.cpp` / `benchmark_business` | 应用经 Consumer Agent、单个 Node、Producer Agent 访问目标 | 首次往返、TCP/TLS 双向吞吐和应用 EOF、UDP 往返分位数 |
| `tcp_relay_benchmark.cpp` / `benchmark_tcp_relay` | TCP relay 相对直连的转发成本；1400 B / 32 KiB 块 | 双向业务吞吐、块/秒、CPU 时间；直连使用相同生成与校验逻辑 |
| `tls_relay_benchmark.cpp` / `benchmark_tls_relay` | 两端生产 `relay_tls` 的 TCP ↔ TLS 1.3 X.509 ↔ TCP 成本 | 双向业务吞吐、CPU 时间；握手单独计时，记录协商版本和密码套件 |
| `udp_relay_benchmark.cpp` / `benchmark_udp_relay` | 两端分片封装与重组的往返成本（1400 B / 4096 B）和双向饱和负载（1400 B） | RTT p50/p95/p99、发包/转发 pps、业务吞吐、各方向接收量、丢包率、乱序数 |
| `flow_benchmark.cpp` / `benchmark_flow` | Flow 复用与多跳转发的开销 | 终点吞吐、每流发送等待 p50/p95/p99、CPU、RSS、各节点逻辑窗口占用与池释放状态 |
| `congestion_benchmark.cpp` / `benchmark_congestion` | 带宽降低、恢复与单流暂停时的信用流控及背压能力 | 稳态吞吐、收敛时间、超额字节、公平性、健康流进展、缓存上限与排空 |

`benchmark.h` 统一输出；`relay_workload.h` 复用 socket 建立、收发与完整性校验；`flow_workload.h` 复用真实 FlowProtocol/NodeLink 拓扑、采样与资源检查。实验入口负责定义各自的负载和默认参数。

## 构建和运行

```sh
cmake -S . -B build-flow-perf -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF -DBUILD_BENCHMARKS=ON
cmake --build build-flow-perf --target benchmarks --parallel 2

# 只验证真实单节点业务。
python3 benchmark/run_benchmarks.py --build-dir build-flow-perf --quick --cases business

# 全部六个入口，共七个短时场景。
python3 benchmark/run_benchmarks.py --build-dir build-flow-perf --quick

# 业务和 Relay 各重复三次。Flow 预热 2 秒，吞吐和调速每阶段测量 5 秒。
# 拥塞入口另运行一次单流暂停实验（暂停 3 秒，测量 8 秒）。
python3 benchmark/run_benchmarks.py --build-dir build-flow-perf

# 只运行指定通道。
python3 benchmark/run_benchmarks.py --build-dir build-flow-perf --cases tcp_relay tls_relay
```

runner 为每次运行创建独立目录，默认位于 `<build-dir>/benchmark/results/<UTC 时间戳>/`，记录环境、构建参数、源码摘要、Git 状态、实际命令和日志。`relays.csv` 保存业务和通道各项中位数，包括各轮 UDP RTT 分位数的中位数、发包率与丢包率，`phases.csv` 保存 Flow/拥塞各阶段统计，`报告.md` 与 `flow-report.md` 便于查阅。失败或超时返回非零，原始记录仍保留。`--output DIRECTORY` 可指定新的运行目录，`--timeout-seconds` 默认 120 秒。

业务和三个 Relay 入口均支持 `--iterations N --repeats N --output FILE.json`。TCP/TLS 的 iterations 表示每个方向的业务块数，UDP 表示往返次数和饱和实验每方向的发包数；JSON 的 operations 分别为完成的方向块数、握手数、往返数或成功转发报文数。默认业务为 1024，TCP/TLS 微基准为 4096，UDP 微基准为 65536。默认重复三次。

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
build-flow-perf/benchmark/benchmark_congestion --nodes 3 --flows 100 \
  --rates-mbps 1000,100,500,1000 --phase-seconds 5 \
  --output build-flow-perf/benchmark/results/congestion-steps

# 单条流暂停，其余流继续；观察背压隔离及恢复。
build-flow-perf/benchmark/benchmark_congestion --flows 100 --rates-mbps 0 \
  --pause-flow-ms 3000 --phase-seconds 8 \
  --output build-flow-perf/benchmark/results/congestion-slow-flow

# 真实网络瓶颈：每跳 RTT 100 ms，按阶段改变每条 NodeLink 两方向的带宽。
python3 benchmark/run_congestion_network.py \
  --benchmark build-flow-perf/benchmark/benchmark_congestion \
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
- UDP 通道微基准使用两组 `relay_udp_connected` 和已激活的 `UdpChannel`，双向每片用户载荷上限固定为 1456 字节。1400 字节走单片，4096 字节触发多片重组。实际业务的分片预算由建流协商决定。
- 单在途 UDP 只用于观察往返。饱和实验双向独立收发，注入结束后继续接收 200 ms，计时截止点取最后一次注入与最后一次有效交付中较晚者。空等时间剔除，丢包按实际接收量记录。重复序号、数据损坏或任一方向无进展均为失败。
- TLS、UDP 微基准的转发路径与旧版本不同，已更换用例名。比较历史结果时要保持转发端数、分片格式和计时范围一致。
- Flow 采样检查每方向信用窗口。排空并释放端点和协议持有者后，通过一次执行器交接让末尾回调退出，再以弱引用检查池最终销毁，结果写入 `pool_resources_released_after_cleanup`。旧字段 `payloads_released_after_stop` 仅表示在用载荷已归还。RSS 不含内核 socket 和整形队列。
- 五个通道基准均采用单进程、单 io_context、单线程。多跳 Flow 测量不包含 Agent、控制面建路或 TLS 接入。单节点业务和多跳 Flow 的结果不能直接相加推算多跳业务性能。
