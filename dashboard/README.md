# Proxy Cluster Dashboard

A Python control-channel client + web dashboard for the C++ TLS proxy cluster
(`node/src/relay_node.cpp`). It establishes the same mutual-TLS control
channel the C++ `RelayAgent` uses, identifies its entry node with
`server.identify`, periodically requests `server.cluster` and
`topology.query`, and renders the reports returned by the cluster in a
browser dashboard.

## Files

| File | Purpose |
|------|---------|
| `proxy_protocol.py` | Wire protocol: 4-byte big-endian length header + CBOR payload (`cbor2`). Mirrors `protocol/inc/message.h` (max frame payload 64 KiB, max logical message 16 MiB, max command length 32). |
| `proxy_client.py`   | One background-thread mTLS client: handshake, heartbeat, periodic service-status and topology queries, history capture, and auto-reconnect. |
| `flow_map.py` | In-memory collection rounds, Ready business pairing, route grouping, deterministic metro layout and SVG generation. |
| `history_store.py`  | SQLite persistence and time-range/downsampled chart queries. |
| `ip_location.py`    | Background public-IP geolocation, UNECE UN/LOCODE matching, and persistent caches. |
| `dashboard.py`      | Single-process Waitress/Flask service: serves the page and `/api/snapshot`. |
| `templates/dashboard.html` | Page markup and initial theme selection. Flask includes the stylesheet and scripts in the same response. |
| `templates/dashboard.css`, `templates/dashboard.js` | Page styles, polling, charts and interactive views. |
| `templates/flow_lanes.js` | Parallel route geometry shared by the browser and lane tests. |

Browser responses negotiate gzip through the standard `Accept-Encoding`
header.  The first `/api/snapshot` request returns the selected history
window and a `history_cursor`; later requests send that cursor as
`history_after` and receive only newer chart samples.  Changing either chart
range or mouse selection resets the cursor and performs a new full-window request.
Both charts offer **1m / 1h / 1d / 7d**. Drag across a chart to zoom into an
interval or hold Ctrl, Command or Shift while scrolling to zoom around the pointer.
Double-click or choose **Reset zoom** to restore the selected preset. Time axes remain continuous; missing samples leave blank gaps.
Zoom queries filter their exact interval before downsampling. Chart samples
expire after seven days in SQLite and in browser history; the database size
cap can remove older samples sooner. Expired rows are cleaned at startup and
during collection and queries, including while collection is idle.

History samples use integer Node/service identifiers; names are stored once in
small catalog tables. Both sample tables use `WITHOUT ROWID` with a primary key
ordered by series and timestamp, with no secondary sample indexes. Chart queries
and expiration both seek each series' primary-key timestamp range. Size-based
trimming removes the oldest samples per series, retaining each series' latest
point until it expires. Location cache tables also use `WITHOUT ROWID`.
Raw sampling frequency, timestamp precision and chart aggregation are unchanged.
When upgrading from the old schema, stop the old dashboard and remove its
database and WAL/SHM files before deploying the new dashboard. Startup opens the
database and creates any missing tables using this schema; it contains no old
schema detection or migration. New history survives normal restarts.

## Protocol summary (from the C++ source)

- **Transport**: TCP → mutual TLS. The server runs
  `verify_peer | verify_fail_if_no_peer_cert`, so the client **must** present a
  `dashboard` role certificate signed by the server's `client-ca.pem`. The client verifies the
  server against `server-ca.pem`. The Dashboard passes `certificate.server_name`
  to Python TLS for identity verification, falling back to `server.host` when
  the setting is empty or omitted. The C++ Agent always verifies `server.host`.
- **Frame**: `struct { uint32_be length; uint8_t payload[length]; }`, length in
  `[1, 64 KiB]`.
- **Payload**: CBOR object `{"command": str, "params": obj?}` (nlohmann::json
  `to_cbor`).
- **Heartbeat**: the Node sends `ping` every `heartbeat_interval_ms` (5s by default).
  Each complete inbound frame refreshes its `heartbeat_timeout_ms` deadline
  (30s by default, 20s in the example). The client replies `pong` to each `ping`.
- **Commands used here**:
  - `server.identify {}` → `server.identified {node_id, network_ports}`. This handshake is
    completed before cluster polling starts.
  - `server.cluster {request_id, journal_after?}` → one complete `server.status.reported` message per node with
    `{request_id, node_id, uptime_ms, agents:[...], services:[...], relays:[...], journal?}`. `proxy_protocol.MessageReceiver`
    transparently assembles large messages before they reach the client. Single services
    and accessor maps can span frames. Node membership, advertised addresses, and queue
    delays are supplied only by `topology.snapshot`.
  - Each service entry contains `{service, protocol, rx_bytes, tx_bytes,
    rx_bytes_per_second, tx_bytes_per_second, accessors}`. `accessors` maps
    active consumer control peers to their relay connection counts; this field
    is required by the dashboard protocol. `rx_bytes` /
    `tx_bytes` are cumulative bytes since service registration (saturating);
    `rx_bytes_per_second` / `tx_bytes_per_second` are a 1 s EMA in **bytes/s**
    (the dashboard renders them as bits/s). RX is producer/service → consumer,
    TX is consumer → producer. The dashboard shows each service's live RX/TX
    rate and cumulative bytes in the service table, and plots the selected
    service's RX/TX history in the realtime bandwidth chart. The service table
    shows the connection count beside each service. Expand a service to see its accessors.
  - `topology.query {request_id}` is accepted by any Node and routed to the
    Cluster Master. The Master returns one complete `topology.snapshot` message
    containing one coherent `epoch`, `snapshot_version`, `created_age_ms`,
    Node queue delays, and directed ICMP link summaries with `quality:{cost,confidence,usable}`. The protocol layer assembles
    the message before the Dashboard replaces its current topology data.

Large messages use consecutive CBOR fragment envelopes
`{"__fragment": [page_index, page_count, bytes]}` with a maximum 65472-byte chunk.
The TCP receiver uses one ordered assembly buffer. A final page with missing
predecessors discards the message while leaving the connection usable; no
reordering cache, message IDs, or assembly timers are needed. Node, Agent, and
Dashboard must be upgraded together; the former business pagination fields are removed.

## Topology collection and page content

The Cluster Master publishes the current member list. Every Node probes the
other advertised IPv4 endpoints once per second, maintains RTT, jitter, and
loss EMA locally, and reports link summaries, estimated IPv4 path MTU,
available bandwidth fraction and control, TCP and UDP queue delays every
five seconds. Membership and report changes invalidate the snapshot.
The Master builds the next version on demand when a query arrives.

Overview shows cluster status, current alerts, the flow map and history charts.
Topology expands the map. Analytics groups
the charts, a directed link matrix and the five largest traffic contributors.
The matrix supports RTT, jitter, loss, PMTU and quality score. Deeper blue means
a higher value of the selected metric within the current snapshot. The legend
shows the measured range. Amber, red and gray dots mark warning, critical and
unknown link health independently of that metric. Select a cell to open both link directions.
Services lists all registrations and Events provides the searchable journal.
The Node picker belongs to the queue chart; the header identifies the collection
entry. The map shows established TCP/TLS/UDP/DTLS businesses, independently of the
Node selected for queue history. Agent route calculations,
per-ingress candidate costs, and connection establishment are recorded in Agent logs. Topology collection still supplies
current membership and queue values; the API retains link quality data. The score
in that data is derived from cost as `100 * exp(-cost / 100)` and is not transmitted by Nodes.
Snapshot and source-report ages must remain below 15 seconds, and link age below
45 seconds; disconnects invalidate current availability while preserving historical scores.

## Node event journal

Each RelayNode owns a [NodeJournal](../protocol/inc/node_journal.h) on its control
executor. Its fixed 256-entry memory ring is independent of the normal log level.
It records startup, cluster connection and membership changes, service registration,
rejection and removal, control failures, relay admission and execution errors.
All four TCP listeners report new bans as `blacklist.ban` (warning), with the
listener name, source IP, failure count and initial number of one-minute rounds.
Repeated blocked connections extend the ban without creating more events.
When a listener cannot track a new IP because its blacklist is full, it reports
`blacklist.full` (error) once per round with the listener name and capacity.
Agent data and NodeLink TCP post blacklist events directly to the journal's
control executor. These events do not consume Link or Flow notification slots.
Each registration batch with failures produces one `service.rejected` event for the
first rejection encountered. The Agent receives every failure in `service.result`.
Local topology reports sample bandwidth, queue and ICMP health every five seconds.
These metrics generate events when severity changes, including recovery.
Routine transfers and polling generate no journal entries.

The collector sends `journal_after` as an object in `server.cluster`. An empty
object requests all retained entries. Subsequent requests send the latest
`{instance, seq}` for each known Node, keyed by Node ID. Omit the field to keep
the original status reply. The entry Node forwards the cursors through
`server.status.query` and validates remote journals in `server.status.report`.
Each responding Node returns its own optional `journal` in `server.status.reported`.

```json
{
  "instance": 495,
  "next_seq": 3,
  "dropped": 0,
  "entries": [
    {"seq": 2, "time_ms": 1797732000000, "uptime_ms": 5000,
     "level": "warn", "code": "queue.delay", "detail": "TCP queue 15000 µs"}
  ]
}
```

Sequences begin at 1. An instance mismatch or unknown Node requests the
retained window. Otherwise only records strictly newer than the cursor are
returned, oldest first. `dropped` counts overwrites since startup, including
entries a dashboard may already have read. Wall time is Unix milliseconds
from each Node's clock. Clock skew can affect cross-node ordering.
Upgrade cluster Nodes before enabling the new collector. Legacy Nodes may
omit the journal and still supply service status.

Dashboard retains up to 512 recent events in process memory, including events
from previous Node instances. It deduplicates on Node ID, instance and sequence.
The HTTP snapshot exposes `events` newest first with string instance and sequence
IDs. Only the Events tab requests the list. Other tabs use `include_events=0`
to receive the journal version without event rows. A matching `journal_version`
also returns `events: null` to reuse the browser's cached list.
Node and severity filters, text search and paging run
locally. Active alerts use the current snapshot independently of event history.
Only the Node's surviving ring can be reread after Dashboard restarts. Events
never enter SQLite. A process that stops before the next poll can lose its
final events. Keep the ordinary logs for post-mortem diagnostics.

## Current Flows

Every status report must include `relays`, including an empty array when no
business is Ready. Upgrade all cluster Nodes and the Dashboard together;
this addition requires no Agent changes and has no old-status compatibility branch.
Controllers snapshot existing control-executor metadata, without reading data-plane queues.

| Kind | Fields in addition to `mode`, `service`, `protocol` |
|------|----------------------------------------------------|
| `single` | `uuid`, `consumer_peer`, `producer_peer` |
| `multi`, `role=ingress` | `epoch`, `flow_id`, `agent_peer` (Consumer), ordered `path` |
| `multi`, `role=egress` | `epoch`, `flow_id`, `agent_peer` (Producer) |

Python groups reports by the `server.cluster` request ID and the known member
set. A complete round replaces the displayed businesses; after three polling
cycles an incomplete round is published with its missing Nodes listed. Multi
endpoints must match within that round on epoch, Flow ID, service, protocol and
path endpoints. Missing or conflicting endpoints count as unmatched and produce
no inferred route. Disconnects clear current availability; membership or epoch
changes invalidate old rounds. Empty reports remove closed businesses.

`/api/snapshot` includes `flow_map`: collection state, missing Nodes, unmatched
count, business/route counts, route details, Node/Agent summaries, directed link
diagnostics and escaped SVG. Optional
`flow_service` and `flow_protocol` query parameters filter the map in Python.
Business UUIDs, Flow IDs and epochs are decimal strings. Routes with identical
Agents, service, protocol and ordered Node path merge and list every business ID.
Agent stations are identified by the complete original control IP:port, including
the port. The same endpoint entering through different Nodes shares one station,
with every route Node and Consumer/Producer role retained in its details. Reports
do not contain a persistent Agent ID; different ports remain distinct. Nodes
share stations by Node ID. Geometry is undirected: reversing a route shares the
same track. Selecting a route overlays Consumer-to-Producer direction arrows.

### Map drawing rules

The constants and routing helpers in [`flow_map.py`](flow_map.py) are the source
of centerlines and initial SVG widths. The server uses stable station placement →
station-to-station routing → union of shared geometry → connection weighting →
SVG. [`test_flow_map.py`](test_flow_map.py) checks the following contracts:

1. **Stable placement.** Nodes occupy deterministic grid slots. Removed Nodes
   reserve their slots for the Dashboard process lifetime; active Agents also
   retain coordinates. New stations use free space, reserving symbol and label
   bounds. Connection counts, capacity values, route order and viewport size
   do not move existing stations. Geometry changes only when route IDs or Node
   membership change; count and capacity refreshes reuse it.
2. **Four approaches.** Nodes use their north/south/east/west center axes, without
   parallel approach offsets. Node–Node hops prefer the dominant displacement
   axis, with vertical ties. Node–Agent hops prefer vertical when
   `abs(dy) >= 0.6 * abs(dx)`, so lower Agents join a south trunk. A clear
   Node–Agent hop branches from that axis at the Agent's row/column with one
   rounded turn; it does not introduce an intermediate shared spine.
3. **Valid metro corridors.** Tracks are horizontal/vertical. Routing first tries
   clear simple candidates, preferring fewer turns and then shorter distance.
   Normal approach arms extend 64 units from Nodes. If these candidates are
   blocked, a coordinate-grid search finds a valid corridor with the fewest turns,
   then shortest distance for those ports. A blocked approach port triggers a
   search from the station center instead. Obstacle and unrelated-track rules
   take precedence over the preferred approach; the renderer never deliberately
   accepts an obstructed candidate. Clearances reserve room for the fixed
   stroke and rounded corners, independently of current counts.
4. **Shared trunks, not accidental connections.** Hops incident to a common
   station may use the same centerline. Unrelated station pairs may cross
   perpendicularly but cannot share a collinear interval. Coincident straight
   sections are split at overlap boundaries and rendered once; identical rounded
   curves are also rendered once. A perpendicular crossing does not join routes
   or combine their counts. Redundant points and short collinear spurs are removed
   before rounding; turn radius is at most 24 units and half either adjacent leg.
   Segments use flush end caps at joins, preventing the neutral track underlay
   from forming little arrow-shaped protrusions over neighboring color bands.
   A straight trunk with unchanged route contributions remains one continuous
   painted path through side branches. Tracks with fewer connections are painted
   before busier trunks, so their inner ends disappear under the trunk and visibly
   meet its edge; stable track ID breaks ties.
   Turns remain rounded. Direction arrows appear on the selected route.
   Text does not cause route detours.
5. **Fixed line width.** Each merged section uses the sum of its
   distinct routes' business counts. If both incident hops of one route use the
   same section, that route contributes once. Every track is 4 SVG units wide,
   independent of its connection count.
6. **Proportional color bands.** Each route receives
   `track_width * route_count / total_count`, ordered by stable route ID. Three
   connections and one connection yield 75% and 25% bands. Actual counts determine
   color shares within the fixed total width.
   `flow_map.shared_tracks` exposes the same totals,
   widths, route counts and shares used by SVG.
7. **Station size and capacity.** Nodes use an 18-unit-radius capacity ring with
   a 7-unit track with flat arc ends for a sharp used/remaining boundary.
   The station body has no outer outline or blank halo; its
   radius matches the capacity ring's outer edge (currently 21.5). Incoming
   tracks meet that edge directly. The colored arc and center percentage both
   show estimated remaining capacity (`available`). Zero headroom leaves
   only the pale track. Status is green at 30% or above, amber below
   30% or with queue delay at least 10 ms, and red below 10% or with queue delay
   at least 100 ms. Unknown capacity uses a dash and a dashed ring. A `!` badge
   marks warnings and a `?` marks unknown/stale measurements. Agent squares are
   14 units, with role labels. All dimensions scale together when zoomed.

#### Interactive route lanes

The browser requests `flow_centerlines=1` and uses the server's centerlines and
route IDs to lay out parallel lanes in [flow_lanes.js](templates/flow_lanes.js).
This skips server rendering of color bands and selection paths. The default
API response still includes the full SVG with the widths and shares in steps 5 and 6.

- Join matching routes on the same axis at all vertices, including interior
  branches and stations. Each route keeps one transverse coordinate for the
  entire straight run. At a right-angle turn inside a station, intersect the
  two offset axes so each straight remains horizontal or vertical. Routes that
  meet only inside a station can reuse a slot. Perpendicular crossings stay
  independent.
- Center the longest continuous routes as a group. Odd groups have a middle
  lane and even groups straddle the axis by half a spacing. Shorter routes
  use the side they turn toward, with earlier exits farther out. A one-sided
  branch can make the bundle asymmetric so the through routes stay straight.
  A visible exit takes precedence over a distant station turn. Order it
  outside the other routes sharing that vertex, even when it also continues
  straight. Conflicting exit constraints fall back to the preferred trunk
  order, with stable route IDs breaking ties.
- Carry lane order around shared turns starting with branching trunks. Intersect
  the shifted tangents to get each curve's control point. Limit offsets to
  6.4 SVG units and 75% of the adjacent turn radius to avoid folded curves.
- Use the resulting paths for the colored lanes and selection overlays.
  Position direction arrows on the corresponding shifted straights.

Run `node test/tools/dashboard_lanes_test.cjs` at the repository root to check
lane geometry without installing browser dependencies.

Shortened station labels retain their full names in hover titles. The map uses
background-colored label outlines where tracks pass behind text.

The Node-provided `available` ratio is
already in `topology.snapshot`; Dashboard retains it in `topology.nodes` and
`flow_map.nodes`. This is remaining configured Node bandwidth, not measured
NodeLink capacity or an absolute Mbps value. Snapshot/source-report ages of
15 seconds or a collection disconnect invalidate the ratio.

`flow_map.nodes` includes Node address, report age, queue delays, display state,
`available`, `connection_count`, `partial` and `route_ids`. Stations include idle
topology members. Connection count sums
the displayed businesses that traverse the Node once each, including intermediate
Nodes; it does not sum both incident hops. Pending or disconnected collections
have unknown counts, and partial rounds expose known counts as lower bounds.
These counts describe businesses rather than physical NodeLinks.

Routes use a restrained transit palette, matching line swatches in the legend.
The map uses a subtle dot grid and theme-aware station, label and ring colors.
Stations remain above all tracks. Click or keyboard-activate a Node, Agent,
route section, or legend button to inspect its details. Shared sections list their
routes for selection. Selecting a route highlights its entire path, dims unrelated
stations/tracks, shows direction arrows and lists both directions of each measured
Node hop. The panel exposes business UUIDs, epochs and Flow IDs. Service and
protocol filters affect the map while retaining idle topology members. Refreshes
retain the selected item while it remains visible; disappearing or filtered items
clear selection and show an explanatory message.

The desktop map and inspector share a responsive row. On small screens
the inspector moves below the map. Its node list shows bandwidth headroom
and prioritizes critical and warning states. Select a row to inspect the node
and use the Node health button to return to the list. Route legends scroll horizontally in a fixed
footer row. Diagnostic fields and business identifiers expand in the inspector;
the default page has concise labels and no persistent instruction paragraphs.

ICMP measurements are available through Node and route details in the inspector.
Select **PMTU** in the Link quality matrix to see the IPv4 path MTU for each
directed Node link in bytes. A dash indicates a missing, expired or unknown
`mtu` value. This includes snapshots from earlier versions.
The map draws business routes without ICMP curves, measurement labels or a layer
toggle. Display warnings use RTT at least 200 ms, jitter at least 50 ms or loss at least 1%; loss
at least 10% or an unusable measured link is critical. These are display thresholds,
independent of route selection. Missing/expired measurements show unknown, and
details mark retained diagnostic values as last known. Neither per-route throughput
nor Agent access-link measurements are inferred.

Node stations show their name and capacity, with connection counts in the panel.
The initial map automatically
fits the available area without scrollbars, reserving room for Agents when only
idle Nodes are present. After zooming in, drag the map or use the directional
buttons to pan. Hovering or focusing a legend entry previews the route. The
mouse wheel scrolls the page. Default fitting caps enlargement at 125%.
All snapshot refreshes preserve the current view, including route and membership
changes. Fit explicitly reframes all current stations and routes, including new
endpoints outside the existing view. Flow data is only held in memory
and is not added to SQLite history.

Age includes query and page-assembly time and uses a monotonic clock. This topology is observational only and is
not used to route Relay traffic.

ICMP probing by Nodes and Agents requires `CAP_NET_RAW`. Their packaged services
retain it in both AmbientCapabilities and CapabilityBoundingSet, and installation
and provisioning check the effective capability. The Dashboard itself needs no raw
socket capability. Quality and route design is documented in
[RelayWeave 设计](../docs/RelayWeave设计.md#4-路由面链路测量与路径决策).

## 独立服务部署

看板可运行在任意一台部署了 Node 和 Agent 的服务器上。服务端 Agent 发布看板的本地 HTTP 端口，客户端 Agent 建立本地 forward：

```text
浏览器 http://127.0.0.1:15000/
  → 客户端 Agent（dashboard / tls）
  → RelayWeave Node
  → 服务端 Agent
  → Dashboard 127.0.0.1:5000
```

Dashboard 本身用独立的 mTLS 控制连接从配置的入口 Node 采集整个集群；这条采集连接和 Agent 转发网页的连接各自独立。多个浏览器共享同一个采集进程和 SQLite 历史库，客户端不需要运行 Python。客户端 Agent 必须配置下面的 `forwards`，仅安装 Agent 不会自动开放看板入口。

### 1. 安装看板服务

构建项目的 Debian 包：

```bash
scripts/build_deb.sh
sudo apt install ./build-package/packages/relayweave-dashboard_*_all.deb
```

也可在已经配置并构建的目录中只输出 Dashboard 包：

```bash
cpack --config build/CPackConfig.cmake -G DEB -D CPACK_COMPONENTS_ALL=dashboard
```

此包安装 `relayweave-dashboard.service`、专用系统用户 `relayweave-dashboard` 和 Python 代码，运行时使用系统的 `/usr/bin/python3` 和发行版提供的 Flask、cbor2、Waitress，不绑定构建机器上的 Python 版本；不安装或修改 Node/Agent 配置。首次安装不启用开机启动，也不启动服务。先完成配置和证书准备。升级或重复安装不启动或重启看板服务，也不改变原有开机启动设置。软件文件在安装时更新；需要加载新程序时执行 `sudo systemctl restart relayweave-dashboard`，或等待下次开机启动服务。

| 内容 | 路径 |
|---|---|
| 命令入口 | `/usr/bin/relayweave-dashboard` |
| 采集配置 | `/etc/relayweave/dashboard.json` |
| 看板独立证书目录 | `/etc/relayweave/dashboard-certs/` |
| 程序与模板 | `/usr/lib/relayweave/dashboard/` |
| 持久化历史库 | `/var/lib/relayweave-dashboard/history.sqlite3` |
| 部署工具 | `/usr/sbin/relayweave-provision-dashboard` |

安装 Deb 后编辑 `/etc/relayweave/dashboard.json`，参考 [dashboard.example.json](dashboard.example.json)。`server.host` / `port` 指向入口 Node；可以连接同机 `127.0.0.1:18443`，也可以连接集群内其他 Node。`certificate.server_name` 必须匹配 Node 服务端证书中的 DNS/IP SAN：连接回环地址而证书只包含公网地址时，填写证书中的实际公网地址或域名，不能保留示例 `203.0.113.10`。

采集连接和 TLS 握手超时均默认为 5 秒，示例省略对应字段。证书用于采集连接的 mTLS 认证，即使连接同机 Node 也需要保留。

Dashboard 采集进程使用独立的 `dashboard` 角色证书。离线签发的 `deploy/dashboard-monitor.zip` 含 `server-ca.pem`、`client.pem`、`client.key`。发布网页的 Agent 另用自己的 `producer` 或 `agent` 角色证书。

节点状态固定包含 `agents`，每个已验证的在线 Agent 控制连接提供 `id`、`peer`、`connected_at` 和 `expires_at`，时间为 Unix 秒。设备表按接入节点展示，30 天内提醒，7 天内突出显示。连接和到期时间独立校验，即使同秒或时钟偏差导致时间倒置，仍保留节点快照，按到期时间显示 `Expired`。列表排除 Dashboard 和已断开的节点，未入库，不推断多跳流量归属。

与其他 Deb 随附的部署工具一致，必须通过参数指定操作，不读取交互输入或请求确认。缺少操作参数时显示用法并退出，`--help` 查看参数。校验并安装证书，然后手动启动服务：

```bash
relayweave-provision-dashboard --install-certs ./dashboard-monitor.zip --dry-run
sudo relayweave-provision-dashboard --install-certs ./dashboard-monitor.zip
sudo systemctl enable --now relayweave-dashboard
curl http://127.0.0.1:5000/api/health
```

安装和更新使用同一条命令；更新后执行 `sudo systemctl restart relayweave-dashboard` 加载。证书操作不修改 JSON，也不启动、停止或重启服务。`--remove-certs` 备份并移除证书，`--cert-dir DEST` 可自定义目标目录，配置中的路径须同步调整。默认安装到独立的 `/etc/relayweave/dashboard-certs/`，目录为 `root:relayweave-dashboard`、`0750`，公钥证书为 `0644`，私钥为 `0640`。同机 Agent 仍使用自己的证书目录和权限。示例 JSON 中的 `dashboard-certs/` 相对于 `dashboard.json` 所在目录，原有绝对路径也可使用。

工具默认只检查文件清单、非空和目标路径，不依赖系统 `openssl`；客户端证书内容由签发端验证。显式添加 `--verify-certs` 可使用系统 `openssl` 检查有效期、用途和私钥匹配，与 Agent 一致。覆盖或移除前备份到 `/var/backups/relayweave/dashboard-<UTC时间>-<随机后缀>/`，失败时尝试恢复。源码中用 `bash scripts/provision_relayweave.sh dashboard ...` 调用相同流程；新参数需使用更新后的脚本或 Deb。`--dry-run` 不修改文件或服务，也不检查安装后的权限和采集连接。

旧的 `--cert-dir SOURCE --config FILE [--dry-run] [--start|--restart]` 完整部署接口仍可用，三文件输入即可；启用 `--verify-certs` 且输入目录额外带有 `client-ca.pem` 时，验证签发链但不安装该文件。此接口把配置原样安装到 `/etc/relayweave/dashboard.json`，权限为 `root:relayweave-dashboard`、`0640`，证书安装到上述默认目录；不会重写 JSON 中的路径。仅此完整部署接口支持 `--start` 启用并启动服务、`--restart` 重启已运行的服务。

#### 移除旧版安装的证书和程序

旧版与新版使用相同的默认路径，无需先卸载即可升级。需要卸载时，先停止服务。更新后的脚本可以直接移除旧版安装的证书，再卸载程序和包管理的配置：

```bash
sudo systemctl disable --now relayweave-dashboard
sudo bash scripts/provision_relayweave.sh dashboard --remove-certs
sudo apt purge relayweave-dashboard
```

只有旧版脚本且不准备更新时，第一步停止服务后，手动删除旧部署工具安装的三个文件，再卸载程序：

```bash
sudo rm -f -- /etc/relayweave/dashboard-certs/server-ca.pem \
  /etc/relayweave/dashboard-certs/client.pem \
  /etc/relayweave/dashboard-certs/client.key
sudo apt purge relayweave-dashboard
```

自定义过路径时按实际路径处理。`apt purge` 不删除手动部署的证书、历史库、部署备份或 systemd override。以下均为按需清理：不再需要历史数据时删除 `/var/lib/relayweave-dashboard/`；不再需要自定义服务设置时删除 `/etc/systemd/system/relayweave-dashboard.service.d/` 并执行 `sudo systemctl daemon-reload`；确认无须恢复后清理 `/var/backups/relayweave/dashboard-*` 中的配置和私钥备份。旧工具不会安装 `client-ca.pem`，手动放入过的文件及原始输入目录需自行处理。Agent 中用于发布/消费看板的 `services` / `forwards` 项也需手动移除并重启对应 Agent。

服务始终使用单进程 Waitress，HTTP 监听地址固定为 `127.0.0.1`，默认端口 `5000`。不需要开放服务器的公网 5000 端口。`/api/health` 的 HTTP 200 表示 HTTP 服务可用，JSON 的 `ok` 才表示集群采集正常；入口 Node 暂时离线时，页面继续可用，采集客户端会自动重连。

### 2. 服务端 Agent 发布看板

将下面一项加入服务器现有 `/etc/relayweave/agent.json` 的 `services` 数组，保留已有服务、证书和其他配置：

```json
{"name": "dashboard", "target_host": "127.0.0.1", "target_port": 5000, "protocol": "tls"}
```

然后重启服务端 Agent：

```bash
sudo systemctl restart relayweave-agent
```

Dashboard、Agent 和 Node 分别由自己的 systemd unit 管理，不绑定彼此的启停。发布端 Agent 必须与 Dashboard 位于同一主机，才能连接上述回环地址。集群中使用唯一的看板服务名；已有同名服务时改名并同步修改客户端 forward。

### 3. 客户端 Agent 建立浏览器入口

将下面一项加入客户端 Agent 的 `forwards` 数组，将 `web-publisher` 替换为发布端设备 ID 后重启。建议只授予管理设备访问权限。

```json
{"service": "dashboard", "listen_address": "127.0.0.1", "listen_port": 15000, "protocol": "tls", "peer_id": "web-publisher"}
```

客户端可连接同一集群内其他 Node，沿用现有集群服务发现。浏览器访问 **http://127.0.0.1:15000/**，不需要修改浏览器的 HTTP/SOCKS 代理设置。这里的 `tls` 加密的是两端 Agent 之间的完整业务通道，经过的 Node 透明转发密文；本地浏览器和服务端回环连接仍是 HTTP/TCP。

### 4. 运维与历史迁移

```bash
systemctl status relayweave-dashboard
journalctl -u relayweave-dashboard -f
sudo systemctl restart relayweave-dashboard
```

与 Node、Agent 一致，配置文件路径必须作为命令行参数传入。CMake 负责将示例安装为 `/etc/relayweave/dashboard.json`，systemd 显式传入配置和持久化历史库路径，不由程序猜测安装环境：

```bash
relayweave-dashboard /etc/relayweave/dashboard.json --database /var/lib/relayweave-dashboard/history.sqlite3
```

服务接收 SIGTERM 后停止 HTTP 服务，等待已接纳的 Flask 页面/API 处理结束，再结束采集和位置查询线程并关闭 SQLite。页面/API 均一次性生成响应，不使用流式数据库响应；重启时底层 HTTP 连接可能关闭，浏览器后续请求会重新连接。数据库位于 systemd `StateDirectory`，当前结构版本的数据库会在重启后保留，卸载软件包也不主动删除该目录。修改监听端口、采样间隔或历史容量时使用 `sudo systemctl edit relayweave-dashboard` 覆盖 `ExecStart`，再重启；端口变化时同步修改发布端 Agent 的目标端口。

本次从旧结构升级时，先停止旧看板，直接删除 `/var/lib/relayweave-dashboard/history.sqlite3` 及同名 `-wal` / `-shm` 文件，再部署并启动新版；使用自定义 `--database` 时按实际路径删除。程序按新结构初始化缺失的表，不包含旧库识别、兼容迁移或自动重建逻辑。之后正常保存新采样，重启保留新历史。

### 从源码运行

使用系统提供的 `python3` 创建虚拟环境并安装依赖，无需指定某个固定的 Python 小版本：

```bash
python3 -m venv /tmp/relayweave-dashboard-venv
/tmp/relayweave-dashboard-venv/bin/pip install -r dashboard/requirements.txt
/tmp/relayweave-dashboard-venv/bin/python dashboard/dashboard.py /path/to/dashboard.json \
  --database /path/to/state/history.sqlite3
```

采集配置使用 `server`、`certificate`、`channel`，其中 `certificate` 必须指向本 Dashboard 的独立证书和私钥。未传入 `--database` 时，数据库默认位于程序目录下的 `dashboard.sqlite3`；systemd 服务通过该参数使用上述固定状态目录。`--http-port` 默认 5000，`--poll-interval` 默认 2 秒，`--max-db-bytes` 默认 50 MiB。HTTP 地址固定为 `127.0.0.1`，不再支持 `--bind` 和 `--debug`；已有自定义启动命令应删除这两个参数。

### Python 版本与依赖

Dashboard 打包时仅复制 Python 源码，不探测或绑定构建机的 Python 解释器，也不要求部署端与构建机的 Python 版本一致。Debian 安装使用系统 `python3` 和发行版配套的依赖；源码运行使用所选虚拟环境中的解释器。

“不绑定固定版本”不代表兼容所有 Python 版本：解释器仍须满足程序和第三方依赖的要求。当前 Debian 包声明的最低版本为 Python 3.10，这是最低安装条件，并非指定必须使用 Python 3.10；源码安装时，pip 会在 `requirements.txt` 的范围内选择兼容版本。

### 验证

在已安装 `requirements.txt` 依赖的 Python 环境中：

```bash
python -m unittest discover -s dashboard -p 'test_*.py'
```

日常 Dashboard 修改只运行这些本地测试，不需要编译 Node/Agent 或执行仓库全量验证。
测试覆盖 API、采集状态、车站余量与路线连接数、历史范围/保留、位置缓存及 Python 侧协议解析。
Dashboard 测试不启动 Node/Agent 或 HTTP 服务子进程；采集器停止检查只使用本地 socket。

仅在修改跨组件转发或服务部署时，额外运行仓库中的冒烟脚本：

```bash
python test/tools/dashboard_service_smoke.py --build-dir build --two-nodes
```

冒烟脚本启动真实 Node、发布端 Agent、消费端 Agent 和 Dashboard，验证 TCP/TLS 转发的页面、快照接口、SIGTERM 与重启后的历史保留；配置、端口和数据库均位于临时目录。`--two-nodes` 通过 Slave 入口采集 Master 汇总，并验证入口停止与恢复；具备 CAP_NET_RAW 时还验证两条有向质量链路和 Agent 推荐路径日志，否则明确记录 ICMP 验证跳过。

## Dashboard design

The Node selector inside the queue chart chooses its history.
The registered-services table combines services from all discovered nodes.
The summary shows online nodes, active flows, services, usable directed links and the sum of RX and TX
service rates on online nodes. An incomplete flow round or missing node
reports mark the corresponding totals with ≥. Map filters only affect the
map and its inspector. The header lets you pause automatic polling while
you inspect a snapshot. Changing a map filter or history range requests data.
Switching a chart's node or service reuses the current history unless it resets
a zoomed window. Link counts distinguish unknown probes from unusable links.

The bandwidth selector defaults to an estimate for currently online Nodes.
The estimate averages each service's available samples in aligned time buckets
and sums the averages, leaving gaps for missing contributing Nodes. The RX/TX
sparklines follow this aggregate for the selected window. The numeric totals
always use the latest reports. Select any individual service for its stored history.
Queue delay and bandwidth charts appear below the map. They
share a row on wide screens and stack on narrow screens. The legends show
the latest sample and peak in each window, plus the sample average for bandwidth.
Search by node, service, protocol or accessor. Use the column headers or the
sort menu to order by node, RX/TX rate or byte count in either direction. Offline rows show last reported values.
Both chart cards use the same header, compact selector toolbar and plotting
dimensions. Services paginate in groups of at most ten, retaining the page across
refreshes and clamping it when records disappear. The table has no internal
scrollbars; on narrow screens each service uses a responsive field layout.
Neutral surfaces, subtle borders and consistent spacing carry across the map,
charts and table; light and dark themes share the same structure.
Queue history is sampled from the Master's immutable
topology snapshots rather than duplicated `server.cluster` fields.
The backend returns every topology member with its queue history even before a
service report arrives. Uptime is unknown and the service list is empty until
that report is received; the frontend uses this complete Node view directly.

The dashboard supports light, dark and automatic themes. Charts use smooth
curves bounded by adjacent sample values. The crosshair and tooltip show the
nearest recorded sample. Blue identifies RX and slate identifies TX across
the bandwidth chart, traffic ranking and service table. In the ranking,
diagonal stripes also distinguish TX.

Topology Node 地址宣告使用 `network_ports` 数组，Dashboard 校验报文结构并显示 `default` 地址，地址有效性由 Node 校验。升级时须同步升级 Node/Agent；不接受旧单地址宣告。
