# Proxy Cluster Dashboard

A Python control-channel client + web dashboard for the C++ TLS proxy cluster
(`node/src/relay_node.cpp`). It establishes the same mutual-TLS control
channel the C++ `RelayAgent` uses, identifies its entry node with
`server.identify`, periodically requests `server.cluster` and
`topology.query`, and renders the reports returned by the cluster in a
browser dashboard. When connected to the local Master with the configured
Dashboard certificate, it can also query and update device revocations
over the existing monitoring connection. Management replies are matched by
request ID. Disconnects fail pending requests without replaying writes.

## Files

| File | Purpose |
|------|---------|
| `proxy_protocol.py` | Wire protocol: 4-byte big-endian length header + CBOR payload (`cbor2`). Mirrors `protocol/inc/message.h` (max frame payload 64 KiB, max logical message 16 MiB, max command length 32). |
| `proxy_client.py`   | One background-thread mTLS client: handshake, heartbeat, periodic service-status and topology queries, history capture, and auto-reconnect. |
| `flow_map.py` | In-memory collection rounds, Ready business pairing, route grouping, deterministic metro layout and SVG generation. |
| `history_store.py`  | SQLite persistence and time-range/downsampled chart queries. |
| `ip_location.py`    | Background public-IP geolocation, UNECE UN/LOCODE matching, and persistent caches. |
| `dashboard.py`      | Single-process Waitress/Flask service: serves the page, `/api/snapshot` and `/api/revocations`. |
| `templates/dashboard.html` | Page markup and initial theme selection. Flask includes the stylesheet and scripts in the same response. |
| `templates/dashboard.css`, `templates/dashboard.js` | Page styles, polling, charts and interactive views. |
| `templates/flow_lanes.js` | Parallel route geometry shared by the browser and lane tests. |

Browser responses negotiate gzip through the standard `Accept-Encoding`
header.  The first `/api/snapshot` request returns the selected history
window and a `history_cursor`. Later requests send that cursor as `history_after`.
The cursor keeps the last three open collection rounds in scope so late replies
can complete a round. The browser merges repeated samples by timestamp.
Changing either chart range or mouse selection resets the cursor and requests
the full window.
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
Raw sampling frequency and timestamp precision are unchanged.
See [operations](#4-运维与历史迁移) for checking SQLite compatibility and disabling public IP lookups.

## Protocol summary (from the C++ source)

- **Transport**: TCP → mutual TLS. The server runs
  `verify_peer | verify_fail_if_no_peer_cert`, so the client **must** present a
  `dashboard` role certificate signed by the server's `client-ca.pem`. The client verifies the
  server against `server-ca.pem`. The Dashboard passes `certificate.server_name`
  to Python TLS for identity verification, falling back to `server.host` when
  the setting is empty or omitted. The C++ Agent always verifies `server.host`.
- See [WireMessage framing and fragmentation](../docs/RelayWeave设计.md#351-wiremessage-帧结构与分片机制) for the CBOR wire format. The Dashboard replies to Node heartbeats with `pong`.
- The Dashboard reconnects after three times the longer of the poll interval
  and handshake timeout (15s by default) without a valid message or accepted
  fragment. Partial frames and discarded fragments do not reset this timer.
  A single control thread owns the TLS socket. HTTP workers queue requests
  and wake that thread. It logs disconnects and skips malformed status and
  topology reports without interrupting pending management requests.
- `/api/health` returns `ok: true` only while connected and after the entry
  node and all other known nodes have reported in the last three polling
  rounds of the current session. It counts nodes in memory without querying
  SQLite or building chart data.
- **Commands used here**:
  - `server.identify {}` → `server.identified {node_id, network_ports, dashboard_admin}` is required before
    polling or management. For a Dashboard, `dashboard_admin` controls which
    actions the UI offers. The Node enforces authorization for each request.
    The Dashboard role receives no revocation broadcasts.
    Consumer, Producer and Agent roles receive the initial policy and all updates automatically.
  - `revocation.query {request_id}` and `revocation.update {request_id, version, action, value, device_id?}`
    return `revocation.result {request_id, policy?, error?, error_code?}` over the monitoring connection.
    Only `revoke` accepts `device_id`. The Master saves the ID with the fingerprint
    in the optional `policy.revoked_devices` map and removes it on `unrevoke`.
    Management replies may span multiple frames. Node and Agent snapshots omit
    the map and still enforce revocation by fingerprint alone.
    A permission denial omits the policy and leaves monitoring active. The HTTP API
    uses decimal strings for versions so browsers preserve 64-bit values.
  - `server.cluster {request_id, journal_after?}` → one complete `server.status.reported` message per node with
    `{request_id, node_id, uptime_ms, revocation_version, agents:[...], services:[...], relays:[...], journal?}`. `proxy_protocol.MessageReceiver`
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

Upgrade the Node, Agent and Dashboard together as described in the [upgrade guide](../docs/RelayWeave打包与安装.md#61-协议与配置迁移边界).

## Topology collection and page content

The Cluster Master publishes the current member list. Every Node probes the
other advertised IPv4 endpoints once per second, maintains RTT, jitter, and
loss EMA locally, and reports link summaries, estimated IPv4 path MTU,
available bandwidth fraction and control, TCP and UDP queue delays every
five seconds. Membership and report changes invalidate the snapshot.
The Master builds the next version on demand when a query arrives.

Overview shows cluster status, current alerts, the flow map and history charts.
Topology expands the map. Analytics groups the charts and the five largest traffic contributors.
Both views show **Link quality**. Each point represents one direction of a link.
The nonlinear loss axis gives low loss rates extra space. Nearby points may shift
within their threshold region to keep them selectable. Hover or focus for exact
measurements. Dashed lines mark
200 ms, 1% and 10%. Circles, diamonds and squares indicate healthy, warning and critical
links. A blue ring marks an active route. **Issues** hides healthy links without rescaling
the plot. Stale or incomplete measurements remain available below it in both modes.

The comparison shows both directions and highlights the reverse link when visible.
Press Escape to dismiss the comparison. Select a point or a link below the plot to inspect
both directions in Topology.

Services shows the five busiest groups above the registrations. Filter registrations
by client activity or offline status. Events provides the searchable journal.
Agents (`/#agents`) lists online connections in pages of 12. Search by device,
certificate role, node or peer, filter by expiry, and open a row’s details to inspect the fingerprint.
Authorized Dashboards also provide device and certificate controls on this page.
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
Agent control, cluster control and NodeLink TCP report new bans as `blacklist.ban` (warning), with the
listener name, source IP, failure count and ban duration in one-minute rounds.
Control listeners count explicit TLS certificate or protocol errors. Disconnects
and handshake timeouts do not count on these listeners. All three listeners ban a source
for 30 rounds after five failures in one round. Retries never extend a ban.
Agent TCP data has no IP blacklist.
When a listener cannot track a new IP because its blacklist is full, it reports
`blacklist.full` (error) once per round with the listener name and capacity.
NodeLink TCP posts blacklist events directly to the journal's
control executor. These events do not consume Link or Flow notification slots.
Each registration batch with failures produces one `service.rejected` event for the
first rejection encountered. The Agent receives every failure in `service.result`.
Local topology reports sample bandwidth, queue and ICMP health every five seconds.
These metrics generate events when severity changes, including recovery.
Control, TCP and UDP queues emit a `queue.delay` error only above 300 ms.
Mean ICMP RTT triggers a `link.degraded` warning only above 300 ms. Jitter,
packet loss and link availability can trigger events independently of RTT.
The dashboard's display thresholds are separate from these journal thresholds.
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
     "level": "error", "code": "queue.delay", "detail": "TCP queue 310000 µs"}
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

Run `node test/tools/dashboard_bandwidth_test.cjs` to check round alignment, gaps and live updates.
Run `node test/tools/dashboard_links_test.cjs` to check link filtering, scales and marker placement.
Run `node test/tools/dashboard_policy_test.cjs` to check read-only controls, pending requests and error messages.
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

Routes for the same service share a stable color across protocols and filters.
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
and use the Node health button to return to the list. The single-row legend totals
visible flows by service. Open **+N more** or **Services** on smaller screens.
Hover or focus a service to preview its routes. Open it to compare endpoint pairs,
paths and flow counts. Hover a lane or focus a route in the legend or inspector
to highlight its full path. Mixed protocols are shown per row.
Select a route to inspect it, or select it again to clear the selection.
Escape or a click outside closes the list. Diagnostic fields and business identifiers expand in the inspector;
the default page has concise labels and no persistent instruction paragraphs.

ICMP measurements are available through Node and route details in the inspector,
as well as the Link quality comparison (including IPv4 path MTU
`mtu` in bytes). A dash indicates a missing, expired or unknown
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
buttons to pan. Hovering or focusing a route in the list previews its path. The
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

只读看板可连接集群任一 Node。启用吊销管理时，将看板和发布端 Agent 部署在 Master 主机上。服务端 Agent 发布看板的本地 HTTP 端口，客户端 Agent 建立本地 forward：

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

安装 Deb 后编辑 `/etc/relayweave/dashboard.json`，参考 [dashboard.example.json](../examples/dashboard.example.json)。示例中的 Dashboard 和发布端 Agent 都通过 `127.0.0.1:18443` 连接同机 Master。签发 Master 证书时，在原有地址列表中加入 `127.0.0.1`，安装 Node 证书时用 `--verify-host 127.0.0.1` 核验。详见[证书制作与部署](../docs/证书制作与部署.md)。

采集连接和 TLS 握手超时均默认为 5 秒。即使连接同机 Node 也需要双向 TLS 认证。只读看板可将 `server.host` 和 `server.port` 改为其他入口 Node 的地址和端口。

Dashboard 采集进程使用独立的 `dashboard` 角色证书。离线签发的 `deploy/dashboard-monitor.zip` 含 `server-ca.pem`、`client.pem`、`client.key`。发布网页的 Agent 另用自己的 `producer` 或 `agent` 角色证书。

设备表显示[在线 Agent 证书身份](../docs/RelayWeave设计.md#612-控制身份)。到期前 30 天提醒，7 天内突出显示。设备列表不写入历史库。

与其他 Deb 随附的部署工具一致，必须通过参数指定操作，不读取交互输入或请求确认。缺少操作参数时显示用法并退出，`--help` 查看参数。校验并安装证书，然后手动启动服务：

```bash
relayweave-provision-dashboard --install-certs ./dashboard-monitor.zip --dry-run
sudo relayweave-provision-dashboard --install-certs ./dashboard-monitor.zip
sudo systemctl enable --now relayweave-dashboard
curl http://127.0.0.1:5000/api/health
```

安装和更新使用同一条命令；更新后执行 `sudo systemctl restart relayweave-dashboard` 加载。单独使用 `--install-certs ZIP` 不修改 JSON 或服务状态。搭配 `--restart` 时按已安装配置预检，换证后只重启正在运行的服务。`--remove-certs` 备份并移除证书，`--cert-dir DEST` 可自定义目标目录，配置中的路径须同步调整。默认安装到独立的 `/etc/relayweave/dashboard-certs/`，目录为 `root:relayweave-dashboard`、`0750`，公钥证书为 `0644`，私钥为 `0640`。同机 Agent 仍使用自己的证书目录和权限。示例 JSON 中的 `dashboard-certs/` 相对于 `dashboard.json` 所在目录，原有绝对路径也可使用。

[组合部署、备份与回滚](../docs/RelayWeave打包与安装.md#一次部署配置证书和清单)也适用于看板。同时部署证书和配置时，使用 `sudo relayweave-provision-dashboard --install-certs ./dashboard-monitor.zip --config ./dashboard.json`。若目标目录已有 `client-ca.pem`，组件预检会用它验证签发链。Dashboard 证书包不包含该文件，也不会替换它。

服务使用单进程 Waitress，HTTP 固定监听 `127.0.0.1`，默认端口 `5000`。无需开放公网端口。`/api/health` 返回 HTTP 200 表示 HTTP 服务可用。健康检查只读取内存中的连接状态、节点成员和报告轮次，不查询 SQLite 历史数据。只有控制连接在线，且入口节点和其他已知节点都在当前连接最近三轮内返回过有效状态报告时，JSON 的 `ok` 才为真。重连后需要重新收到报告。

采集和吊销管理共用控制连接。空闲期限为轮询间隔与握手超时两者较大值的 3 倍，默认 15 秒。收到有效消息或通过校验的完整分片会重新计时。未收齐的帧和被丢弃的分片不会延长期限。超时或读取失败时，看板记录原因并自动重连。已解码但内容无效的状态或拓扑报告会被单独丢弃并记录日志。连接中断后不会自动重发写入，操作结果不明时请先刷新清单。

#### 移除 Dashboard 证书和程序

先停止服务，备份并移除证书，再卸载程序和包管理的配置。

```bash
sudo systemctl disable --now relayweave-dashboard
sudo relayweave-provision-dashboard --remove-certs
sudo apt purge relayweave-dashboard
```

自定义证书目录时，给 `--remove-certs` 加上 `--cert-dir` 和实际路径。历史库 `/var/lib/relayweave-dashboard/`、部署备份 `/var/backups/relayweave/dashboard-*` 和自定义 systemd override 会保留。移除两端 Agent 对应的 `services` 和 `forwards` 项后重启 Agent。

### 2. 服务端 Agent 发布看板

将[专用发布端配置](../examples/agent.dashboard.example.json)作为 Master 主机的 `/etc/relayweave/agent.json` 模板。填写本机发布端证书路径和获准访问的设备 ID。Agent 始终校验 `server.host`，`certificate.server_name` 只控制 SNI，无法替代证书中的回环地址。使用独立的 `producer` 证书，只在 `services` 中发布以下 TLS 服务。

```json
{"name": "dashboard", "target_host": "127.0.0.1", "target_port": 5000,
 "protocol": "tls", "allowed_peer_ids": ["admin-laptop"]}
```

把 `admin-laptop` 换成访问设备证书中的 ID。发布端在连接本地 HTTP 端口前核验对端的业务 TLS 证书。

| 字段 | 配置位置 | 决定什么 |
|---|---|---|
| `services[].allowed_peer_ids` | 发布端 Agent 的某个 TLS 或 DTLS 服务 | 省略时仅允许完整 `agent`，空数组拒绝所有设备，指定后仅允许列出的 `consumer` 或 `agent` 设备。 |
| `forwards[].peer_id` | 客户端 Agent | 验证连接到预期的发布端设备。 |
| `control.dashboard_admin_id` | Master | 哪个本机 Dashboard 后台证书能管理清单。 |

**能打开管理看板的人都有管理权限。** 看板没有独立登录。请显式配置看板服务白名单，Node 无需重复配置。示例只允许 `admin-laptop`，其他完整 Agent 也不能使用该服务。

白名单只检查通过该服务建立的连接。看板主机不运行通用 Proxy，以免代理直接访问本机 HTTP 端口。服务端 `127.0.0.1:5000` 和客户端 `127.0.0.1:15000` 仅供可信本机用户使用，移除通往这两个端口的其他代理和转发。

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

#### 启用集中吊销

先确认白名单已生效，再在 Master 现有的 `control` 对象中加入 `"dashboard_admin_id": "monitor"` 并重启。这里的 `monitor` 是 Dashboard 后台证书的设备 ID，与访问网页的 `admin-laptop` 各自独立。省略该字段时管理命令不可用。Dashboard 的 `server.host` 设为 `127.0.0.1`，省略 `certificate.server_name`，Master 证书的 IP SAN 要包含 `127.0.0.1`。只有 Master 接受来自本机、角色和 ID 均匹配的管理请求。

管理请求与监控复用一条 mTLS 连接。控制线程独占 TLS 套接字，HTTP 线程将请求排队并唤醒控制线程。已经连接的看板在控制连接满额时仍可操作。管理请求共用一个 `channel.handshake_timeout_ms` 时限（默认 5 秒），覆盖排队、写入和等待回复。尚未发送就已超时的请求会被丢弃。断线时取消待处理请求，重连后不重发写入。操作结果不明时先刷新清单。

只读看板隐藏管理按钮，监控继续运行。管理接口返回 JSON 错误说明。HTTP 400 表示输入无效，403 表示禁止访问，409 表示版本或策略冲突，502 表示收到无效清单，503 表示控制连接不可用或 Master 保存失败。保存失败时 Master 保留原清单。

打开 **Agents → Access Restrictions → Add restriction**，选择设备 ID 或指纹，点击 **Review** 并确认。在线设备也可从右侧 **⋯** 操作。离线证书请按签发台账填写设备 ID。展开 **Versions** 查看各节点清单版本，提交超时或冲突时先用 **Refresh** 核对最新结果。清单上限、规则范围及应急恢复见[吊销说明](../docs/证书制作与部署.md#4-通过-dashboard-管理吊销)。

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

Dashboard 启动时检查 SQLite 历史库。新库写入 `PRAGMA user_version=1`。未标记版本的已有库通过表结构检查后补记版本。不兼容时返回 78 并显示实际路径，不自动迁移或删除历史。请停止服务，备份数据库及同名的 `-wal`、`-shm` 文件。可用匹配版本查看旧库，或将 `--database` 指向新文件重新采样。`--check-config` 不打开历史库。

默认开启公网 IP 地理查询，向 ipapi.co 发送公网地址，并从 opensource.unicc.org 下载国家位置数据。需要禁止此类外部请求时，给命令行加 `--disable-ip-lookup`。systemd 可用 `systemctl edit relayweave-dashboard` 添加以下覆盖并重启。关闭后位置线程不会启动，正常的 Node 监控连接仍会建立。

```ini
[Service]
ExecStart=
ExecStart=/usr/bin/relayweave-dashboard /etc/relayweave/dashboard.json --database /var/lib/relayweave-dashboard/history.sqlite3 --disable-ip-lookup
```

### 界面与排障

| 英文控件或状态 | 中文含义和处理 |
|---|---|
| Online Agents / Certificate role | 在线设备及证书角色。与拓扑的业务角色 roles 分开，升级时同步更新 Node 和 Dashboard |
| Expiring in 30 days / Expired | 即将到期 / 已过期。核对系统时钟、签发台账，安排续签 |
| Read-only / Disconnected | 只读 / 连接断开。核对 Master、本机地址、dashboard_admin_id 与证书 ID；断线时检查 SAN、CA 和入口 |
| Access Restrictions / Add restriction | 访问限制 / 新增限制。设备 ID 禁用该设备所有证书，指纹只吊销单张证书 |
| Review / Refresh / Versions | 复核 / 刷新 / 查看节点清单版本。提交超时应先刷新，核对同步结果 |
| Restore certificate / Unknown device | 恢复证书 / 未知设备。先用离线台账核对指纹归属 |

可粘贴 64 位大小写十六进制、32 个冒号分隔字节，或带 `SHA256=`、`sha256 Fingerprint=` 前缀的上述格式。确认框显示 64 位小写指纹。控制面与持久化只接受规范值。

### 从源码运行

使用系统提供的 `python3` 创建虚拟环境并安装依赖，无需指定某个固定的 Python 小版本：

```bash
python3 -m venv /tmp/relayweave-dashboard-venv
/tmp/relayweave-dashboard-venv/bin/pip install -r dashboard/requirements.txt
/tmp/relayweave-dashboard-venv/bin/python dashboard/dashboard.py /path/to/dashboard.json \
  --database /path/to/state/history.sqlite3
```

采集配置使用 `server`、`certificate`、`channel`。可沿用 Agent 的配置格式，忽略发布和转发等专用字段。`certificate` 必须指向本 Dashboard 的独立证书和私钥。未传入 `--database` 时，数据库默认位于程序目录下的 `dashboard.sqlite3`；systemd 服务通过该参数使用上述固定状态目录。`--http-port` 默认 5000，`--poll-interval` 默认 2 秒，`--max-db-bytes` 默认 50 MiB。HTTP 地址固定为 `127.0.0.1`，不再支持 `--bind` 和 `--debug`；已有自定义启动命令应删除这两个参数。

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
python test/tools/dashboard_service_smoke.py --build-dir build
python test/tools/dashboard_service_smoke.py --build-dir build --two-nodes
```

两种测试均加载 Dashboard 和发布端 Agent 的回环配置示例，发布端使用独立 `producer` 证书。单节点测试使用受限 Consumer，验证满载时的查询、更新和版本冲突。两种测试均启动真实 Node、Agent 和 Dashboard，验证满额清单同步、超限拒绝、页面、快照接口和重启后历史保留。`--two-nodes` 在 Master 上运行管理看板，另由只读看板连接 Slave，验证 TCP / TLS 转发、Slave 拒绝管理请求、下游清单同步及入口恢复。具备 CAP_NET_RAW 时还验证两条有向质量链路和 Agent 推荐路径日志，否则明确记录 ICMP 验证跳过。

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
With the default 2-second collection interval, 1m and 1h sum service rates
once per collection round. All Nodes share the request timestamp. Report age
still uses the actual arrival time. For earlier history, replies within 75% of
one interval from the first reply are grouped at most once per Node.
Incomplete rounds leave gaps, as do intervals longer than 1.5 times the
poll interval. Longer or downsampled windows sum per-service bucket averages.
The RX/TX sparklines follow this aggregate for the selected window.
The numeric totals always use the latest reports. Select any individual service for its stored history.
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
