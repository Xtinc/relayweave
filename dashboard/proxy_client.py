"""TLS control-channel client for the proxy server.

Establishes the same channel the C++ RelayAgent uses (agent/src/relay_agent.cpp):
TCP -> mutual-TLS handshake -> length-prefixed CBOR control messages, with
server-driven `ping`/client `pong` heartbeat. Periodically requests service
status from every cluster node and the Master's topology snapshot, while
retaining persistent queue and traffic history for the dashboard.

Runs on a background thread so the Flask dashboard can be served from the
main thread. Auto-reconnects with exponential backoff, mirroring RelayAgent.
"""

from __future__ import annotations

import logging
import selectors
import socket
import ssl
import threading
import time
import uuid
from concurrent.futures import Future
from dataclasses import dataclass, field, replace

from history_store import HistoryStore
from flow_map import RELAY_PROTOCOLS, FlowCollection, validate_relays
from proxy_protocol import (
    CtrlMessage,
    HEADER_LENGTH,
    QUEUE_DELAY_UNSET,
    MessageReceiver,
    frame_length,
    pack_frame,
    valid_device_id,
    valid_fingerprint,
)


class DeviceMismatch(ValueError):
    """A submitted certificate label conflicts with the Node's authenticated report."""


def _default_network_address(params: dict) -> str:
    """Check the display metadata shape and select default; Node owns address validation."""
    ports = params.get("network_ports")
    if not isinstance(ports, list) or not 1 <= len(ports) <= 4:
        raise ValueError("network_ports must contain 1 to 4 entries")
    labels: set[str] = set()
    default = None
    for entry in ports:
        if not isinstance(entry, dict):
            raise ValueError("Invalid network_ports entry")
        label, address = entry.get("label"), entry.get("address")
        if not isinstance(label, str) or not label or label in labels:
            raise ValueError("network_ports labels must be nonempty and unique")
        if not isinstance(address, str) or not address:
            raise ValueError("Invalid network_ports address")
        labels.add(label)
        if label == "default":
            default = address
    if default is None:
        raise ValueError("network_ports requires a default label")
    return default


@dataclass
class QueueSample:
    """One queue-delay measurement from a topology snapshot."""

    timestamp: float
    control_queue_delay_us: int
    transfer_tcp_queue_delay_us: int
    transfer_udp_queue_delay_us: int


@dataclass
class ServiceTraffic:
    """Latest per-service traffic snapshot from server.status.reported.

    Mirrors RegistryMgr::traffic_report() in node/src/registry_mgr.cpp:
    rx_bytes / tx_bytes are cumulative bytes since registration (uint64,
    saturating); rx_bytes_per_second / tx_bytes_per_second are an EMA in
    bytes/second sampled once per second on the server.
    """

    service: str
    protocol: str
    rx_bytes: int
    tx_bytes: int
    rx_bytes_per_second: int
    tx_bytes_per_second: int
    accessors: dict[str, int]


@dataclass
class _TrafficPoint:
    """A single service's traffic at one timestamp (a traffic-history entry)."""

    timestamp: float
    rx_bytes_per_second: int
    tx_bytes_per_second: int


@dataclass(frozen=True)
class TopologyNode:
    node_id: str
    address: str
    report_age_ms: int | None
    control_queue_delay_us: int | None
    transfer_tcp_queue_delay_us: int | None
    transfer_udp_queue_delay_us: int | None
    available: float | None = None


@dataclass(frozen=True)
class RttMetrics:
    mean_ms: float
    jitter_ms: float


@dataclass(frozen=True)
class TopologyLink:
    source: str
    destination: str
    rtt: RttMetrics | None
    loss_rate: float
    transmitted: int
    received: int
    completed: int
    age_ms: int | None
    quality_cost: float | None
    confidence: float
    usable: bool
    mtu: int | None = None


@dataclass(frozen=True)
class TopologySnapshot:
    epoch: int
    version: int
    last_request_id: int
    created_at: float  # Conservative monotonic origin, including request and assembly time.
    received_at: float  # Wall clock for persistent history and HTTP delta cursors.
    nodes: tuple[TopologyNode, ...]
    links: tuple[TopologyLink, ...]


@dataclass
class NodeSnapshot:
    """Latest report and history for one cluster node."""

    node_id: str
    uptime_ms: int | None = None
    agents: tuple[dict, ...] = ()
    revocation_version: int | None = None
    service_traffic: dict[str, ServiceTraffic] = field(default_factory=dict)
    service_traffic_updated: float = 0.0
    last_round: int = 0
    journal_cursor: tuple[int, int] | None = None
    journal_dropped: int = 0
    connected: bool = False
    last_error: str = ""
    queue_history: list[QueueSample] = field(default_factory=list)
    traffic_history: dict[str, list[_TrafficPoint]] = field(default_factory=dict)


@dataclass
class Snapshot:
    """Latest cluster view observed through one control connection."""

    entry_node_id: str = ""
    dashboard_admin: bool = False
    connected: bool = False
    connecting: bool = False
    last_error: str = ""
    peer: str = ""
    nodes: dict[str, NodeSnapshot] = field(default_factory=dict)
    topology: TopologySnapshot | None = None
    flow_map: dict = field(default_factory=lambda: FlowCollection().snapshot(False))
    journal: tuple[dict, ...] = ()
    journal_version: str = ""
    oldest_open_round: float | None = None


@dataclass(frozen=True)
class _CollectionRound:
    number: int
    requested_at: float  # Monotonic clock for topology age.
    sample_time: float   # Wall clock shared by all traffic reports in this round.


def control_context(ca_file: str, cert_file: str, key_file: str) -> ssl.SSLContext:
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.load_verify_locations(ca_file)
    ctx.load_cert_chain(certfile=cert_file, keyfile=key_file, password=lambda: b"")
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx


class ProxyControlClient:
    """Thread-safe client that talks to the proxy control channel."""

    def __init__(
        self,
        host: str,
        port: int,
        ca_file: str,
        cert_file: str,
        key_file: str,
        history_store: HistoryStore,
        server_name: str | None = None,
        poll_interval: float = 2.0,
        connect_timeout: float = 5.0,
        handshake_timeout: float = 5.0,
        initial_context: ssl.SSLContext | None = None,
    ):
        self.host = host
        self.port = port
        self._initial_context = initial_context
        self.ca_file = ca_file
        self.cert_file = cert_file
        self.key_file = key_file
        # An empty server_name falls back to the connection host. For an IP
        # address, Python verifies the IP SAN without sending a DNS SNI name.
        self.server_name = server_name or host
        self.poll_interval = poll_interval
        self.connect_timeout = connect_timeout
        self.handshake_timeout = handshake_timeout

        self._lock = threading.Lock()
        self._snapshot = Snapshot()
        self._nodes: dict[str, NodeSnapshot] = {}
        self._history_store = history_store
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._wakeup: socket.socket | None = None
        self._outgoing: dict[int, tuple[float, bytes]] = {}
        self._next_request_id = 1
        self._revocation_requests: dict[int, Future] = {}
        self._round_number = 0
        self._rounds: dict[int, _CollectionRound] = {}
        self._discarded_topology: set[int] = set()
        self._flows = FlowCollection()
        self._receiver = MessageReceiver()
        self._member_ids: set[str] | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="proxy-control", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        with self._lock:
            self._wake()
        if self._thread:
            self._thread.join()

    def _node_connected(self, report: NodeSnapshot | None) -> bool:
        return self._snapshot.connected and report is not None and self._round_number - report.last_round < 3

    def health(self) -> dict:
        """Use only current membership and report ages, without loading chart history."""
        with self._lock:
            members = self._member_ids if self._member_ids is not None else self._nodes
            connected = sum(self._node_connected(self._nodes.get(key)) for key in members)
            return {
                "ok": self._snapshot.entry_node_id in members and connected == len(members),
                "connected_nodes": connected,
                "total_nodes": len(members),
            }

    def deployment_view(self):
        """Copy just the live control evidence. Never query chart history here."""
        with self._lock:
            snap = self._snapshot
            master = self._nodes.get(snap.entry_node_id)
            members = sorted(self._member_ids or ())
            online = self._node_connected(master)
            service = master.service_traffic.get("deploy.master") if master else None
            return {
                "master": snap.entry_node_id, "members": members,
                "admin": online and snap.dashboard_admin,
                "ready": online and snap.entry_node_id in members and bool(snap.topology)
                         and time.monotonic() - snap.topology.created_at < 15
                         and all(self._node_connected(self._nodes.get(n)) for n in members),
                "published": online and service is not None and service.protocol == "tls",
                "agents": {n: [a["id"] for a in self._nodes[n].agents] for n in members if n in self._nodes},
                "revocations": {n: self._nodes[n].revocation_version for n in members if n in self._nodes},
            }

    def snapshot(
        self, queue_since: float | None, traffic_since: float | None, *,
        queue_until: float | None = None, traffic_until: float | None = None,
    ) -> Snapshot:
        """Return a copy of the current cluster snapshot for the UI."""
        with self._lock:
            topology = self._snapshot.topology
            member_ids = (
                (node.node_id for node in topology.nodes)
                if topology is not None
                else self._nodes
            )
            nodes = {}
            for node_id in member_ids:
                report = self._nodes.get(node_id)
                node = (
                    NodeSnapshot(node_id=node_id)
                    if report is None
                    else replace(report, service_traffic=dict(report.service_traffic))
                )
                node.connected = self._node_connected(report)
                node.last_error = (
                    ""
                    if node.connected
                    else self._snapshot.last_error
                    or ("no service report" if report is None else "no report for three collection rounds")
                )
                nodes[node_id] = node
            snap = replace(
                self._snapshot, nodes=nodes, flow_map=self._flows.snapshot(self._snapshot.connected),
                oldest_open_round=min((r.sample_time for r in self._rounds.values()), default=None),
            )
        for node in snap.nodes.values():
            node.queue_history = [
                QueueSample(*row)
                for row in self._history_store.queue_history(node.node_id, queue_since, until=queue_until)
            ]
            traffic_rows = self._history_store.traffic_history(
                node.node_id, traffic_since, sorted(node.service_traffic), until=traffic_until
            )
            node.traffic_history = {
                service: [
                    _TrafficPoint(
                        timestamp=row[0],
                        rx_bytes_per_second=row[1],
                        tx_bytes_per_second=row[2],
                    )
                    for row in rows
                ]
                for service, rows in traffic_rows.items()
            }
        return snap

    def _allocate_request_id(self) -> int:
        # Called under _lock by the poller and HTTP handlers.
        rid = self._next_request_id
        self._next_request_id += 1
        return rid

    def _set(self, **kwargs) -> None:
        with self._lock:
            for key, value in kwargs.items():
                setattr(self._snapshot, key, value)

    def _mark_session_connected(self, node_id: str, admin: bool = False) -> None:
        with self._lock:
            # A new control session must not make reports from the old session
            # look current. Keep discovered nodes, but require a fresh report
            # before each becomes online again.
            self._round_number += 3
            self._rounds.clear()
            self._discarded_topology.clear()
            self._member_ids = None
            self._flows = FlowCollection()
            self._snapshot.topology = None
            self._snapshot.entry_node_id = node_id
            self._snapshot.dashboard_admin = admin
            self._snapshot.connected = True
            self._snapshot.connecting = False
            self._snapshot.last_error = ""
            self._snapshot.peer = (
                f"[{self.host}]:{self.port}" if ":" in self.host else f"{self.host}:{self.port}"
            )

    def _connect(self) -> ssl.SSLSocket:
        ctx = self._initial_context or control_context(self.ca_file, self.cert_file, self.key_file)
        self._initial_context = None
        with socket.create_connection((self.host, self.port), timeout=self.connect_timeout) as raw:
            raw.settimeout(self.handshake_timeout)
            return ctx.wrap_socket(raw, server_hostname=self.server_name)

    def _identify_server(self, sock: ssl.SSLSocket) -> tuple[str, bool]:
        """Finish identification before accepting requests on this connection."""
        self._receiver = MessageReceiver()
        deadline = time.monotonic() + self.handshake_timeout
        self._send(sock, CtrlMessage("server.identify", {}))
        while True:
            header = self._recv_exact(sock, HEADER_LENGTH, deadline)
            length = frame_length(header)
            message = self._receiver.receive(self._recv_exact(sock, length, deadline))
            if message is None:
                continue
            if message.command == "ping":
                self._send(sock, CtrlMessage("pong"))
                continue
            if message.command != "server.identified" or not message.params:
                raise ValueError(f"Expected server.identified, got {message.command}")
            node_id = message.params.get("node_id")
            if not isinstance(node_id, str) or not node_id:
                raise ValueError("server.identified did not contain a valid node_id")
            return node_id, message.params.get("dashboard_admin") is True

    def _wake(self) -> None:
        # Called under _lock. A full buffer already guarantees a wakeup.
        if self._wakeup is not None:
            try:
                self._wakeup.send(b"x")
            except BlockingIOError:
                pass

    def revocations(self, edit: dict | None = None) -> dict:
        """Queue on the current session only. The HTTP thread never touches TLS."""
        deadline = time.monotonic() + self.handshake_timeout
        command = "revocation.query" if edit is None else "revocation.update"
        reply = Future()
        with self._lock:
            if not self._snapshot.connected or self._stop.is_set():
                raise EOFError("Dashboard is disconnected")
            if not self._snapshot.dashboard_admin:
                raise PermissionError("Read-only Dashboard")
            params = dict(edit or {})
            if params.get("action") == "revoke":
                # Resolve older fingerprint-only requests against fresh Node reports.
                device = next((agent["id"] for node in self._nodes.values() if self._node_connected(node)
                               for agent in node.agents if agent["fingerprint"] == params["value"]), None)
                if device is not None and params.setdefault("device_id", device) != device:
                    raise DeviceMismatch("Device ID does not match the online certificate.")
            request_id = self._allocate_request_id()
            params["request_id"] = request_id
            frame = pack_frame(CtrlMessage(command, params))
            self._outgoing[request_id] = (deadline, frame)
            self._revocation_requests[request_id] = reply
            self._wake()
        try:
            result = reply.result(timeout=max(0, deadline - time.monotonic()))
            self._validate_result(result)
            return result
        finally:
            with self._lock:
                self._outgoing.pop(request_id, None)
                self._revocation_requests.pop(request_id, None)

    def _validate_result(self, result: dict) -> None:
        error = result.get("error")
        if "error" in result and (not isinstance(error, str) or not error):
            raise ValueError("Invalid revocation error")
        if "policy" not in result and error:
            raise PermissionError(error)
        policy = result.get("policy")
        if not isinstance(policy, dict) or not self._unsigned(policy, "version", 2**64 - 1):
            raise ValueError("Invalid revocation policy version")

        def validated_set(key, valid):
            entries = policy.get(key)
            if not isinstance(entries, list) or not all(map(valid, entries)):
                raise ValueError(f"Invalid {key}")
            unique = set(entries)
            if len(unique) != len(entries):
                raise ValueError(f"Duplicate {key}")
            return unique

        disabled = validated_set("disabled_ids", valid_device_id)
        revoked = validated_set("revoked_fingerprints", valid_fingerprint)
        if len(disabled) + len(revoked) > 960:
            raise ValueError("Oversized revocation policy")
        devices = policy.get("revoked_devices", {})
        if (not isinstance(devices, dict) or not devices.keys() <= revoked
                or not all(map(valid_device_id, devices.values()))):
            raise ValueError("Invalid revoked certificate device IDs")

    @staticmethod
    def _recv_exact(sock: ssl.SSLSocket, length: int, deadline: float) -> bytes:
        result = bytearray()
        while len(result) < length:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("server.identify timed out")
            sock.settimeout(remaining)
            chunk = sock.recv(length - len(result))
            if not chunk:
                raise EOFError("server closed the control channel")
            result.extend(chunk)
        return bytes(result)

    def _disconnect(self, reason: str) -> None:
        with self._lock:
            self._snapshot.connected = self._snapshot.connecting = self._snapshot.dashboard_admin = False
            self._snapshot.last_error = reason
            self._outgoing.clear()
            for reply in self._revocation_requests.values():
                reply.set_exception(EOFError(reason or "Dashboard disconnected"))
            self._revocation_requests.clear()
            if self._wakeup is not None:
                self._wakeup.close()
                self._wakeup = None

    def _run(self) -> None:
        backoff = 0.5
        while not self._stop.is_set():
            sock = wake = None
            reason = ""
            try:
                self._set(connecting=True, last_error="")
                sock = self._connect()
                if self._stop.is_set():
                    break
                node_id, admin = self._identify_server(sock)
                if self._stop.is_set():
                    break
                wake, notify = socket.socketpair()
                with self._lock:
                    self._wakeup = notify
                    notify.setblocking(False)
                self._mark_session_connected(node_id, admin)
                backoff = 0.5
                self._session_loop(sock, wake)
            except Exception as exc:  # noqa: BLE001
                if not self._stop.is_set():
                    reason = str(exc)
                    logging.getLogger(__name__).warning("Control connection failed: %s", exc,
                        exc_info=not isinstance(exc, (OSError, EOFError)))
            finally:
                self._disconnect(reason)
                if wake is not None:
                    wake.close()
                if sock is not None:
                    sock.close()
            if self._stop.wait(backoff):
                break
            backoff = min(backoff * 2, 10.0)

    def _session_loop(self, sock: ssl.SSLSocket, wake: socket.socket) -> None:
        """One TLS owner handles polling, HTTP requests, heartbeats and replies."""
        buf = bytearray()
        idle_timeout = 3 * max(self.poll_interval, self.handshake_timeout)
        next_poll = time.monotonic()
        deadline = next_poll + idle_timeout
        with selectors.DefaultSelector() as selector:
            selector.register(wake, selectors.EVENT_READ)
            selector.register(sock, selectors.EVENT_READ)
            while not self._stop.is_set():
                now = time.monotonic()
                if now >= deadline:
                    raise TimeoutError("Control channel idle, reconnecting")
                if now >= next_poll:
                    next_poll = now + self.poll_interval
                    self._poll_once(sock)
                # TLS can have decrypted bytes even when the descriptor isn't readable.
                pending = sock.pending()
                timeout = 0 if pending else max(0, min(next_poll, deadline) - time.monotonic())
                ready = selector.select(timeout)
                if self._stop.is_set():
                    break
                for key, _ in ready:
                    if key.fileobj is wake:
                        wake.recv(4096)
                        self._send_queued(sock)
                    else:
                        pending = True
                if not pending:
                    continue
                sock.setblocking(False)
                try:
                    chunk = sock.recv(16384)
                except ssl.SSLWantWriteError:
                    selector.modify(sock, selectors.EVENT_WRITE)
                    continue
                except (ssl.SSLWantReadError, BlockingIOError):
                    selector.modify(sock, selectors.EVENT_READ)
                    continue
                selector.modify(sock, selectors.EVENT_READ)
                if not chunk:
                    raise EOFError("Server closed the control channel")
                buf.extend(chunk)
                if self._consume_frames(sock, buf):
                    deadline = time.monotonic() + idle_timeout

    def _consume_frames(self, sock: ssl.SSLSocket, buf: bytearray) -> bool:
        progress = False
        while (payload := self._pop_frame(buf)) is not None:
            msg = self._receiver.receive(payload)
            if msg is None:
                progress |= self._receiver.assembling
                continue
            try:
                self._handle_message(sock, msg)
            except ValueError as error:
                if msg.command not in ("server.status.reported", "topology.snapshot"):
                    raise
                logging.getLogger(__name__).warning("Discarding %s: %s", msg.command, error)
                continue
            progress = True
        return progress

    @staticmethod
    def _pop_frame(buf: bytearray) -> bytes | None:
        if len(buf) < HEADER_LENGTH:
            return None
        length = frame_length(buf[:HEADER_LENGTH])
        if len(buf) < HEADER_LENGTH + length:
            return None
        payload = bytes(buf[HEADER_LENGTH : HEADER_LENGTH + length])
        del buf[: HEADER_LENGTH + length]
        return payload

    def _handle_message(self, sock: ssl.SSLSocket, msg: CtrlMessage) -> None:
        if msg.command == "ping":
            self._send(sock, CtrlMessage("pong"))
            return
        if msg.command == "pong":
            return
        if msg.command == "revocation.result":
            params = msg.params or {}
            request_id = self._unsigned(params, "request_id", 2**64 - 1)
            with self._lock:
                reply = self._revocation_requests.pop(request_id, None)
                if reply is not None:
                    reply.set_result(params)
        elif msg.command == "server.status.reported":
            self._record_status(msg.params or {})
        elif msg.command == "topology.snapshot":
            self._record_topology(msg.params or {})

    def _send(self, sock: ssl.SSLSocket, message: CtrlMessage) -> None:
        sock.settimeout(self.handshake_timeout)
        sock.sendall(pack_frame(message))

    def _send_queued(self, sock: ssl.SSLSocket) -> None:
        # Bound each batch so a busy HTTP server cannot starve reads or heartbeats.
        with self._lock:
            batch, self._outgoing = self._outgoing, {}
        for request_id, (deadline, frame) in batch.items():
            with self._lock:
                if request_id not in self._revocation_requests or self._stop.is_set():
                    continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                continue
            sock.settimeout(remaining)
            sock.sendall(frame)  # Any partial write must end this session.

    def _poll_once(self, sock: ssl.SSLSocket) -> None:
        with self._lock:
            request_id = self._allocate_request_id()
            self._round_number += 1
            round_number = self._round_number
            self._flows.begin(request_id, round_number)
            self._rounds[request_id] = _CollectionRound(round_number, time.monotonic(), time.time())
            self._rounds = {
                rid: value for rid, value in self._rounds.items() if round_number - value.number < 3
            }
            retained_requests = self._rounds.keys()
            self._discarded_topology.intersection_update(retained_requests)
            cursors = {
                name: {"instance": node.journal_cursor[0], "seq": node.journal_cursor[1]}
                for name, node in self._nodes.items() if node.journal_cursor is not None
            }
        self._send(sock, CtrlMessage("server.cluster", {"request_id": request_id, "journal_after": cursors}))
        self._send(sock, CtrlMessage("topology.query", {"request_id": request_id}))

    @staticmethod
    def _unsigned(params: dict, name: str, maximum: int | None = None) -> int:
        value = params.get(name)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{name} must be an unsigned integer")
        if maximum is not None and value > maximum:
            raise ValueError(f"{name} is out of range")
        return value

    def _journal_batch(self, node_id: str, report: dict) -> tuple[int, int, int, list[dict]]:
        """Validate an ascending suffix before modifying the current event window."""
        if not isinstance(report, dict) or set(report) != {"instance", "next_seq", "dropped", "entries"}:
            raise ValueError("invalid journal fields")
        uint64 = 2**64 - 1
        instance = self._unsigned(report, "instance", uint64)
        next_seq = self._unsigned(report, "next_seq", uint64)
        dropped = self._unsigned(report, "dropped", uint64)
        entries = report["entries"]
        if (not instance or not next_seq or not isinstance(entries, list)
                or len(entries) > min(256, next_seq - 1) or dropped != max(0, next_seq - 257)):
            raise ValueError("invalid journal window")
        batch = []
        for seq, event in enumerate(entries, next_seq - len(entries)):
            if not isinstance(event, dict) or set(event) != {"seq", "time_ms", "uptime_ms", "level", "code", "detail"}:
                raise ValueError("invalid journal entry")
            if self._unsigned(event, "seq") != seq or event["level"] not in ("info", "warn", "error"):
                raise ValueError("invalid event sequence or severity")
            self._unsigned(event, "time_ms", 8640000000000000)
            self._unsigned(event, "uptime_ms", uint64)
            for key, limit in (("code", 48), ("detail", 192)):
                value = event[key]
                if not isinstance(value, str) or not value or len(value.encode()) > limit:
                    raise ValueError(f"invalid event {key}")
            # Preserve unsigned IDs beyond JavaScript's safe integer range.
            batch.append({**event, "node_id": node_id, "instance": str(instance), "seq": str(seq)})
        return instance, next_seq - 1, dropped, batch

    def _merge_journal(self, node: NodeSnapshot, old: NodeSnapshot | None, batch: tuple) -> None:
        """Called under _lock after round and membership checks. Retain events across restarts."""
        instance, last, dropped, entries = batch
        cursor = old.journal_cursor if old else None
        since = cursor[1] if cursor and cursor[0] == instance else 0
        # Overlapping in-flight polls may repeat a suffix. An unexplained
        # gap invalidates this cursor so the next query asks for a full window.
        if last < since or last - len(entries) > max(since, dropped):
            return
        node.journal_cursor = (instance, last)
        node.journal_dropped = dropped
        if not entries:
            return
        events = {(e["node_id"], e["instance"], e["seq"]): e
                  for e in (*self._snapshot.journal, *entries)}
        recent = sorted(events.values(), key=lambda e: (e["time_ms"], int(e["seq"])), reverse=True)
        window = tuple(recent[:512])
        if window != self._snapshot.journal:
            self._snapshot.journal = window
            self._snapshot.journal_version = uuid.uuid4().hex

    def _agents(self, agents: object) -> tuple[dict, ...]:
        if not isinstance(agents, list):
            raise ValueError("server.status.reported.agents must be an array")
        snapshot = []
        for agent in agents:
            # 1.1.0 reports have no role. Never infer privileges from an absent field.
            if (not isinstance(agent, dict) or set(agent) - {"role"} != {"id", "peer", "connected_at", "expires_at", "fingerprint"}
                    or ("role" in agent and agent["role"] not in ("agent", "producer", "consumer"))
                    or not valid_fingerprint(agent["fingerprint"]) or not valid_device_id(agent["id"])
                    or not isinstance(agent["peer"], str) or not agent["peer"]):
                raise ValueError("invalid online Agent")
            for timestamp in ("connected_at", "expires_at"):
                self._unsigned(agent, timestamp, 253402300799)
            snapshot.append({"role": "unknown", **agent})
        return tuple(snapshot)

    def _record_status(self, params: dict) -> None:
        request_id = self._unsigned(params, "request_id")
        node_id = params.get("node_id")
        if not isinstance(node_id, str) or not node_id:
            raise ValueError("server.status.reported.node_id must be a non-empty string")
        uptime_ms = self._unsigned(params, "uptime_ms")
        relays = validate_relays(node_id, params.get("relays"))
        agents = self._agents(params.get("agents"))
        version = self._unsigned(params, "revocation_version", 2**64 - 1)
        if not version:
            raise ValueError("revocation_version must be positive")

        batch = None
        if "journal" in params:
            try:
                batch = self._journal_batch(node_id, params["journal"])
            except ValueError as error:
                logging.getLogger(__name__).warning("Discarding Node journal: %s", error)

        raw_services = params.get("services")
        if not isinstance(raw_services, list):
            raise ValueError("server.status.reported.services must be an array")
        by_service: dict[str, ServiceTraffic] = {}
        for entry in raw_services:
            if not isinstance(entry, dict):
                raise ValueError("server.status.reported.services entries must be objects")
            name = entry.get("service")
            protocol = entry.get("protocol")
            if not isinstance(name, str) or not name:
                raise ValueError("server.status.reported service name must be a non-empty string")
            if not isinstance(protocol, str) or protocol not in RELAY_PROTOCOLS:
                raise ValueError("server.status.reported service protocol is invalid")
            if name in by_service:
                raise ValueError("server.status.reported repeats a service")
            raw_accessors = entry.get("accessors")
            if not isinstance(raw_accessors, dict):
                raise ValueError("server.status.reported service accessors must be an object")
            for client, connections in raw_accessors.items():
                if not isinstance(client, str) or not client:
                    raise ValueError(
                        "server.status.reported service accessor client must be a non-empty string"
                    )
                if (
                    isinstance(connections, bool)
                    or not isinstance(connections, int)
                    or connections <= 0
                ):
                    raise ValueError(
                        "server.status.reported service accessor connections must be positive"
                    )
            by_service[name] = ServiceTraffic(
                service=name,
                protocol=protocol,
                rx_bytes=self._unsigned(entry, "rx_bytes"),
                tx_bytes=self._unsigned(entry, "tx_bytes"),
                rx_bytes_per_second=self._unsigned(entry, "rx_bytes_per_second"),
                tx_bytes_per_second=self._unsigned(entry, "tx_bytes_per_second"),
                accessors=raw_accessors,
            )

        with self._lock:
            round_info = self._rounds.get(request_id)
            if round_info is None or (self._member_ids is not None and node_id not in self._member_ids):
                return
            self._flows.record(request_id, node_id, relays)
            round_number = round_info.number
            current = self._nodes.get(node_id)
            if current is not None and current.last_round >= round_number:
                return

        timestamp = time.time()
        self._history_store.append_traffic(
            node_id,
            round_info.sample_time,
            [
                (name, traffic.rx_bytes_per_second, traffic.tx_bytes_per_second)
                for name, traffic in by_service.items()
            ],
        )
        # Only the control thread publishes reports and changes membership.
        with self._lock:
            node = NodeSnapshot(
                node_id=node_id,
                uptime_ms=uptime_ms,
                agents=agents,
                revocation_version=version,
                service_traffic=by_service,
                service_traffic_updated=timestamp,
                last_round=round_number,
            )
            if batch is not None:
                self._merge_journal(node, current, batch)
            self._nodes[node_id] = node

    def _nullable_unsigned(self, params: dict, name: str, maximum: int | None = None) -> int | None:
        return None if params.get(name) is None else self._unsigned(params, name, maximum)

    @staticmethod
    def _nullable_number(params: dict, name: str) -> float | None:
        value = params.get(name)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"topology.snapshot.{name} must be null or a number")
        value = float(value)
        if not 0 <= value < float("inf"):
            raise ValueError(f"topology.snapshot.{name} is out of range")
        return value

    def _record_topology(self, params: dict) -> None:
        request_id = self._unsigned(params, "request_id")
        round_info = self._rounds.get(request_id)
        if round_info is None or request_id in self._discarded_topology:
            return
        try:
            self._record_topology_snapshot(params, request_id, round_info.requested_at)
        except ValueError:
            self._discarded_topology.add(request_id)  # Terminate this topology request.
            raise

    def _record_topology_snapshot(self, params: dict, request_id: int, requested_at: float) -> None:
        epoch = self._unsigned(params, "epoch")
        version = self._unsigned(params, "snapshot_version")
        created_age_ms = self._unsigned(params, "created_age_ms")
        if epoch == 0 or version == 0 or created_age_ms >= 15000:
            raise ValueError("topology.snapshot contains invalid version or age")

        raw_nodes = params.get("nodes")
        raw_links = params.get("links")
        if not isinstance(raw_nodes, list) or not isinstance(raw_links, list):
            raise ValueError("topology.snapshot nodes and links must be arrays")
        if len(raw_nodes) > 1024 or len(raw_nodes) + len(raw_links) > 65536:
            raise ValueError("topology.snapshot exceeds the entry limit")

        nodes: list[TopologyNode] = []
        for entry in raw_nodes:
            if not isinstance(entry, dict):
                raise ValueError("topology.snapshot node must be an object")
            node_id = entry.get("node_id")
            address = _default_network_address(entry)
            if not isinstance(node_id, str) or not node_id:
                raise ValueError("topology.snapshot node identity is invalid")
            available = self._nullable_number(entry, "available")
            if available is not None and available > 1:
                raise ValueError("topology.snapshot.available is out of range")
            nodes.append(
                TopologyNode(
                    node_id=node_id,
                    address=address,
                    report_age_ms=self._nullable_unsigned(entry, "report_age_ms"),
                    control_queue_delay_us=self._nullable_unsigned(
                        entry, "control_queue_delay_us", QUEUE_DELAY_UNSET
                    ),
                    transfer_tcp_queue_delay_us=self._nullable_unsigned(
                        entry, "transfer_tcp_queue_delay_us", QUEUE_DELAY_UNSET
                    ),
                    transfer_udp_queue_delay_us=self._nullable_unsigned(
                        entry, "transfer_udp_queue_delay_us", QUEUE_DELAY_UNSET
                    ),
                    available=available,
                )
            )

        member_ids = {node.node_id for node in nodes}
        if len(member_ids) != len(nodes):
            raise ValueError("topology.snapshot repeats a node")

        links: list[TopologyLink] = []
        for entry in raw_links:
            if not isinstance(entry, dict):
                raise ValueError("topology.snapshot link must be an object")
            source = entry.get("source")
            destination = entry.get("destination")
            if not isinstance(source, str) or not source or not isinstance(destination, str) or not destination:
                raise ValueError("topology.snapshot link identity is invalid")
            if source == destination or source not in member_ids or destination not in member_ids:
                raise ValueError("topology.snapshot link references an invalid node")
            mean = self._nullable_number(entry, "rtt_ms")
            jitter = self._nullable_number(entry, "jitter_ms")
            if mean is not None and jitter is not None:
                rtt = RttMetrics(mean, jitter)
            elif mean is None and jitter is None and "rtt_ms" in entry and "jitter_ms" in entry:
                rtt = None
            else:
                raise ValueError("topology.snapshot requires rtt_ms and jitter_ms together")
            loss_rate = self._nullable_number(entry, "loss_rate")
            if loss_rate is None or loss_rate > 1:
                raise ValueError("topology.snapshot.loss_rate is out of range")
            quality = entry.get("quality")
            if not isinstance(quality, dict) or set(quality) != {"cost", "confidence", "usable"}:
                raise ValueError("topology.snapshot.quality is invalid")
            cost = self._nullable_number(quality, "cost")
            confidence = self._nullable_number(quality, "confidence")
            usable = quality["usable"]
            if confidence is None or confidence > 1 or not isinstance(usable, bool):
                raise ValueError("topology.snapshot.quality confidence/usable is invalid")
            if (cost is None and usable) or (cost is not None and cost > 1e9):
                raise ValueError("topology.snapshot.quality cost is invalid")
            mtu = self._nullable_unsigned(entry, "mtu", 1500)
            if mtu is not None and mtu < 576:
                raise ValueError("topology.snapshot.mtu is out of range")
            links.append(
                TopologyLink(
                    source=source,
                    destination=destination,
                    rtt=rtt,
                    loss_rate=loss_rate,
                    transmitted=self._unsigned(entry, "transmitted"),
                    received=self._unsigned(entry, "received"),
                    completed=self._unsigned(entry, "completed"),
                    age_ms=self._nullable_unsigned(entry, "age_ms"),
                    mtu=mtu,
                    quality_cost=cost,
                    confidence=confidence,
                    usable=usable,
                )
            )

        if len({(link.source, link.destination) for link in links}) != len(links):
            raise ValueError("topology.snapshot repeats a directed link")
        elapsed = max(0.0, time.monotonic() - requested_at)
        if elapsed >= 10.0 or elapsed + created_age_ms / 1000.0 >= 15.0:
            self._discarded_topology.add(request_id)
            return
        with self._lock:
            current = self._snapshot.topology
            if current is not None:
                if current.epoch == epoch and current.version >= version:
                    self._snapshot.topology = replace(current, last_request_id=max(request_id, current.last_request_id))
                    return
                if current.epoch != epoch and request_id <= current.last_request_id:
                    return
            received_at = time.time()
            self._nodes = {
                node_id: node for node_id, node in self._nodes.items() if node_id in member_ids
            }
            self._member_ids = member_ids
            self._flows.topology(member_ids, epoch)
            origin = requested_at - created_age_ms / 1000.0
            self._snapshot.topology = TopologySnapshot(
                epoch=epoch,
                version=version,
                last_request_id=max(request_id, current.last_request_id if current else 0),
                created_at=origin,
                received_at=received_at,
                nodes=tuple(nodes),
                links=tuple(links),
            )

        for node in nodes:
            queues = (
                node.control_queue_delay_us,
                node.transfer_tcp_queue_delay_us,
                node.transfer_udp_queue_delay_us,
            )
            elapsed = max(0.0, time.monotonic() - origin)
            if (node.report_age_ms is not None and node.report_age_ms / 1000.0 + elapsed < 15.0
                and all(value is not None for value in queues)):
                self._history_store.append_queue(node.node_id, received_at, *queues)
