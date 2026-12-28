"""Focused tests for single-connection cluster dashboard behavior."""

from __future__ import annotations

import gzip
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from datetime import datetime, timedelta, timezone
import json
import math
import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from werkzeug.exceptions import BadRequest

import dashboard as dashboard_module
from dashboard import (
    MAX_HISTORY_RANGE_SECONDS,
    _format_endpoint,
    _history_after,
    _history_cursor,
    _history_since,
    _history_until,
    _load_agent_config,
    _node_snapshot,
)
from history_store import HistoryStore
from flow_map import FlowCollection
from proxy_client import DeviceMismatch, NodeSnapshot, ProxyControlClient, ServiceTraffic, Snapshot, _default_network_address
from proxy_protocol import CtrlMessage, HEADER_LENGTH, from_cbor, pack_frame


class NetworkPortsTests(unittest.TestCase):
    def test_default_is_selected_among_labeled_interfaces(self):
        ports = [{"label": "vpc-a", "address": "192.168.1.10"},
                 {"label": "lo:host-a", "address": "127.0.0.1"},
                 {"label": "default", "address": "node.example"}]
        self.assertEqual(_default_network_address({"network_ports": ports}), "node.example")

    def test_invalid_and_legacy_address_metadata_is_rejected(self):
        default = {"label": "default", "address": "127.0.0.1"}
        for ports in ([], [default] * 5, [default, default],
                      [{"label": "vpc-a", "address": "192.168.1.10"}],
                      [{"label": "default", "address": ""}],
                      [default, {"label": "vpc-a", "address": None}]):
            with self.subTest(ports=ports), self.assertRaises(ValueError):
                _default_network_address({"network_ports": ports})
        with self.assertRaises(ValueError):
            _default_network_address({"address": "127.0.0.1"})


class _Socket:
    def __init__(self):
        self.outgoing = bytearray()

    def settimeout(self, timeout) -> None:
        pass

    def sendall(self, data: bytes) -> None:
        self.outgoing.extend(data)


def _status(
    request_id: int,
    node_id: str,
    uptime_ms: int = 1234,
) -> CtrlMessage:
    return CtrlMessage(
        "server.status.reported",
        {
            "request_id": request_id,
            "node_id": node_id,
            "uptime_ms": uptime_ms,
            "revocation_version": 1,
            "relays": [],
            "agents": [],
            "services": [
                {
                    "service": "ssh",
                    "protocol": "tcp",
                    "rx_bytes": 10,
                    "tx_bytes": 20,
                    "rx_bytes_per_second": 30,
                    "tx_bytes_per_second": 40,
                    "accessors": {
                        "192.0.2.10:49152": 2,
                        "192.0.2.11:49153": 1,
                    },
                }
            ],
        },
    )


def _request_id(data: bytes) -> int:
    length = int.from_bytes(data[:HEADER_LENGTH], "big")
    request = from_cbor(data[HEADER_LENGTH : HEADER_LENGTH + length])
    assert request.command == "server.cluster" and request.params
    return request.params["request_id"]


def _messages(data: bytes) -> list[CtrlMessage]:
    messages = []
    offset = 0
    while offset < len(data):
        length = int.from_bytes(data[offset : offset + HEADER_LENGTH], "big")
        start = offset + HEADER_LENGTH
        messages.append(from_cbor(data[start : start + length]))
        offset = start + length
    return messages


def _topology(
    request_id: int,
    *,
    version: int = 7,
) -> CtrlMessage:
    return CtrlMessage(
        "topology.snapshot",
        {
            "request_id": request_id,
            "epoch": 11,
            "snapshot_version": version,
            "created_age_ms": 25,
            "nodes": [
                {
                    "node_id": identity,
                    "network_ports": [{"label": "default", "address": "127.0.0.1"}],
                    "report_age_ms": 100,
                    "control_queue_delay_us": 1,
                    "transfer_tcp_queue_delay_us": 2,
                    "transfer_udp_queue_delay_us": 3,
                    "available": .25,
                } for identity in ("node-a", "node-b")
            ],
            "links": [
                {
                    "source": source,
                    "destination": destination,
                    "rtt_ms": 12.5,
                    "jitter_ms": 1.25,
                    "loss_rate": 0.05,
                    "transmitted": 20,
                    "received": 19,
                    "completed": 20,
                    "age_ms": 250,
                    "quality": {"cost": 25.0, "confidence": 0.8, "usable": True},
                } for source, destination in (("node-a", "node-b"), ("node-b", "node-a"))
            ],
        },
    )


def _without_accessors(message: CtrlMessage) -> CtrlMessage:
    assert message.params
    message.params["services"][0].pop("accessors")
    return message


class DashboardConfigTest(unittest.TestCase):
    def setUp(self) -> None:
        clock = patch("history_store._wall_time", return_value=6000.0)
        clock.start()
        self.addCleanup(clock.stop)

    def test_only_entry_server_is_loaded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "client.json"
            path.write_text(
                json.dumps(
                    {
                        "server": {"host": "entry.example", "port": 18443},
                        "certificate": {
                            "ca_file": "ca.pem",
                            "certificate_chain": "client.pem",
                            "private_key": "client.key",
                        },
                    }
                ),
                encoding="utf-8",
            )
            config = _load_agent_config(path)
            self.assertEqual(config["host"], "entry.example")
            self.assertEqual(config["port"], 18443)
            self.assertEqual(config["ca_file"], str(path.parent / "ca.pem"))
            self.assertEqual(config["cert_file"], str(path.parent / "client.pem"))
            self.assertEqual(config["key_file"], str(path.parent / "client.key"))
            self.assertNotIn("expected_node_id", config)

    def test_strict_dashboard_configuration(self):
        example = Path(__file__).resolve().parents[1] / "examples/dashboard.example.json"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.json"
            for section, key, value in [
                ("server", "host", 1), ("server", "port", True), ("server", "port", 65536),
                ("server", "connect_timeout_ms", 0), ("channel", "handshake_timeout_ms", 3600001),
                ("channel", "unexpected", 1), ("certificate", "server_name", None),
                ("certificate", "private_key", ""), ("certificate", "ca_path", "other"),
            ]:
                with self.subTest(key=key, value=value):
                    config = json.loads(example.read_text())
                    config[section][key] = value
                    path.write_text(json.dumps(config))
                    with self.assertRaises(ValueError):
                        _load_agent_config(path)

    def test_agent_config_compatibility(self):
        path = Path(__file__).resolve().parents[1] / "examples/agent.example.json"
        config = _load_agent_config(path)
        self.assertEqual(config["ca_file"], str(path.parent / "certs/server-ca.pem"))
        self.assertNotIn("services", config)

    def test_standalone_version(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory) / "dashboard"
            folder.mkdir()
            with patch.object(dashboard_module, "DASHBOARD_DIR", folder):
                self.assertEqual(dashboard_module._version(), "unknown")
                (folder.parent / "CMakeLists.txt").write_text("project(other)")
                self.assertEqual(dashboard_module._version(), "unknown")
                (folder / "VERSION").write_text("1.2.3\n")
                self.assertEqual(dashboard_module._version(), "1.2.3")

    def test_dashboard_leaf_constraints_and_missing_openssl(self):
        data = Path(__file__).resolve().parents[1] / "test/data"
        key_path = data / "tls_channel_test_dashboard.key"
        key = serialization.load_pem_private_key(key_path.read_bytes(), password=None)
        name = x509.Name([x509.NameAttribute(x509.oid.NameOID.COMMON_NAME, "dashboard")])
        san = x509.SubjectAlternativeName([x509.UniformResourceIdentifier("urn:relayweave:dashboard:view")])
        now = datetime.now(timezone.utc)
        leaf = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
                .serial_number(1).not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=1))
                .add_extension(san, False)
                .add_extension(x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH]), False))
        with tempfile.TemporaryDirectory() as directory:
            cert = Path(directory) / "client.pem"
            config = dict(host="localhost", port=18443, cert_file=str(cert), key_file=str(key_path),
                          ca_file=str(data / "tls_channel_test_ca.pem"))
            cert.write_bytes(leaf.sign(key, hashes.SHA256()).public_bytes(serialization.Encoding.PEM))
            self.assertIn("device=view", dashboard_module._check_credentials(config)[1])
            (cert.parent / "client-ca.pem").write_bytes((data / "tls_channel_test_client_ca.pem").read_bytes())
            with patch("subprocess.run", side_effect=FileNotFoundError), self.assertRaisesRegex(ValueError, "openssl CLI"):
                dashboard_module._check_credentials(config)
            ca = leaf.add_extension(x509.BasicConstraints(ca=True, path_length=None), True)
            cert.write_bytes(ca.sign(key, hashes.SHA256()).public_bytes(serialization.Encoding.PEM))
            with self.assertRaisesRegex(ValueError, "clientAuth leaf"):
                dashboard_module._check_credentials(config)

    def test_disable_ip_lookup_skips_background_worker(self):
        endpoint = "8.8.8.8:53"
        traffic = ServiceTraffic("dns", "udp", 1, 2, 3, 4, {endpoint: 1})
        node = NodeSnapshot("node-a", service_traffic={"dns": traffic})

        def location():
            return _node_snapshot(node, 100)["service_traffic"][0]["accessor_locations"][endpoint]

        with (patch("sys.argv", ["dashboard", "fake.json", "--disable-ip-lookup"]),
              patch.object(dashboard_module, "_load_agent_config", return_value={}),
              patch.object(dashboard_module, "_check_credentials", return_value=(Mock(), "")),
              patch.object(dashboard_module, "HistoryStore"),
              patch.object(dashboard_module, "IpLocationCache") as lookup,
              patch.object(dashboard_module, "ProxyControlClient"),
              patch.object(dashboard_module, "_client"), patch.object(dashboard_module, "_location_cache", None),
              patch.object(dashboard_module, "_location_fallback", dashboard_module.PENDING_LOCATION),
              patch("waitress.serve")):
            self.assertEqual(location()["title"], "Location lookup pending")
            self.assertEqual(dashboard_module.main(), 0)
            lookup.assert_not_called()
            self.assertIsNone(dashboard_module._location_cache)
            self.assertEqual(location(), {"label": "🌐 ---", "title": "Location lookup disabled"})

    def test_endpoint_formatting_is_unambiguous(self) -> None:
        self.assertEqual(_format_endpoint("192.0.2.1", 443), "192.0.2.1:443")
        self.assertEqual(_format_endpoint("2001:db8::1", 443), "[2001:db8::1]:443")

    def test_history_range_rejects_invalid_boundaries(self) -> None:
        with patch.object(dashboard_module, "request", SimpleNamespace(args={"queue_range": "all"})):
            self.assertEqual(_history_since("queue_range", 1000.0), 1000.0 - MAX_HISTORY_RANGE_SECONDS)
        with patch.object(dashboard_module, "request", SimpleNamespace(args={"queue_range": "300"})):
            self.assertEqual(_history_since("queue_range", 1000.0), 700.0)

        def reject(_status: int, description: str):
            raise ValueError(description)

        invalid = ("nan", "inf", "-inf", "0", str(MAX_HISTORY_RANGE_SECONDS + 1))
        for value in invalid:
            with (
                self.subTest(value=value),
                patch.object(dashboard_module, "request", SimpleNamespace(args={"queue_range": value})),
                patch.object(dashboard_module, "abort", reject),
                self.assertRaisesRegex(ValueError, "finite number"),
            ):
                _history_since("queue_range", 1000.0)

    def test_zoom_end_rejects_invalid_boundaries(self) -> None:
        now = MAX_HISTORY_RANGE_SECONDS + 1000
        for value in ("nan", "inf", "0", str(now + 1)):
            with self.subTest(value=value), dashboard_module.app.test_request_context(f"/?queue_until={value}"):
                with self.assertRaises(BadRequest) as error:
                    _history_until("queue_until", now)
                self.assertEqual(error.exception.code, 400)
        with dashboard_module.app.test_request_context("/?queue_until=1000"):
            self.assertEqual(_history_until("queue_until", now), 1000)

    def test_zoom_snapshot_queries_selected_interval(self) -> None:
        calls = []
        snap = Snapshot(connected=True, flow_map=FlowCollection().snapshot(True))
        client = SimpleNamespace(poll_interval=2, snapshot=lambda *args, **kwargs: calls.append((args, kwargs)) or snap)
        with patch.object(dashboard_module, "_client", client), patch("dashboard.time.time", return_value=1000):
            response = dashboard_module.app.test_client().get(
                "/api/snapshot?queue_range=60&queue_until=900&bandwidth_range=3600")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(calls, [((840, -2600), {"queue_until": 900})])

    def test_incremental_cursor_is_strict_and_tracks_latest_sample(self) -> None:
        node = SimpleNamespace(
            service_traffic_updated=102.0,
        )
        snap = Snapshot(
            nodes={"node-a": node}, topology=SimpleNamespace(received_at=101.0)
        )
        self.assertEqual(_history_cursor(snap, 100.0), 102.0)
        self.assertGreater(math.nextafter(102.0, math.inf), 102.0)

        with patch.object(dashboard_module, "request", SimpleNamespace(args={"history_after": "102"})):
            self.assertEqual(_history_after(), 102.0)

    def test_incremental_snapshot_queries_strictly_after_cursor(self) -> None:
        calls = []
        snap = Snapshot(connected=True, flow_map=FlowCollection().snapshot(True))
        client = SimpleNamespace(poll_interval=3, snapshot=lambda load, traffic: calls.append((load, traffic)) or snap)
        with patch.object(dashboard_module, "_client", client), patch("dashboard.time.time", return_value=200.0):
            response = dashboard_module.app.test_client().get(
                "/api/snapshot?queue_range=300&bandwidth_range=300&history_after=100"
            )
        self.assertEqual(response.status_code, 200)
        self.assertGreater(calls[0][0], 100.0)
        self.assertGreater(calls[0][1], 100.0)
        self.assertEqual(response.json["history_mode"], "delta")
        self.assertEqual(response.json["poll_interval"], 3)
        self.assertEqual(response.json["history_cursor"], 100.0)
        self.assertEqual(response.headers["Cache-Control"], "no-store")

    def test_dashboard_page_is_gzipped_when_browser_accepts_it(self) -> None:
        client = dashboard_module.app.test_client()
        plain = client.get("/")
        compressed = client.get("/", headers={"Accept-Encoding": "gzip"})
        self.assertEqual(compressed.headers["Content-Encoding"], "gzip")
        self.assertIn("Accept-Encoding", compressed.headers["Vary"])
        self.assertEqual(gzip.decompress(compressed.data), plain.data)
        self.assertLess(len(compressed.data), len(plain.data))
        disabled = client.get("/", headers={"Accept-Encoding": "gzip;q=0"})
        self.assertNotIn("Content-Encoding", disabled.headers)

    def test_dashboard_page_inlines_assets_without_jinja_parsing(self) -> None:
        client = dashboard_module.app.test_client()
        marker = "/* {{ literal }} {% if %} {# comment #} */"
        with patch.object(dashboard_module, "_template_asset", return_value=dashboard_module.Markup(marker)):
            response = client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data.decode("utf-8").count(marker), 3)

    def test_invalid_flow_filters_are_rejected_before_snapshot(self) -> None:
        with patch.object(dashboard_module, "_client") as collector:
            http = dashboard_module.app.test_client()
            for query in ("flow_protocol=http", "flow_service=" + "a" * 65):
                with self.subTest(query=query):
                    self.assertEqual(http.get("/api/snapshot?" + query).status_code, 400)
            collector.snapshot.assert_not_called()

    def test_revocation_api(self):
        with patch.object(dashboard_module, "_client") as collector:
            http = dashboard_module.app.test_client()
            policy = dict(version=2**60, disabled_ids=["old"], revoked_fingerprints=[])
            collector.revocations.return_value = dict(policy=policy)
            url = "/api/revocations"
            self.assertEqual(http.get(url).json["policy"]["version"], str(2**60))
            collector.reset_mock()
            edit = dict(version=str(2**60), action="disable", value="phone")
            origin = {"Origin": "http://localhost"}
            self.assertEqual(http.post(url, json=edit).status_code, 403)
            self.assertEqual(http.post(url, json=edit, headers={"Origin": "http://foreign"}).status_code, 403)
            self.assertEqual(http.get(url, base_url="http://foreign").status_code, 403)
            for invalid in [dict(action="delete"), dict(value=""), dict(value=[]), dict(value="a" * 65), dict(action="revoke"),
                            dict(action="revoke", value="A" * 63), dict(version=True), dict(device_id="phone"),
                            dict(action="revoke", value="a" * 64, device_id="invalid id")]:
                response = http.post(url, json={**edit, **invalid}, headers=origin)
                self.assertEqual(response.status_code, 400)
                self.assertTrue(response.json["error"])
            invalid_json = http.post(url, data="{", headers=origin, content_type="application/json")
            self.assertEqual(invalid_json.status_code, 400)
            self.assertTrue(invalid_json.is_json)
            collector.revocations.assert_not_called()
            self.assertEqual(http.post(url, json=edit, headers=origin).status_code, 200)
            collector.revocations.assert_called_once_with(dict(edit, version=2**60))
            revoke = dict(edit, action="revoke", value="a" * 64)
            self.assertEqual(http.post(url, json=revoke, headers=origin).status_code, 200)
            collector.revocations.assert_called_with(dict(revoke, version=2**60))
            separated = ":".join(["AA"] * 32)
            for pasted in ("A" * 64, separated, "SHA256=" + separated, "sha256 Fingerprint=" + separated):
                response = http.post(url, json=dict(revoke, value=pasted), headers=origin)
                self.assertEqual(response.status_code, 200)
                collector.revocations.assert_called_with(dict(revoke, version=2**60))
            for pasted in ("SHA1=" + separated, separated + ":", "A:" * 63 + "A", "text " + separated):
                self.assertEqual(http.post(url, json=dict(revoke, value=pasted), headers=origin).status_code, 400)
            named = dict(revoke, device_id="phone")
            collector.revocations.return_value = dict(policy=dict(policy, revoked_fingerprints=["a" * 64],
                                                                revoked_devices={"a" * 64: "phone"}))
            response = http.post(url, json=named, headers=origin)
            self.assertEqual(response.json["policy"]["revoked_devices"], {"a" * 64: "phone"})
            collector.revocations.assert_called_with(dict(named, version=2**60))
            collector.revocations.side_effect = DeviceMismatch("Wrong device")
            self.assertEqual(http.post(url, json=named, headers=origin).status_code, 400)
            collector.revocations.side_effect = None
            collector.revocations.return_value = dict(policy=policy, error="Stale version")
            self.assertEqual(http.post(url, json=edit, headers=origin).status_code, 409)
            collector.revocations.return_value = dict(policy=policy, error_code="storage", error="Could not persist")
            self.assertEqual(http.post(url, json=edit, headers=origin).status_code, 503)
            collector.revocations.side_effect = ValueError()
            self.assertEqual(http.get(url).status_code, 502)
            collector.revocations.side_effect = PermissionError()
            self.assertEqual(http.get(url).status_code, 403)
            collector.revocations.side_effect = EOFError()
            self.assertEqual(http.get(url).status_code, 503)

    def test_snapshot_includes_accessor_locations(self) -> None:
        traffic = SimpleNamespace(
            service="ssh",
            protocol="tcp",
            rx_bytes=1,
            tx_bytes=2,
            rx_bytes_per_second=3,
            tx_bytes_per_second=4,
            accessors={"8.8.8.8:53": 1},
        )
        node = SimpleNamespace(
            node_id="node-a",
            journal_cursor=None,
            connected=True,
            last_error="",
            uptime_ms=1000,
            agents=(),
            revocation_version=1,
            service_traffic={"ssh": traffic},
            service_traffic_updated=100.0,
            traffic_history={},
            queue_history=[],
        )
        location = {"label": "🇺🇸 MTV", "title": "Mountain View，California"}
        locations = SimpleNamespace(location_for_endpoint=lambda endpoint: location)
        with patch.object(dashboard_module, "_location_cache", locations):
            result = _node_snapshot(node, 101.0)
        self.assertEqual(
            result["service_traffic"][0]["accessor_locations"],
            {"8.8.8.8:53": location},
        )
        self.assertNotIn("queue", result)
        self.assertNotIn("peer", result)


class ClusterPollingTest(unittest.TestCase):
    def setUp(self) -> None:
        clock = patch("history_store._wall_time", return_value=6000.0)
        clock.start()
        self.addCleanup(clock.stop)

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        store = HistoryStore(Path(directory.name) / "history.sqlite3")
        self.addCleanup(store.close)
        self.client = ProxyControlClient(
            host="127.0.0.1",
            port=18443,
            ca_file="unused",
            cert_file="unused",
            key_file="unused",
            history_store=store,
        )

    def test_health_requires_a_current_report(self):
        client = self.client
        client._mark_session_connected("master")
        sock = _Socket()
        with patch.object(dashboard_module, "_client", client), dashboard_module.app.test_client() as http:
            self.assertFalse(http.get("/api/health").get_json()["ok"])
            client._poll_once(sock)
            client._handle_message(sock, _status(_request_id(sock.outgoing), "slave"))
            self.assertFalse(http.get("/api/health").get_json()["ok"])
            client._handle_message(sock, _status(_request_id(sock.outgoing), "master"))
            self.assertTrue(http.get("/api/health").get_json()["ok"])
            client._mark_session_connected("master")
            self.assertFalse(http.get("/api/health").get_json()["ok"])

    def test_health_uses_live_members_without_loading_history(self):
        client = self.client
        client._mark_session_connected("node-a")
        sock = _Socket()
        client._poll_once(sock)
        request_id = _request_id(sock.outgoing)
        client._handle_message(sock, _topology(request_id))
        client._handle_message(sock, _status(request_id, "node-a"))
        with patch.object(dashboard_module, "_client", client), dashboard_module.app.test_client() as http, \
                patch.object(client._history_store, "queue_history") as queue_history, \
                patch.object(client._history_store, "traffic_history") as traffic_history:
            self.assertEqual(http.get("/api/health").json, dict(ok=False, connected_nodes=1, total_nodes=2))
            client._handle_message(sock, _status(request_id, "node-b"))
            self.assertEqual(http.get("/api/health").json, dict(ok=True, connected_nodes=2, total_nodes=2))
            for _ in range(3):
                client._poll_once(sock)
            self.assertEqual(http.get("/api/health").json, dict(ok=False, connected_nodes=0, total_nodes=2))
            queue_history.assert_not_called()
            traffic_history.assert_not_called()

    @staticmethod
    def read_frame(sock):
        read = ProxyControlClient._recv_exact
        deadline = time.monotonic() + 2
        length = int.from_bytes(read(sock, HEADER_LENGTH, deadline), "big")
        return from_cbor(read(sock, length, deadline))

    def connection(self):
        # Use real selectable descriptors and record every operation on the TLS stand-in.
        wire, peer = socket.socketpair()
        self.addCleanup(peer.close)
        self.addCleanup(wire.close)
        peer.settimeout(2)
        calls = []
        sock = Mock()
        for method in ("recv", "sendall", "setblocking", "settimeout", "close", "fileno", "pending"):
            operation = getattr(wire, method, lambda: 0)
            def record(*args, operation=operation):
                calls.append(threading.get_ident())
                return operation(*args)
            getattr(sock, method).side_effect = record
        return peer, sock, calls

    def identify(self, peer, admin=True):
        self.assertEqual(self.read_frame(peer), CtrlMessage("server.identify", {}))
        peer.sendall(pack_frame(CtrlMessage("server.identified", {"node_id": "master", "dashboard_admin": admin})))
        self.assertEqual(self.read_frame(peer).command, "server.cluster")
        self.assertEqual(self.read_frame(peer).command, "topology.query")

    def session(self, *, admin=True):
        peer, sock, calls = self.connection()
        self.client._connect = Mock(side_effect=[sock, EOFError("end of test")])
        self.client.start()
        self.addCleanup(self.client.stop)
        self.identify(peer, admin)
        return peer, sock, calls

    def test_idle_reconnect_ignores_incomplete_frame_and_successful_writes(self):
        client = self.client
        client.handshake_timeout = client.poll_interval = .05
        with self.assertLogs("proxy_client", level="WARNING") as logs:
            peer, sock, _ = self.session()
            peer.sendall(b"\x00")
            self.assertEqual(self.read_frame(peer).command, "server.cluster")
            while peer.recv(4096):
                pass
            self.assertFalse(client.health()["ok"])
            sock.close.assert_called_once()
            for _ in range(200):
                if client._connect.call_count > 1:
                    break
                time.sleep(.01)
            self.assertGreater(client._connect.call_count, 1)
            client.stop()
        self.assertIn("idle", logs.output[0])

    def test_short_poll_interval_keeps_responsive_session_alive(self):
        client = self.client
        client.handshake_timeout = client.poll_interval = .05
        peer, sock, _ = self.session()
        for request_id in range(1, 5):
            peer.sendall(pack_frame(_status(request_id, "master")))
            self.assertEqual(self.read_frame(peer).params["request_id"], request_id + 1)
            self.assertEqual(self.read_frame(peer).command, "topology.query")
        self.assertTrue(client.health()["ok"])
        client.stop()
        sock.close.assert_called_once()

    def test_failed_identification_closes_before_retry(self):
        client = self.client
        sock = Mock()
        sock.recv.return_value = b""
        with patch.object(client, "_connect", return_value=sock), \
                patch.object(client._stop, "wait", return_value=True), \
                self.assertLogs("proxy_client", level="WARNING"):
            client._run()
        sock.close.assert_called_once()
        self.assertFalse(client._snapshot.connected or client._snapshot.connecting)
        self.assertIn("closed", client._snapshot.last_error)

    def test_partial_identification_does_not_extend_deadline(self):
        client = self.client
        sock = Mock()
        sock.recv.return_value = b"\x00"
        with patch("proxy_client.time.monotonic", side_effect=[0, 1, 4, 6]), self.assertRaises(TimeoutError):
            client._identify_server(sock)
        self.assertEqual(sock.recv.call_count, 2)

    def test_management_write_failure_is_recorded_and_not_replayed(self):
        client = self.client
        peer, replacement, _ = self.connection()
        _, sock, _ = self.session()
        client._connect = Mock(return_value=replacement)
        sock.sendall.side_effect = BrokenPipeError("partial management write")
        with self.assertLogs("proxy_client", level="WARNING"), self.assertRaisesRegex(EOFError, "partial management"):
            client.revocations(dict(version=1, action="disable", value="offline"))
        self.assertEqual(client._snapshot.last_error, "partial management write")
        self.assertFalse(client._revocation_requests or client._outgoing)
        self.identify(peer)
        peer.sendall(pack_frame(CtrlMessage("ping")))
        self.assertEqual(self.read_frame(peer).command, "pong")
        client.stop()
        sock.close.assert_called_once()

    def test_reader_logs_invalid_frame(self):
        client = self.client
        peer, _, _ = self.session()
        with self.assertLogs("proxy_client", level="WARNING") as errors:
            peer.sendall(bytes(HEADER_LENGTH))
            self.assertEqual(peer.recv(1), b"")
        self.assertIn("Invalid payload length", errors.output[0])
        self.assertIn("Invalid payload length", client._snapshot.last_error)

    @staticmethod
    def result(request, version):
        policy = dict(version=version, disabled_ids=[], revoked_fingerprints=[])
        return pack_frame(CtrlMessage("revocation.result", dict(request_id=request.params["request_id"], policy=policy)))

    def test_single_owner_heartbeat_and_out_of_order_management_replies(self):
        client = self.client
        with ThreadPoolExecutor(2) as workers:
            client.poll_interval = 30
            peer, _, calls = self.session()
            query = workers.submit(client.revocations)
            first = self.read_frame(peer)
            edit = workers.submit(client.revocations, dict(version=1, action="disable", value="offline"))
            second = self.read_frame(peer)
            self.assertEqual((first.command, second.command), ("revocation.query", "revocation.update"))
            self.assertEqual({first.params["request_id"], second.params["request_id"]}, {2, 3})
            peer.sendall(pack_frame(CtrlMessage("ping")))
            self.assertEqual(self.read_frame(peer).command, "pong")
            bad = _status(1, "slave")
            bad.params["agents"] = [dict(id="phone", peer="127.0.0.1:1234", fingerprint="bad",
                                         connected_at=1, expires_at=2)]
            with self.assertLogs("proxy_client", level="WARNING"):
                peer.sendall(pack_frame(bad) + self.result(second, 2) + self.result(first, 1))
                self.assertEqual(edit.result(timeout=2)["policy"]["version"], 2)
                self.assertEqual(query.result(timeout=2)["policy"]["version"], 1)
            self.assertFalse(client._nodes)
            client.stop()
            self.assertEqual(set(calls), {client._thread.ident})

    def test_queue_timeout_late_reply_and_disconnect(self):
        client = self.client
        with ThreadPoolExecutor(1) as workers:
            with self.assertRaises(EOFError):
                client.revocations()
            peer, _, _ = self.session()
            client.handshake_timeout = .1
            with patch.object(client, "_wake"), self.assertRaises(FutureTimeout):
                client.revocations(dict(version=1, action="disable", value="expired"))
            self.assertFalse(client._outgoing)
            pending = workers.submit(client.revocations)
            expired = self.read_frame(peer)
            self.assertEqual(expired.command, "revocation.query")
            with self.assertRaises(FutureTimeout):
                pending.result(timeout=2)
            client.handshake_timeout = 5
            pending = workers.submit(client.revocations)
            current = self.read_frame(peer)
            peer.sendall(self.result(expired, 1) + self.result(current, 2))
            self.assertEqual(pending.result(timeout=2)["policy"]["version"], 2)
            pending = workers.submit(client.revocations)
            self.read_frame(peer)
            client.stop()
            with self.assertRaises(EOFError):
                pending.result(timeout=2)
            self.assertFalse(client._revocation_requests)

    def test_read_only_session_keeps_monitoring(self):
        client = self.client
        peer, _, _ = self.session(admin=False)
        with self.assertRaises(PermissionError):
            client.revocations()
        peer.sendall(pack_frame(CtrlMessage("ping")))
        self.assertEqual(self.read_frame(peer).command, "pong")
        self.assertFalse(client.snapshot(None, None).dashboard_admin)

    def test_revoke_resolves_online_certificate_and_rejects_mismatched_id(self):
        client = self.client
        client._mark_session_connected("master", True)
        fingerprint = "f" * 64
        client._nodes["master"] = NodeSnapshot("master", last_round=client._round_number, agents=({"id": "phone", "fingerprint": fingerprint},))
        edit = dict(action="revoke", version=1, value=fingerprint)
        with self.assertRaises(DeviceMismatch):
            client.revocations(dict(edit, device_id="other"))
        with patch("proxy_client.pack_frame", side_effect=RuntimeError("stop before queue")) as pack:
            with self.assertRaisesRegex(RuntimeError, "stop before queue"):
                client.revocations(edit)
            self.assertEqual(pack.call_args.args[0].params["device_id"], "phone")

    def test_revoked_device_mapping_requires_valid_ids_and_listed_fingerprints(self):
        policy = dict(version=1, disabled_ids=[], revoked_fingerprints=["a" * 64])
        self.client._validate_result(dict(policy=dict(policy, revoked_devices={"a" * 64: "phone"})))
        for invalid in [None, [], {"b" * 64: "phone"}, {"a" * 64: "bad id"}, {"a" * 64: 1}]:
            with self.assertRaises(ValueError):
                self.client._validate_result(dict(policy=dict(policy, revoked_devices=invalid)))

    def test_invalid_policy_does_not_break_management_session(self):
        client = self.client
        with ThreadPoolExecutor(1) as workers:
            peer, _, _ = self.session()
            for invalid in (None, {}, dict(version=True, disabled_ids=[], revoked_fingerprints=[]),
                            dict(version=1, disabled_ids=["bad id"], revoked_fingerprints=[]),
                            dict(version=1, disabled_ids=[{}], revoked_fingerprints=[]),
                            dict(version=1, disabled_ids=["a", "a"], revoked_fingerprints=[]),
                            dict(version=1, disabled_ids=[], revoked_fingerprints=["bad"])):
                pending = workers.submit(client.revocations)
                query = self.read_frame(peer)
                peer.sendall(pack_frame(CtrlMessage("revocation.result", {
                    "request_id": query.params["request_id"], "policy": invalid})))
                with self.assertRaises(ValueError):
                    pending.result(timeout=2)
            self.assertTrue(client._snapshot.connected)

    def test_journal_overlap_restart_and_snapshot_cache(self) -> None:
        client = self.client
        client._set(connected=True)
        def collect(instance, seqs, dropped=0):
            sock = _Socket()
            client._poll_once(sock)
            query = _messages(sock.outgoing)[0].params
            reply = _status(query["request_id"], "node-a")
            reply.params["journal"] = dict(instance=instance, next_seq=seqs[-1]+1, dropped=dropped,
                entries=[dict(seq=i, time_ms=1000+i, uptime_ms=i, level="warn",
                              code="queue.delay", detail="TCP") for i in seqs])
            client._handle_message(sock, reply)
            return query["journal_after"]

        instance = 2**64 - 1
        self.assertEqual(collect(instance, [1, 2]), {})
        self.assertEqual(collect(instance, [2, 3]), {"node-a": {"instance": instance, "seq": 2}})
        self.assertEqual(collect(7, [1]), {"node-a": {"instance": instance, "seq": 3}})
        with patch.object(dashboard_module, "_client", client):
            http = dashboard_module.app.test_client()
            response = http.get("/api/snapshot").json
            self.assertEqual(len(response["events"]), 4)
            self.assertEqual(response["events"][0]["instance"], str(instance))
            overview = http.get("/api/snapshot?include_events=0").json
            self.assertIsNone(overview["events"])
            self.assertEqual(overview["journal_version"], response["journal_version"])
            url = "/api/snapshot?journal_version=" + response["journal_version"]
            self.assertIsNone(http.get(url).json["events"])
            collect(7, list(range(10, 266)), 9)
            changed = http.get(url).json
            self.assertEqual(changed["nodes"][0]["journal_dropped"], 9)
            self.assertEqual(changed["events"][0]["seq"], "265")
            collect(8, list(range(1, 257)))
            self.assertEqual(len(http.get(url).json["events"]), 512)

    def test_invalid_journal_does_not_discard_status(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        reply = _status(_request_id(sock.outgoing), "node-a")
        reply.params["journal"] = dict(instance=1, next_seq=2, dropped=0, entries=[{}])
        with self.assertLogs("proxy_client", level="WARNING"):
            client._handle_message(sock, reply)
        snap = client.snapshot(None, None)
        self.assertTrue(snap.nodes["node-a"].connected)
        self.assertIsNone(snap.nodes["node-a"].journal_cursor)
        self.assertFalse(snap.journal)

    def test_one_round_accepts_multiple_nodes(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        request_id = _request_id(sock.outgoing)
        client._handle_message(sock, _status(request_id, "node-a"))
        client._handle_message(sock, _status(request_id, "node-b"))
        snapshot = client.snapshot(None, None)
        self.assertEqual(set(snapshot.nodes), {"node-a", "node-b"})
        self.assertTrue(all(node.connected for node in snapshot.nodes.values()))
        self.assertEqual(snapshot.nodes["node-a"].service_traffic["ssh"].rx_bytes, 10)
        self.assertEqual(
            snapshot.nodes["node-a"].service_traffic["ssh"].accessors,
            {"192.0.2.10:49152": 2, "192.0.2.11:49153": 1},
        )
        self.assertEqual(len(snapshot.nodes["node-a"].queue_history), 0)

    def test_flow_round_can_complete_after_newer_node_metrics(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        first = _request_id(sock.outgoing)
        client._handle_message(sock, _topology(first))
        head = _status(first, "node-a")
        head.params["relays"] = [dict(mode="multi", role="ingress", epoch=11,
            flow_id=2**64-1, service="ssh", protocol="tcp", agent_peer="192.0.2.1:99",
            path=["node-a", "node-b"])]
        client._handle_message(sock, head)
        sock.outgoing.clear()
        client._poll_once(sock)
        newer = _request_id(sock.outgoing)
        client._handle_message(sock, _status(newer, "node-b", 999))
        tail = _status(first, "node-b", 123)
        tail.params["relays"] = [dict(mode="multi", role="egress", epoch=11,
            flow_id=2**64-1, service="ssh", protocol="tcp", agent_peer="[2001:db8::1]:55")]
        client._handle_message(sock, tail)
        snap = client.snapshot(None, None)
        self.assertEqual(snap.nodes["node-b"].uptime_ms, 999)
        self.assertEqual(snap.flow_map["flow_count"], 1)
        self.assertEqual(snap.flow_map["routes"][0]["businesses"][0]["flow_id"], str(2**64-1))
        client._handle_message(sock, tail)
        self.assertEqual(client.snapshot(None, None).flow_map["flow_count"], 1)
        client._handle_message(sock, _status(newer, "node-a"))
        self.assertEqual(client.snapshot(None, None).flow_map["flow_count"], 0)
        client._set(connected=False)
        self.assertEqual(client.snapshot(None, None).flow_map["state"], "disconnected")

    def test_dtls_service_and_flow_filter(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        request_id = _request_id(sock.outgoing)
        client._handle_message(sock, _topology(request_id))
        head = _status(request_id, "node-a")
        head.params["services"][0]["protocol"] = "dtls"
        head.params["relays"] = [dict(mode="single", service="ssh", protocol="dtls", uuid=1,
                                       consumer_peer="192.0.2.1:99", producer_peer="192.0.2.2:55")]
        client._handle_message(sock, head)
        client._handle_message(sock, _status(request_id, "node-b"))
        with patch.object(dashboard_module, "_client", client):
            http = dashboard_module.app.test_client()
            self.assertIn(b'<option value="dtls">DTLS</option>', http.get("/").data)
            for protocol, expected in (("dtls", 1), ("udp", 0)):
                response = http.get("/api/snapshot?flow_protocol=" + protocol)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json["flow_map"]["visible_route_count"], expected)

    def test_authenticated_devices_and_stale_status(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        message = _status(_request_id(sock.outgoing), "node-a")
        del message.params["revocation_version"]
        for version in (None, 0, 2**64):
            if version is not None:
                message.params["revocation_version"] = version
            with self.assertRaises(ValueError):
                client._handle_message(sock, message)
        message.params["revocation_version"] = 9
        agent = dict(fingerprint="a" * 64, role="consumer", id="phone-1", peer="127.0.0.1:1200", connected_at=100, expires_at=200 + 7 * 86400)
        del message.params["agents"]
        with self.assertRaises(ValueError):
            client._handle_message(sock, message)
        missing = agent.copy()
        del missing["fingerprint"]
        for invalid in [None, [missing], [dict(agent, role="dashboard")], [dict(agent, id="bad\n")], [dict(agent, expires_at=-1)],
                        [dict(agent, connected_at=True)], [dict(agent, expires_at=253402300800)],
                        [dict(agent, connected_at=-1)], [dict(agent, peer="")],
                        [dict(agent, fingerprint="bad")], [dict(agent, extra=1)]]:
            message.params["agents"] = invalid
            with self.assertRaises(ValueError):
                client._handle_message(sock, message)
        same_second = dict(agent, id="phone-2", expires_at=100)
        clock_skew = dict(agent, id="phone-3", expires_at=99)
        message.params["agents"] = [agent.copy(), same_second, clock_skew]
        client._handle_message(sock, message)
        message.params["agents"][0]["id"] = "changed"
        node = client.snapshot(None, None).nodes["node-a"]
        self.assertEqual(_node_snapshot(node, 200)["revocation_version"], "9")
        self.assertEqual(_node_snapshot(node, 200)["agents"], [
            dict(agent, remaining_days=7), dict(same_second, remaining_days=0),
            dict(clock_skew, remaining_days=0),
        ])
        client._set(connected=False)
        node = client.snapshot(None, None).nodes["node-a"]
        self.assertEqual(_node_snapshot(node, 200)["agents"], [])

    def test_status_requires_relays_without_committing_metrics(self) -> None:
        client = self.client
        sock = _Socket()
        client._poll_once(sock)
        message = _status(_request_id(sock.outgoing), "node-a")
        del message.params["relays"]
        with self.assertRaises(ValueError):
            client._handle_message(sock, message)
        self.assertEqual(client.snapshot(None, None).nodes, {})

    def test_poll_collects_a_complete_topology_snapshot(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        messages = _messages(bytes(sock.outgoing))
        self.assertEqual(
            [message.command for message in messages],
            ["server.cluster", "topology.query"],
        )
        topology_request = messages[1].params["request_id"]
        client._handle_message(sock, _status(topology_request, "stale-node"))
        self.assertIn("stale-node", client.snapshot(None, None).nodes)
        client._handle_message(sock, _topology(topology_request))
        topology = client.snapshot(None, None).topology
        self.assertIsNotNone(topology)
        self.assertEqual(topology.version, 7)
        self.assertTrue(all(node.available == .25 for node in topology.nodes))
        self.assertEqual({node.node_id for node in topology.nodes}, {"node-a", "node-b"})
        self.assertEqual(
            {(link.source, link.destination) for link in topology.links},
            {("node-a", "node-b"), ("node-b", "node-a")},
        )
        self.assertEqual(
            client._history_store.queue_history("node-a", None)[0][1:],
            (1, 2, 3),
        )
        self.assertNotIn("stale-node", client.snapshot(None, None).nodes)
        client._mark_session_connected("new-entry")
        self.assertIsNone(client.snapshot(None, None).topology)

    def test_topology_age_includes_request_and_assembly_time(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        with patch("proxy_client.time.monotonic", return_value=100.0):
            client._poll_once(sock)
        request = _request_id(sock.outgoing)
        message = _topology(request)
        message.params["created_age_ms"] = 0
        for node in message.params["nodes"]:
            node["report_age_ms"] = 14000
        with patch("proxy_client.time.monotonic", return_value=102.0):
            client._handle_message(sock, message)
        topology = client.snapshot(None, None).topology
        rendered = dashboard_module._topology_snapshot(topology, 102.0, True)
        self.assertEqual(rendered["age_s"], 2.0)
        self.assertFalse(rendered["stale"])
        self.assertTrue(all(not link["usable"] for link in rendered["links"]))
        self.assertTrue(all(node["control_queue_delay_us"] is None for node in rendered["nodes"]))
        self.assertTrue(all(node["available"] is None for node in rendered["nodes"]))
        self.assertAlmostEqual(rendered["links"][0]["quality_score"], 100 * math.exp(-0.25))
        self.assertFalse(dashboard_module._topology_snapshot(topology, 100.0, False)["links"][0]["usable"])
        self.assertTrue(dashboard_module._topology_snapshot(topology, 115.0, True)["stale"])

    def test_node_headroom_is_published_to_api_and_invalidated_on_expiry(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        with patch("proxy_client.time.monotonic", return_value=100.0):
            client._poll_once(sock)
            request = _request_id(sock.outgoing)
            client._handle_message(sock, _topology(request))
            for node in ("node-a", "node-b"):
                client._handle_message(sock, _status(request, node))
        with patch.object(dashboard_module, "_client", client), patch("dashboard.time.monotonic", return_value=101.0):
            response = dashboard_module.app.test_client().get("/api/snapshot")
        self.assertEqual(response.status_code, 200)
        self.assertTrue(all(node["available"] == .25 for node in response.json["topology"]["nodes"]))
        stations = response.json["flow_map"]["nodes"]
        self.assertEqual(len(stations), 2)
        self.assertTrue(all(node["available"] == .25 and node["connection_count"] == 0 for node in stations))
        self.assertIn('25%', response.json["flow_map"]["svg"])
        with patch.object(dashboard_module, "_client", client), patch("dashboard.time.monotonic", return_value=116.0):
            expired = dashboard_module.app.test_client().get("/api/snapshot").json
        self.assertTrue(all(node["available"] is None for node in expired["flow_map"]["nodes"]))
        self.assertNotIn('class="flow-capacity"', expired["flow_map"]["svg"])

    def test_headroom_validation_and_unknown_capacity(self) -> None:
        client = self.client
        sock = _Socket()
        for value in (-.1, 1.1, float("nan"), float("inf"), True, "0.5"):
            with self.subTest(value=value):
                sock.outgoing.clear()
                client._poll_once(sock)
                message = _topology(_request_id(sock.outgoing))
                message.params["nodes"][0]["available"] = value
                with self.assertRaises(ValueError):
                    client._handle_message(sock, message)
        sock.outgoing.clear()
        client._poll_once(sock)
        message = _topology(_request_id(sock.outgoing))
        message.params["nodes"][0]["available"] = None
        message.params["nodes"][1].pop("available")
        client._handle_message(sock, message)
        self.assertTrue(all(node.available is None for node in client.snapshot(None, None).topology.nodes))

    def test_expired_topology_request_or_snapshot_is_not_published(self) -> None:
        client = self.client
        sock = _Socket()
        for created_age, finish in ((0, 110.0), (14000, 101.0)):
            sock.outgoing.clear()
            with patch("proxy_client.time.monotonic", return_value=100.0):
                client._poll_once(sock)
            request = _request_id(sock.outgoing)
            message = _topology(request)
            message.params["created_age_ms"] = created_age
            with patch("proxy_client.time.monotonic", return_value=finish):
                client._handle_message(sock, message)
            self.assertIsNone(client.snapshot(None, None).topology)

    def test_topology_delayed_old_epoch_cannot_replace_new_epoch(self) -> None:
        client = self.client
        sock = _Socket()
        client._poll_once(sock)
        older = _request_id(sock.outgoing)
        sock.outgoing.clear()
        client._poll_once(sock)
        newer = _request_id(sock.outgoing)
        message = _topology(newer)
        message.params["epoch"] = 22
        client._handle_message(sock, message)
        client._handle_message(sock, _topology(older, version=999))
        self.assertEqual(client.snapshot(None, None).topology.epoch, 22)
        self.assertEqual(client.snapshot(None, None).topology.last_request_id, newer)

    def test_same_version_reply_advances_epoch_watermark(self) -> None:
        client = self.client
        sock = _Socket()
        requests = []
        for _ in range(3):
            sock.outgoing.clear()
            client._poll_once(sock)
            requests.append(_request_id(sock.outgoing))
        for request in (requests[0], requests[2]):
            message = _topology(request)
            message.params["epoch"] = 22
            client._handle_message(sock, message)
        client._handle_message(sock, _topology(requests[1], version=999))
        topology = client.snapshot(None, None).topology
        self.assertEqual(topology.epoch, 22)
        self.assertEqual(topology.last_request_id, requests[2])

    def test_rtt_pair_is_complete_or_unknown(self) -> None:
        client = self.client
        sock = _Socket()

        def report(**fields):
            sock.outgoing.clear()
            client._poll_once(sock)
            message = _topology(_request_id(sock.outgoing))
            first, second = message.params["links"]
            first.update({"mtu": 1300, "rtt_ms": 0.0, "jitter_ms": 0.0, **fields})
            second.update(rtt_ms=None, jitter_ms=None, age_ms=None, loss_rate=1.0,
                          quality={"cost": None, "confidence": 0.0, "usable": False})
            client._handle_message(sock, message)

        for invalid in (575, 1501):
            with self.assertRaises(ValueError):
                report(mtu=invalid)
        for field in ("rtt_ms", "jitter_ms"):
            with self.assertRaisesRegex(ValueError, "rtt_ms and jitter_ms"):
                report(**{field: None})
        report()
        topology = client.snapshot(None, None).topology
        rendered = dashboard_module._topology_snapshot(topology, time.monotonic(), True)
        self.assertEqual([link["mtu"] for link in rendered["links"]], [1300, None])
        self.assertEqual([(link["rtt_ms"], link["jitter_ms"]) for link in rendered["links"]],
                         [(0.0, 0.0), (None, None)])

    def test_quality_validation_aborts_request(self) -> None:
        client = self.client
        sock = _Socket()
        for quality in (
            {"cost": None, "confidence": 0.5, "usable": True},
            {"cost": 10.0, "confidence": 2.0, "usable": True},
            {"cost": 10.0, "confidence": 0.5, "usable": True, "score": 90.0},
        ):
            sock.outgoing.clear()
            client._poll_once(sock)
            request = _request_id(sock.outgoing)
            message = _topology(request)
            message.params["links"][0]["quality"] = quality
            with self.assertRaises(ValueError):
                client._handle_message(sock, message)
            client._handle_message(sock, _topology(request))
            self.assertIsNone(client.snapshot(None, None).topology)

    def test_topology_rejects_links_to_unknown_nodes(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        request = _messages(bytes(sock.outgoing))[1].params["request_id"]
        message = _topology(request)
        message.params["links"][0]["destination"] = "missing-node"
        with self.assertRaisesRegex(ValueError, "invalid node"):
            client._record_topology(message.params)

    def test_history_cursor_advances_after_the_last_allowed_late_reply(self):
        client, sock = self.client, _Socket()
        client._set(connected=True)
        cursor = None
        for now, oldest in [(100, 100), (102, 100), (104, 100), (106, 102)]:
            with patch("proxy_client.time.time", return_value=now):
                client._poll_once(sock)
            cursor = _history_cursor(client.snapshot(None, None), cursor)
            self.assertEqual(math.nextafter(cursor, math.inf), oldest)

    def test_topology_member_history_is_available_before_service_report(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        with patch("proxy_client.time.time", return_value=89.0):
            client._poll_once(sock)
        request_id = _request_id(sock.outgoing)
        with patch("proxy_client.time.time", return_value=90.0):
            client._handle_message(sock, _status(request_id, "node-a"))
        with patch("proxy_client.time.time", return_value=100.0):
            client._handle_message(
                sock, _topology(request_id)
            )

        http = dashboard_module.app.test_client()
        with (
            patch.object(dashboard_module, "_client", client),
            patch("dashboard.time.time", return_value=101.0),
        ):
            response = http.get("/api/snapshot")
        self.assertEqual(response.status_code, 200)
        data = response.json
        nodes = {node["node_id"]: node for node in data["nodes"]}
        self.assertEqual(set(nodes), {"node-a", "node-b"})
        pending = nodes["node-b"]
        self.assertIsNone(pending["uptime_s"])
        self.assertEqual(pending["service_traffic"], [])
        self.assertFalse(pending["connected"])
        self.assertEqual(pending["history"], [{"t": 100.0, "cqd": 1, "tcp_qd": 2, "udp_qd": 3}])
        self.assertEqual((data["connected_nodes"], data["total_nodes"]), (1, 2))
        cursor = data["history_cursor"]
        self.assertEqual(math.nextafter(cursor, math.inf), 89.0)
        self.assertEqual(nodes["node-a"]["traffic_history"]["ssh"][0]["t"], 89.0)
        self.assertEqual(nodes["node-a"]["service_traffic_updated"], 90.0)

        with patch("proxy_client.time.time", return_value=110.0):
            client._handle_message(sock, _status(request_id, "node-b"))
        with (
            patch.object(dashboard_module, "_client", client),
            patch("dashboard.time.time", return_value=111.0),
        ):
            replay = http.get(f"/api/snapshot?history_after={cursor}").json
            late = next(node for node in replay["nodes"] if node["node_id"] == "node-b")
            self.assertEqual(late["traffic_history"]["ssh"][0]["t"], 89.0)
            self.assertEqual(late["service_traffic_updated"], 110.0)
            data = http.get("/api/snapshot?history_after=100").json
        node = next(node for node in data["nodes"] if node["node_id"] == "node-b")
        self.assertEqual(node["uptime_s"], 1.234)
        self.assertEqual(node["service_traffic"][0]["service"], "ssh")
        self.assertTrue(node["connected"])
        self.assertEqual(node["history"], [])
        self.assertEqual(len(client.snapshot(None, None).nodes["node-b"].queue_history), 1)
        self.assertEqual((data["connected_nodes"], data["total_nodes"]), (2, 2))

        remaining = _topology(request_id, version=8)
        remaining.params["links"] = []
        remaining.params["nodes"] = remaining.params["nodes"][:1]
        client._handle_message(sock, remaining)
        self.assertEqual(set(client.snapshot(None, None).nodes), {"node-a"})

    def test_snapshot_reads_persisted_samples_before_client_start(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        client._handle_message(
            sock,
            _status(_request_id(sock.outgoing), "node-a"),
        )
        client._history_store.append_queue("node-a", 100.0, 11, 12, 13)
        client._history_store.append_traffic("node-a", 100.0, [("ssh", 15, 16)])

        snapshot = client.snapshot(None, None).nodes["node-a"]
        self.assertEqual(snapshot.queue_history[0].timestamp, 100.0)
        self.assertEqual(snapshot.traffic_history["ssh"][0].timestamp, 100.0)

    def test_status_requires_service_accessors(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        request_id = _request_id(sock.outgoing)
        with self.assertRaisesRegex(ValueError, "service accessors must be an object"):
            client._handle_message(
                sock, _without_accessors(_status(request_id, "node-a"))
            )
        self.assertNotIn("node-a", client.snapshot(None, None).nodes)

    def test_fragmented_status_is_published_only_after_assembly(self) -> None:
        client = self.client
        sock = _Socket()
        client._mark_session_connected("node-a")
        client._poll_once(sock)
        message = _status(_request_id(sock.outgoing), "node-a")
        message.params["services"][0]["accessors"] = {"x" * 150000: 1}
        frames = pack_frame(message)
        buf = bytearray()
        progress = 0
        for offset in range(0, len(frames), 4096):
            self.assertNotIn("node-a", client._nodes)
            buf.extend(frames[offset:offset + 4096])
            progress += client._consume_frames(sock, buf)
        self.assertEqual(progress, 3)  # Only complete fragments refresh the idle deadline.
        node = client.snapshot(None, None).nodes["node-a"]
        self.assertEqual(node.service_traffic["ssh"].accessors, {"x" * 150000: 1})
        self.assertEqual(len(node.traffic_history["ssh"]), 1)

    def test_duplicate_and_older_reports_are_ignored(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        first = _request_id(sock.outgoing)
        client._handle_message(sock, _status(first, "node-a", 1))
        sock.outgoing.clear()
        client._poll_once(sock)
        second = _request_id(sock.outgoing)
        client._handle_message(sock, _status(second, "node-a", 2))
        client._handle_message(sock, _status(second, "node-a", 99))
        client._handle_message(sock, _status(first, "node-a", 98))
        snapshot = client.snapshot(None, None)
        self.assertEqual(snapshot.nodes["node-a"].uptime_ms, 2)

    def test_recent_late_report_is_accepted_until_a_newer_report_exists(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        first = _request_id(sock.outgoing)
        for _ in range(2):
            sock.outgoing.clear()
            client._poll_once(sock)
        client._handle_message(sock, _status(first, "node-a", 7))
        snapshot = client.snapshot(None, None)
        self.assertTrue(snapshot.nodes["node-a"].connected)
        self.assertEqual(snapshot.nodes["node-a"].uptime_ms, 7)

    def test_three_missed_rounds_mark_node_offline_until_next_report(self) -> None:
        client = self.client
        sock = _Socket()
        client._set(connected=True)
        client._poll_once(sock)
        client._handle_message(sock, _status(_request_id(sock.outgoing), "node-a"))
        for _ in range(2):
            sock.outgoing.clear()
            client._poll_once(sock)
        self.assertTrue(client.snapshot(None, None).nodes["node-a"].connected)
        sock.outgoing.clear()
        client._poll_once(sock)
        latest = _request_id(sock.outgoing)
        self.assertFalse(client.snapshot(None, None).nodes["node-a"].connected)
        client._handle_message(sock, _status(latest, "node-a"))
        self.assertTrue(client.snapshot(None, None).nodes["node-a"].connected)
        client._set(connected=False, last_error="entry disconnected")
        self.assertFalse(client.snapshot(None, None).nodes["node-a"].connected)
        client._mark_session_connected("entry")
        self.assertFalse(client.snapshot(None, None).nodes["node-a"].connected)
        sock.outgoing.clear()
        client._poll_once(sock)
        client._handle_message(sock, _status(_request_id(sock.outgoing), "node-a"))
        self.assertTrue(client.snapshot(None, None).nodes["node-a"].connected)


class CollectorStopTest(unittest.TestCase):
    def test_stop_waits_for_pending_tls_handshake_before_releasing_history(self):
        data = Path(__file__).resolve().parents[1] / "test" / "data"
        with tempfile.TemporaryDirectory() as directory, socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(3)
            store = HistoryStore(Path(directory) / "history.sqlite3")
            client = ProxyControlClient(
                host="127.0.0.1", port=listener.getsockname()[1],
                ca_file=str(data / "tls_channel_test_ca.pem"),
                cert_file=str(data / "tls_channel_test_client.pem"),
                key_file=str(data / "tls_channel_test_client.key"),
                history_store=store, handshake_timeout=3,
            )
            client.start()
            peer, _ = listener.accept()
            try:
                client.stop()
                self.assertFalse(client._thread.is_alive(), "stop returned with an active database user")
            finally:
                peer.close()
                client.stop()
                store.close()


if __name__ == "__main__":
    unittest.main()
