"""Flask dashboard server for the proxy control-channel client.

Serves a single-page cluster dashboard that periodically fetches /api/snapshot
and renders Node health, per-node charts, and cluster-wide services.
One ProxyControlClient runs on a background thread; Waitress serves
HTTP requests in a single process, listening only on 127.0.0.1.

Usage:
    python3 dashboard/dashboard.py /path/to/dashboard.json
"""

from __future__ import annotations

import argparse
from concurrent.futures import TimeoutError as FutureTimeout
from contextlib import ExitStack
import errno
import gzip
import hashlib
import hmac
import json
import math
import re
import signal
import shutil
import ssl
import subprocess
from datetime import datetime, timezone
from cryptography import x509
import sys
import time
import tempfile
import threading
from pathlib import Path

from flask import Flask, abort, jsonify, render_template, request
from markupsafe import Markup

# Keep sibling modules importable regardless of the current working directory.
DASHBOARD_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(DASHBOARD_DIR))

from history_store import HistoryStore, IncompatibleHistory, MAX_HISTORY_SECONDS  # noqa: E402
from flow_map import RELAY_PROTOCOLS, FlowMapRenderer  # noqa: E402
from ip_location import IpLocationCache, PENDING_LOCATION  # noqa: E402
from proxy_client import control_context, DeviceMismatch, ProxyControlClient, Snapshot  # noqa: E402
from proxy_protocol import valid_device_id  # noqa: E402
from service_runtime import RequestDrain  # noqa: E402
import upgrade  # noqa: E402

app = Flask(__name__, template_folder="templates", static_folder=None)
_client: ProxyControlClient | None = None
_upgrade = None
_upload = threading.Lock()
_build = {}
_flow_renderer = FlowMapRenderer()
_location_cache: IpLocationCache | None = None
_location_fallback = PENDING_LOCATION
MAX_HISTORY_RANGE_SECONDS = MAX_HISTORY_SECONDS
GZIP_MINIMUM_SIZE = 512
GZIP_MIMETYPES = {
    "application/json",
    "application/javascript",
    "image/svg+xml",
    "text/css",
    "text/html",
    "text/javascript",
}


@app.after_request
def gzip_response(response):
    """Compress browser-facing text responses without another dependency."""
    response.headers["X-Frame-Options"] = "DENY"
    response.vary.add("Accept-Encoding")
    if (
        request.method == "HEAD"
        or response.status_code < 200
        or response.status_code in (204, 304)
        or response.direct_passthrough
        or response.headers.get("Content-Encoding")
        or response.mimetype not in GZIP_MIMETYPES
        or request.accept_encodings["gzip"] <= 0
    ):
        return response

    data = response.get_data()
    if len(data) < GZIP_MINIMUM_SIZE:
        return response
    compressed = gzip.compress(data, compresslevel=5, mtime=0)
    if len(compressed) >= len(data):
        return response
    response.set_data(compressed)
    response.headers["Content-Encoding"] = "gzip"
    response.headers["Content-Length"] = str(len(compressed))
    return response


def _template_asset(name: str) -> Markup:
    return Markup((DASHBOARD_DIR / "templates" / name).read_text(encoding="utf-8"))


@app.route("/")
def index():
    return render_template(
        "dashboard.html",
        relay_protocols=RELAY_PROTOCOLS,
        dashboard_css=_template_asset("dashboard.css"),
        flow_lanes_js=_template_asset("flow_lanes.js"),
        dashboard_js=_template_asset("dashboard.js"),
        upgrades_enabled=_upgrade is not None,
    )


@app.route("/api/upgrade", methods=["GET", "POST"])
def api_upgrade():
    manager = _upgrade
    if not manager:
        abort(404)
    if not re.fullmatch(r"(127\.0\.0\.1|localhost|\[::1\])(:[0-9]+)?", request.host):
        abort(403)
    if request.method == "GET":
        return jsonify(manager.status() | _build), 200, {"Cache-Control": "no-store"}
    operator = request.headers.get("X-Upgrade-Operator", "")
    token = request.headers.get("Authorization", "")
    expected = manager.settings["operators"].get(operator, "")
    if (request.headers.get("Origin") != request.host_url.rstrip("/")
            or not token.startswith("Bearer ") or len(token) < 39 or not expected
            or not hmac.compare_digest(expected, hashlib.sha256(token[7:].encode()).hexdigest())
            or manager.error or not manager.ready.is_set() or not manager.view()["admin"]):
        abort(403)
    action = request.args.get("action")
    if action not in ("prepare", "confirm", "cancel", "resume", "rollback", "remove", "resolve"):
        abort(400)
    archive = None
    if action == "prepare":
        if request.mimetype != "application/octet-stream" or not 0 < (request.content_length or 0) <= upgrade.wire.MAX_BYTES:
            abort(400)
        if not _upload.acquire(False):
            abort(409)
        try:
            # The upload and unpacked files coexist with the two SQLite databases.
            size = request.content_length
            if shutil.disk_usage(manager.root).free < 2 * size + 64 * 1024**2:
                raise OSError(errno.ENOSPC, "insufficient upload space")
            with tempfile.NamedTemporaryFile(dir=manager.root, prefix=".upgrade-upload-", delete=False) as f:
                archive = Path(f.name)
                received = 0
                while block := request.stream.read(upgrade.wire.BLOCK):
                    received += len(block)
                    if received > size:
                        abort(413)
                    f.write(block)
                if received != size:
                    abort(400)
        except Exception as exc:
            if archive:
                archive.unlink(missing_ok=True)
            _upload.release()
            if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
                return jsonify(error="Insufficient disk space for upgrade"), 507
            raise
    elif not request.is_json:
        abort(400)
    future = manager.submit(action, operator, request.args.get("run"), archive,
                            request.args.get("accept_missing_baseline") == "yes", request.args.get("node"))
    if archive:
        future.add_done_callback(lambda _: _upload.release())
        return jsonify(accepted=True), 202
    try:
        future.result(timeout=2)
    except FutureTimeout:
        return jsonify(accepted=True), 202
    except (ValueError, KeyError, TypeError, OSError, upgrade.tarfile.TarError) as exc:
        return jsonify(error=str(exc)[:300]), 409
    return jsonify(accepted=True), 202


def _normalize_fingerprint(value):
    if not isinstance(value, str):
        return None
    match = re.fullmatch(
        r"(?:sha256(?: fingerprint)?=)?([a-f0-9]{64}|(?:[a-f0-9]{2}:){31}[a-f0-9]{2})",
        value.strip(), re.IGNORECASE | re.ASCII,
    )
    return match[1].replace(":", "").lower() if match else None


@app.route("/api/revocations", methods=["GET", "POST"])
def api_revocations():
    # No browser accounts. Access is restricted at the TLS publisher, before HTTP.
    if not re.fullmatch(r"(127\.0\.0\.1|localhost|\[::1\])(:[0-9]+)?", request.host):
        return jsonify(error="Use the local Dashboard address."), 403
    edit = None
    if request.method == "POST":
        if request.headers.get("Origin") != request.host_url.rstrip("/") or not request.is_json:
            return jsonify(error="Use a same-origin JSON request."), 403
        if not request.content_length or request.content_length > 1024:
            return jsonify(error="Expected a JSON request of at most 1024 bytes."), 400
        edit = request.get_json(silent=True)
        if not isinstance(edit, dict) or set(edit) - {"device_id"} != {"action", "value", "version"}:
            return jsonify(error="Expected action, value and version."), 400
        action, value, version = edit["action"], edit["value"], edit["version"]
        if action not in ("disable", "enable", "revoke", "unrevoke"):
            return jsonify(error="Unknown device or certificate action."), 400
        if not isinstance(version, str) or not re.fullmatch(r"[1-9][0-9]{0,19}", version) or int(version) >= 2**64:
            return jsonify(error="Invalid policy version. Refresh the list."), 400
        if "device_id" in edit and (action != "revoke" or not valid_device_id(edit["device_id"])):
            return jsonify(error="Only certificate revocation accepts a device ID. Check the ID and try again."), 400
        if action in ("disable", "enable"):
            if not valid_device_id(value):
                return jsonify(error="Enter a 1–64 character device ID starting with a letter or digit. Allowed punctuation is . _ -"), 400
        else:
            edit["value"] = _normalize_fingerprint(value)
            if edit["value"] is None:
                return jsonify(error="Enter a SHA-256 fingerprint as 64 hex digits or 32 colon-separated bytes."), 400
        edit["version"] = int(version)
    assert _client
    try:
        result = _client.revocations(edit)
    except PermissionError:
        return jsonify(error="Management requires the configured Dashboard on the local Master."), 403
    except DeviceMismatch as error:
        return jsonify(error=str(error)), 400
    except ValueError:
        return jsonify(error="Master returned an invalid revocation response."), 502
    except (OSError, EOFError, FutureTimeout):
        return jsonify(error="Connection interrupted. Refresh to check the current Master policy."), 503
    policy = dict(result["policy"], version=str(result["policy"]["version"]))
    response = jsonify(policy=policy, error=result.get("error"))
    response.headers["Cache-Control"] = "no-store"
    if result.get("error_code") == "storage":
        return response, 503
    return response, 409 if "error" in result else 200


@app.route("/api/snapshot")
def api_snapshot():
    assert _client
    flow_service = request.args.get("flow_service", "")
    flow_protocol = request.args.get("flow_protocol", "")
    if len(flow_service) > 64 or (flow_protocol and flow_protocol not in RELAY_PROTOCOLS):
        abort(400, description="Invalid Flow map filter")
    now = time.time()
    history_after = _history_after()
    queue_until = _history_until("queue_until", now)
    traffic_until = _history_until("bandwidth_until", now)
    queue_since = max(now - MAX_HISTORY_RANGE_SECONDS, _history_since("queue_range", queue_until))
    traffic_since = max(now - MAX_HISTORY_RANGE_SECONDS, _history_since("bandwidth_range", traffic_until))
    if history_after is not None:
        # HistoryStore uses an inclusive lower bound. Move to the next
        # representable float so an incremental request is strictly newer
        # than the cursor returned to the browser.
        incremental_since = math.nextafter(history_after, math.inf)
        queue_since = max(queue_since, incremental_since)
        traffic_since = max(traffic_since, incremental_since)
    bounds = {}
    if "queue_until" in request.args:
        bounds["queue_until"] = queue_until
    if "bandwidth_until" in request.args:
        bounds["traffic_until"] = traffic_until
    snap = _client.snapshot(queue_since, traffic_since, **bounds)
    topology = _topology_snapshot(snap.topology, time.monotonic(), snap.connected)
    flow_map = _flow_renderer.render(snap.flow_map, flow_service, flow_protocol, topology=topology,
                                     centerlines=request.args.get("flow_centerlines") == "1")
    nodes = [_node_snapshot(node, now) for node in snap.nodes.values()]
    nodes.sort(key=lambda node: node["node_id"])
    send_events = request.args.get("include_events") != "0" and request.args.get("journal_version") != snap.journal_version
    response = jsonify(
        {
            "now": now,
            "poll_interval": _client.poll_interval,
            "history_mode": "delta" if history_after is not None else "full",
            "history_cursor": _history_cursor(snap, history_after),
            "connected_nodes": sum(node.connected for node in snap.nodes.values()),
            "total_nodes": len(snap.nodes),
            "nodes": nodes,
            "journal_version": snap.journal_version,
            "events": snap.journal if send_events else None,
            "entry_connected": snap.connected,
            "dashboard_admin": snap.dashboard_admin,
            "entry_connecting": snap.connecting,
            "entry_node_id": snap.entry_node_id,
            "entry_peer": snap.peer,
            "entry_error": snap.last_error,
            "topology": topology,
            "flow_map": flow_map,
        }
    )
    response.headers["Cache-Control"] = "no-store"
    return response


def _node_snapshot(snap, now: float) -> dict:
    history = [
        {
            "t": sample.timestamp,
            "cqd": sample.control_queue_delay_us,
            "tcp_qd": sample.transfer_tcp_queue_delay_us,
            "udp_qd": sample.transfer_udp_queue_delay_us,
        }
        for sample in snap.queue_history
    ]
    service_traffic = sorted(
        (
            {
                "service": tr.service,
                "protocol": tr.protocol,
                "rx_bytes": tr.rx_bytes,
                "tx_bytes": tr.tx_bytes,
                "rx_bytes_per_second": tr.rx_bytes_per_second,
                "tx_bytes_per_second": tr.tx_bytes_per_second,
                "accessors": tr.accessors,
                "accessor_locations": {
                    endpoint: (
                        _location_cache.location_for_endpoint(endpoint)
                        if _location_cache is not None
                        else _location_fallback
                    )
                    for endpoint in tr.accessors
                },
            }
            for tr in snap.service_traffic.values()
        ),
        key=lambda service: (service["service"], service["protocol"]),
    )
    traffic_history = {
        name: [
            {
                "t": pt.timestamp,
                "rx_bps": pt.rx_bytes_per_second,
                "tx_bps": pt.tx_bytes_per_second,
            }
            for pt in points
        ]
        for name, points in snap.traffic_history.items()
    }
    report_age = (
        now - snap.service_traffic_updated if snap.service_traffic_updated else None
    )
    return {
        "key": snap.node_id,
        "node_id": snap.node_id,
        "revocation_version": str(snap.revocation_version) if snap.revocation_version else None,
        "connected": snap.connected,
        "connecting": False,
        "last_error": snap.last_error,
        "journal_dropped": snap.journal_dropped if snap.journal_cursor is not None else None,
        "uptime_s": None if snap.uptime_ms is None else snap.uptime_ms / 1000.0,
        "report_age_s": report_age,
        "agents": [
            {**agent, "remaining_days": math.ceil((agent["expires_at"] - now) / 86400)}
            for agent in snap.agents
        ] if snap.connected else [],
        "service_traffic": service_traffic,
        "service_traffic_updated": snap.service_traffic_updated,
        "service_traffic_age_s": report_age,
        "traffic_history": traffic_history,
        "history": history,
    }


def _topology_snapshot(snap, now: float, connected: bool) -> dict | None:
    if snap is None:
        return None
    age_s = max(0.0, now - snap.created_at)
    stale = not connected or age_s >= 15.0
    reporting_nodes = {
        node.node_id for node in snap.nodes
        if node.report_age_ms is not None and node.report_age_ms / 1000.0 + age_s < 15.0
    }
    return {
        "epoch": snap.epoch,
        "version": snap.version,
        "age_s": age_s,
        "stale": stale,
        "nodes": [
            {
                "node_id": node.node_id,
                "address": node.address,
                "report_age_s": (
                    None
                    if node.report_age_ms is None
                    else node.report_age_ms / 1000.0 + age_s
                ),
                "control_queue_delay_us": node.control_queue_delay_us if node.node_id in reporting_nodes and not stale else None,
                "transfer_tcp_queue_delay_us": node.transfer_tcp_queue_delay_us if node.node_id in reporting_nodes and not stale else None,
                "transfer_udp_queue_delay_us": node.transfer_udp_queue_delay_us if node.node_id in reporting_nodes and not stale else None,
                "available": node.available if node.node_id in reporting_nodes and not stale else None,
            }
            for node in snap.nodes
        ],
        "links": [
            {
                "source": link.source,
                "destination": link.destination,
                "rtt_ms": link.rtt.mean_ms if link.rtt else None,
                "jitter_ms": link.rtt.jitter_ms if link.rtt else None,
                "mtu": link.mtu,
                "loss_rate": link.loss_rate,
                "transmitted": link.transmitted,
                "received": link.received,
                "completed": link.completed,
                "quality_cost": link.quality_cost,
                "quality_score": None if link.quality_cost is None else 100.0 * math.exp(-link.quality_cost / 100.0),
                "confidence": link.confidence,
                "usable": (
                    link.usable and not stale and link.source in reporting_nodes
                    and link.age_ms is not None and link.age_ms / 1000.0 + age_s < 45.0
                ),
                "age_s": None if link.age_ms is None else link.age_ms / 1000.0 + age_s,
            }
            for link in snap.links
        ],
    }


def _format_endpoint(address: str, port: int) -> str:
    return f"[{address}]:{port}" if ":" in address else f"{address}:{port}"


@app.route("/api/health")
def api_health():
    assert _client
    return jsonify(_client.health())


def _history_until(parameter: str, now: float) -> float:
    value = request.args.get(parameter)
    if value is None:
        return now
    try:
        timestamp = float(value)
        if not math.isfinite(timestamp) or not now - MAX_HISTORY_RANGE_SECONDS <= timestamp <= now:
            raise ValueError
    except (OverflowError, ValueError):
        abort(400, description=f"{parameter} must be a finite timestamp within the last seven days")
    return timestamp


def _history_since(parameter: str, now: float) -> float:
    value = request.args.get(parameter, "60")
    if value == "all":
        return now - MAX_HISTORY_RANGE_SECONDS
    try:
        seconds = float(value)
        if not math.isfinite(seconds) or seconds <= 0 or seconds > MAX_HISTORY_RANGE_SECONDS:
            raise ValueError
    except (OverflowError, ValueError):
        abort(400, description=f"{parameter} must be a finite number in (0, 604800] or 'all'")
    return now - seconds


def _history_after() -> float | None:
    value = request.args.get("history_after")
    if value is None:
        return None
    try:
        timestamp = float(value)
        if not math.isfinite(timestamp) or timestamp < 0:
            raise ValueError
    except (OverflowError, ValueError):
        abort(400, description="history_after must be a finite non-negative timestamp")
    return timestamp


def _history_cursor(snap: Snapshot, previous: float | None) -> float | None:
    """Keep the oldest open round inclusive so late replies still reach the browser."""
    if snap.oldest_open_round is not None:
        return math.nextafter(snap.oldest_open_round, 0.0)
    timestamps = [] if previous is None else [previous]
    if snap.topology is not None:
        timestamps.append(snap.topology.received_at)
    for node in snap.nodes.values():
        if node.service_traffic_updated:
            timestamps.append(node.service_traffic_updated)
    return max(timestamps, default=None)


def _load_agent_config(path: Path) -> dict:
    def unique_fields(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"Duplicate JSON key {key!r}")
            result[key] = value
        return result

    with path.open("r", encoding="utf-8") as stream:
        root = json.load(stream, object_pairs_hook=unique_fields)

    def fields(obj, name, required, optional=()):
        if not isinstance(obj, dict):
            raise ValueError(f"{name} must be an object")
        for field in required:
            if field not in obj:
                raise ValueError(f"missing {name}.{field}")
        for field in obj.keys() - set(required) - set(optional):
            raise ValueError(f"unknown field {name}.{field}")

    # Agent-format files may also contain settings unused by the Dashboard.
    fields(root, "root", ("server", "certificate"),
           ("channel", "log", "network_label", "routing", "relay", "reconnect", "services", "forwards"))
    server = root["server"]
    certificate = root["certificate"]
    channel = root.get("channel", {})
    fields(server, "server", ("host", "port"), ("connect_timeout_ms",))
    fields(certificate, "certificate", ("ca_file", "certificate_chain", "private_key"),
           ("server_name", "business_ca_file", "revoked_file"))
    fields(channel, "channel", (), ("handshake_timeout_ms", "disconnect_timeout_ms", "heartbeat_interval_ms",
                                    "heartbeat_timeout_ms", "max_queued_messages"))

    def text(obj, key):
        value = obj.get(key, "")
        if not isinstance(value, str) or (key != "server_name" and not value) or "\0" in value:
            raise ValueError(f"invalid string for {key}")
        return value

    def number(obj, key, limit=3600000):
        value = obj.get(key, 5000)
        if type(value) is not int or not 1 <= value <= limit:
            raise ValueError(f"{key}={value!r} must be an integer in [1, {limit}]")
        return value

    return {
        "host": text(server, "host"),
        "port": number(server, "port", 65535),
        "ca_file": str(path.parent / text(certificate, "ca_file")),
        "cert_file": str(path.parent / text(certificate, "certificate_chain")),
        "key_file": str(path.parent / text(certificate, "private_key")),
        "server_name": text(certificate, "server_name"),
        "connect_timeout": number(server, "connect_timeout_ms") / 1000,
        "handshake_timeout": number(channel, "handshake_timeout_ms") / 1000,
    }


def _version() -> str:
    installed = DASHBOARD_DIR / "VERSION"
    try:
        if installed.is_file():
            return installed.read_text().strip() or "unknown"
        project = (DASHBOARD_DIR.parent / "CMakeLists.txt").read_text()
    except (OSError, UnicodeError):
        return "unknown"
    match = re.search(r"project\(relayweave\s+VERSION\s+([\d.]+)", project)
    return match.group(1) if match else "unknown"


def _check_credentials(config: dict) -> tuple[ssl.SSLContext, str]:
    ctx = control_context(config["ca_file"], config["cert_file"], config["key_file"])
    cert = Path(config["cert_file"])
    leaf = x509.load_pem_x509_certificate(cert.read_bytes())
    now = datetime.now(timezone.utc)

    def remaining(item):
        if hasattr(item, "not_valid_after_utc"):
            start, end = item.not_valid_before_utc, item.not_valid_after_utc
        else:
            start = item.not_valid_before.replace(tzinfo=timezone.utc)
            end = item.not_valid_after.replace(tzinfo=timezone.utc)
        return (end - now).days if start <= now < end else None

    server_cas = set(ctx.get_ca_certs(binary_form=True))
    ca_days = [days for der in server_cas if (days := remaining(x509.load_der_x509_certificate(der))) is not None]
    if not ca_days:
        raise ValueError("ca_file contains no currently valid Server CA")
    days = remaining(leaf)
    if days is None:
        raise ValueError("Dashboard certificate expired or not yet valid")
    extensions = leaf.extensions
    san = extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    prefix = "urn:relayweave:dashboard:"
    if len(san) != 1 or not isinstance(san[0], x509.UniformResourceIdentifier) or not san[0].value.startswith(prefix):
        raise ValueError("expected a single dashboard device SAN URI")
    device = san[0].value[len(prefix):]
    if not valid_device_id(device):
        raise ValueError("invalid Dashboard device ID")
    try:
        is_ca = extensions.get_extension_for_class(x509.BasicConstraints).value.ca
    except x509.ExtensionNotFound:
        is_ca = False
    usage = extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    if is_ca or x509.oid.ExtendedKeyUsageOID.CLIENT_AUTH not in usage:
        raise ValueError("expected a clientAuth leaf certificate")
    client_ca = cert.with_name("client-ca.pem")
    chain = "not checked (no local client-ca.pem)"
    if client_ca.exists():
        issuers = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        issuers.load_verify_locations(str(client_ca))
        if server_cas.intersection(issuers.get_ca_certs(binary_form=True)):
            raise ValueError("Server and Client CAs must be distinct, check ca_file and client-ca.pem")
        try:
            result = subprocess.run(["openssl", "verify", "-purpose", "sslclient", "-no-CApath", "-no-CAstore",
                                     "-CAfile", str(client_ca), "-untrusted", str(cert), str(cert)],
                                    capture_output=True, text=True)
        except FileNotFoundError as error:
            raise ValueError("openssl CLI not found in PATH, required to verify client-ca.pem") from error
        if result.returncode:
            raise ValueError(f"client-ca.pem verification failed: {result.stderr}")
        chain = "verified"
    return ctx, (f"role=dashboard device={device} entry={_format_endpoint(config['host'], config['port'])} leaf_days={days} "
                 f"server_ca_days={min(ca_days)} revocations=remote client_chain={chain}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Proxy cluster dashboard", allow_abbrev=False)
    parser.add_argument("--version", action="version", version=f"RelayWeave Dashboard {_version()}")
    parser.add_argument("--upgrade-config", type=Path, help="explicit path to upgrade.json")
    parser.add_argument("--check-config", action="store_true", help="validate without connecting or opening SQLite")
    parser.add_argument(
        "config", type=Path, help="dashboard entry-node JSON (Agent format also accepted)"
    )
    parser.add_argument(
        "--poll-interval", type=float, default=2.0, help="seconds between dashboard queries"
    )
    parser.add_argument(
        "--database",
        type=Path,
        default=DASHBOARD_DIR / "dashboard.sqlite3",
        help="SQLite history database",
    )
    parser.add_argument(
        "--max-db-bytes",
        type=int,
        default=50 * 1024 * 1024,
        help="history DB size cap in bytes; oldest samples roll off when exceeded (default: 50 MiB)",
    )
    parser.add_argument("--disable-ip-lookup", action="store_true", help="disable all external IP location requests")
    parser.add_argument("--http-port", type=int, default=5000, help="dashboard HTTP port")
    args = parser.parse_args()
    if not math.isfinite(args.poll_interval) or not 0 < args.poll_interval <= 3600:
        parser.error("--poll-interval must be a finite number in (0, 3600]")
    if not 1 <= args.http_port <= 65535:
        parser.error("--http-port must be in [1, 65535]")
    if args.max_db_bytes <= 0:
        parser.error("--max-db-bytes must be positive")
    config_path = args.config.resolve()
    try:
        config = _load_agent_config(config_path)
        context, summary = _check_credentials(config)
        settings_path = args.upgrade_config or config_path.with_name("upgrade.json")
        settings = upgrade.load_settings(settings_path) if args.upgrade_config or settings_path.exists() else None
    except (OSError, KeyError, TypeError, ValueError, x509.ExtensionNotFound, x509.DuplicateExtension) as error:
        print(f"[FAIL] failed to load {config_path}: {error}", file=sys.stderr)
        return 78
    if args.check_config:
        print(f"Dashboard http=127.0.0.1:{args.http_port} {summary}")
        return 0

    global _client, _location_cache, _location_fallback, _upgrade, _build
    _build = {"dashboard_version": _version(), "dashboard_build": upgrade.wire.digest(Path(__file__))}
    previous_sigterm = signal.signal(signal.SIGTERM, _request_shutdown)
    try:
        with ExitStack() as cleanup:
            history_store = HistoryStore(args.database.resolve(), max_bytes=args.max_db_bytes)
            cleanup.callback(history_store.close)
            if args.disable_ip_lookup:
                _location_cache = None
                _location_fallback = {"label": "🌐 ---", "title": "Location lookup disabled"}
            else:
                _location_fallback = PENDING_LOCATION
                _location_cache = IpLocationCache(history_store)
                cleanup.callback(_location_cache.close)
            _client = ProxyControlClient(
                poll_interval=args.poll_interval,
                history_store=history_store,
                initial_context=context,
                **config,
            )
            cleanup.callback(_client.stop)
            if settings:
                _upgrade = upgrade.Manager(settings, config["ca_file"], args.database.resolve().parent,
                                             _client.deployment_view).start()
                cleanup.callback(_upgrade.close)
            requests = RequestDrain(app)
            cleanup.callback(requests.close)
            _client.start()
            print(f"[dashboard] connecting to {_format_endpoint(_client.host, _client.port)} (TLS name={_client.server_name})",
                  flush=True)
            print(f"[dashboard] serving http://127.0.0.1:{args.http_port}/", flush=True)
            try:
                from waitress import serve
                # Waitress rejects lengths greater than or equal to its limit.
                serve(requests, host="127.0.0.1", port=args.http_port, max_request_body_size=upgrade.wire.MAX_BYTES + 1)
            except KeyboardInterrupt:
                pass
    except IncompatibleHistory as error:
        print(f"[FAIL] {error}", file=sys.stderr)
        return 78
    except KeyboardInterrupt:
        pass
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)
    return 0


def _request_shutdown(_signum, _frame) -> None:
    # Waitress treats KeyboardInterrupt as a request to stop its worker pool.
    # Ignore another SIGTERM while collectors and SQLite finish shutting down.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    raise KeyboardInterrupt


if __name__ == "__main__":
    raise SystemExit(main())
