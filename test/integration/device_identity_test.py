"""Real control and business sessions with distinct certificates, live revocation and expiry."""
import hashlib
import json
from contextlib import ExitStack
from pathlib import Path
import select
import socket
import ssl
import subprocess
import sys
import tempfile
import time

from control_fixture import control_socket, exchange, send, tls_context, update

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "test/data"
HOST = "127.0.0.1"
sys.path.insert(0, str(ROOT / "test/node"))
from node_process_test import configuration, reserve


def wait_for(check, seconds=10):
    until = time.monotonic() + seconds
    while not check():
        if time.monotonic() > until:
            raise TimeoutError("Expected process state not reached")
        time.sleep(.05)


def short_lived_certificate(tmp):
    # The OpenSSL ca command also supports an absolute end date on older CLI releases.
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=tmp, check=True, stdout=subprocess.DEVNULL)

    (tmp / "index").touch()
    (tmp / "serial").write_text("01\n")
    (tmp / "ca.conf").write_text("""[ca]
default_ca=issuer
[issuer]
database=index
serial=serial
new_certs_dir=.
certificate=ca.pem
private_key=ca.key
default_md=sha256
policy=subject
x509_extensions=leaf
[subject]
commonName=supplied
[leaf]
basicConstraints=critical,CA:false
extendedKeyUsage=clientAuth
subjectAltName=URI:urn:relayweave:consumer:short
""")
    for name, args in (("ca", ["-x509", "-days", "1"]), ("short", [])):
        openssl("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
                "-subj", "/CN=" + name, "-keyout", name + ".key", "-out", name + ".pem", *args)
    deadline = int(time.time()) + 12
    openssl("ca", "-batch", "-config", "ca.conf", "-in", "short.pem", "-out", "short.pem.crt",
            "-notext", "-enddate", time.strftime("%Y%m%d%H%M%SZ", time.gmtime(deadline)))
    (tmp / "short.pem.crt").replace(tmp / "short.pem")
    (tmp / "trust.pem").write_bytes((tmp / "ca.pem").read_bytes() +
                                     (DATA / "tls_channel_test_client_ca.pem").read_bytes())
    return deadline


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def check_closed(*sockets):
    for sock in sockets:
        try:
            assert not sock.recv(1), "Unexpected data before disconnect"
        except ConnectionResetError:
            pass


def exercise(tmp, stack, node_bin, agent_bin):
    def launch(name, binary, config):
        path = tmp / (name + ".json")
        path.write_text(json.dumps(config))
        log = stack.enter_context((tmp / (name + ".log")).open("w"))
        proc = subprocess.Popen([binary, path], cwd=tmp, stdout=log, stderr=subprocess.STDOUT)
        stack.callback(stop, proc)
        return proc

    def log_count(name, marker):
        return (tmp / (name + ".log")).read_text().count(marker)

    def wait_log(name, marker, previous=0):
        wait_for(lambda: log_count(name, marker) > previous)

    def synced(name, version):
        wait_for(lambda: json.loads((tmp / name).read_text())["version"] == version)

    listener = reserve(stack, socket.SOCK_STREAM)
    listener.listen()
    udp_target = reserve(stack, socket.SOCK_DGRAM)
    udp_target.settimeout(4)
    denied_services = {"phone": ("omitted", "empty"), "other": ("private", "empty")}
    with ExitStack() as reservations:
        node = configuration(DATA, reservations)
        slave = configuration(DATA, reservations)
        ports = {name: reserve(reservations, socket.SOCK_STREAM).getsockname()[1]
                 for name in ("phone", "other", "short", "wrong")}
        udp_ports = {name: reserve(reservations, socket.SOCK_DGRAM).getsockname()[1]
                     for name in ("phone", "other")}
        denied_ports = {
            (name, service): (reserve(reservations, socket.SOCK_STREAM).getsockname()[1],
                              reserve(reservations, socket.SOCK_DGRAM).getsockname()[1])
            for name, services in denied_services.items() for service in services
        }
    for name in ("node", "producer", "other", "slave"):
        (tmp / (name + "-revoked.json")).write_bytes((DATA / "revoked.json").read_bytes())
    deadline = short_lived_certificate(tmp)
    node["certificate"].update(ca_file="trust.pem", revoked_file="node-revoked.json")
    # The generic Node fixture throttles each stream to 1 kB/s.
    node["tcp"].update(rx_bytes_per_second=0, tx_bytes_per_second=0, setup_timeout_ms=5000)
    node["udp"].update(rx_bytes_per_second=0, tx_bytes_per_second=0, setup_timeout_ms=5000)
    node["control"].update(dashboard_admin_id="test-dashboard", max_services_per_session=8)
    slave["cluster"].update(role="slave", node_id="slave", control_port=node["cluster"]["control_port"])
    slave["certificate"]["revoked_file"] = "slave-revoked.json"
    slave["channel"] = dict(handshake_timeout_ms=20000)
    slave_control = (HOST, slave["control"]["port"])
    server = launch("node", node_bin, node)
    replica = launch("slave", node_bin, slave)
    control = (HOST, node["control"]["port"])

    def agent_config(name, identity):
        prefix = str(tmp / "short" if identity == "short" else DATA / ("tls_channel_test_" + identity))
        config = dict(server=dict(host=HOST, port=control[1]),
                      certificate=dict(ca_file=str(DATA / "tls_channel_test_ca.pem"),
                                       business_ca_file="trust.pem", certificate_chain=prefix + ".pem",
                                       private_key=prefix + ".key"))
        if name in ("producer", "other"):
            config["certificate"]["revoked_file"] = name + "-revoked.json"
        if name == "producer":
            config["services"] = [dict(name="echo", protocol="tls", target_host=HOST,
                                       target_port=listener.getsockname()[1],
                                       allowed_peer_ids=["test-consumer", "test-agent", "short"]),
                                  dict(name="datagrams", protocol="dtls", target_host=HOST,
                                       target_port=udp_target.getsockname()[1],
                                       allowed_peer_ids=["test-consumer", "test-agent"])]
            for service, policy in (("omitted", {}), ("empty", {"allowed_peer_ids": []}),
                                    ("private", {"allowed_peer_ids": ["test-consumer"]})):
                config["services"].append(dict(name=service, protocol="tls", target_host=HOST,
                                               target_port=listener.getsockname()[1], **policy))
                config["services"].append(dict(name=service + "-udp", protocol="dtls", target_host=HOST,
                                               target_port=udp_target.getsockname()[1], **policy))
        else:
            config["forwards"] = [dict(service="echo", protocol="tls", listen_address=HOST,
                                       listen_port=ports[name], peer_id="bad-id" if name == "wrong" else "test-producer")]
            for service in denied_services.get(name, ()):
                tcp_port, udp_port = denied_ports[name, service]
                config["forwards"].append(dict(service=service, protocol="tls", listen_address=HOST,
                                               listen_port=tcp_port, peer_id="test-producer"))
                config["forwards"].append(dict(service=service + "-udp", protocol="dtls", listen_address=HOST,
                                               listen_port=udp_port, peer_id="test-producer"))
            if name in udp_ports:
                config["forwards"].append(dict(service="datagrams", protocol="dtls", listen_address=HOST,
                                               listen_port=udp_ports[name], peer_id="test-producer"))
        return config

    def agent(name, identity):
        return launch(name, agent_bin, agent_config(name, identity))

    def reject_start(config, reason):
        path = tmp / "invalid.json"
        path.write_text(json.dumps(config))
        result = subprocess.run([agent_bin, path], cwd=tmp, capture_output=True, text=True, timeout=3)
        assert result.returncode == 78 and reason in result.stderr, result.stderr

    agent("producer", "producer")
    agent("phone", "consumer")
    agent("other", "client")
    agent("short", "short")

    def echo(pair):
        app, target = pair
        app.sendall(b"a")
        assert target.recv(1) == b"a"
        target.sendall(b"b")
        assert app.recv(1) == b"b"

    def connect(name):
        wait_log(name, "Service located service=echo/")
        app = stack.enter_context(socket.create_connection((HOST, ports[name]), timeout=4))
        listener.settimeout(4)
        target = stack.enter_context(listener.accept()[0])
        target.settimeout(2)
        echo((app, target))
        return app, target

    phone, other, short = connect("phone"), connect("other"), connect("short")
    assert log_count("short", "Certificate expiry warning") == 1
    assert log_count("short", "Agent device=short role=consumer version=") == 1
    assert log_count("node", "RelayWeave Node version=") == 1
    assert time.time() < deadline
    reject_start(agent_config("phone", "dashboard"), "Dashboard credential cannot run an Agent")
    reject_start(agent_config("phone", "producer"), "Producer credential cannot configure forwards")
    reject_start(agent_config("producer", "consumer"), "Consumer credential cannot configure services")
    (tmp / "bad-policy.json").write_text('{"version":0}')
    invalid = agent_config("phone", "consumer")
    invalid["certificate"]["revoked_file"] = "bad-policy.json"
    reject_start(invalid, "version must not be zero")
    for protocol in ("tcp", "udp"):
        invalid = agent_config("phone", "consumer")
        forward = invalid["forwards"][-1]
        forward["protocol"] = protocol
        del forward["peer_id"]
        reject_start(invalid, "Consumer credential requires TLS or DTLS forwards")
    wait_for(lambda: time.time() >= deadline, 15)
    check_closed(*short)
    wait_log("node", "Control expired device=short")
    reject_start(agent_config("short", "short"), "expired")
    synced("phone.json.revoked.json", 1)
    # Discovery succeeds, but each denied TLS and DTLS request must stop at the publisher.
    for (name, service), (tcp_port, udp_port) in denied_ports.items():
        device = "test-consumer" if name == "phone" else "test-agent"
        mode = {"omitted": "agent-only", "empty": "deny-all", "private": "allowlist"}[service]
        role = "consumer" if name == "phone" else "agent"
        marker = f"service denied device={device} role={role} mode={mode}"
        wait_log(name, f"Service located service={service}/")
        previous = log_count("producer", marker)
        with socket.create_connection((HOST, tcp_port), timeout=3) as app:
            check_closed(app)
        wait_log("producer", marker, previous)
        wait_log(name, f"Service located service={service}-udp/")
        previous = log_count("producer", marker)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
            client.sendto(b"denied", (HOST, udp_port))
            wait_log("producer", marker, previous)
        assert not select.select([listener, udp_target], [], [], .15)[0], (name, service)
    for name in ("node", "slave", "phone", "other"):
        assert not log_count(name, "service denied device=")
        for mode in ("agent-only", "deny-all", "allowlist"):
            assert not log_count(name, "mode=" + mode)
    echo(phone)
    echo(other)

    def datagram(name, sock):
        sock.settimeout(4)
        sock.sendto(b"request", (HOST, udp_ports[name]))
        request, source = udp_target.recvfrom(32)
        assert request == b"request"
        udp_target.sendto(b"reply", source)
        assert sock.recv(32) == b"reply"
        return source

    mobile = reserve(stack, socket.SOCK_DGRAM)
    healthy = reserve(stack, socket.SOCK_DGRAM)
    datagram("phone", mobile)
    active = datagram("other", healthy)

    # Rejected updates keep existing sessions and the previous policy.
    with control_socket(control, "dashboard") as admin:
        assert b"dashboard_admin\xf5" in exchange(admin, "server.identify")
        invalid = exchange(admin, "revocation.query", b"\xa2\x6arequest_id\x01\x61x\xf5")
        assert b"Unknown configuration field" in invalid
        assert b"\x65error" not in exchange(admin, "revocation.query", b"\xa1\x6arequest_id\x02")
    update(control, 1, "revoke", "broken", error=True)
    update(control, 1, "disable", "test-dashboard", error=True)
    current = tmp / "node-revoked.json"
    backup = tmp / "backup"
    current.rename(backup)
    current.mkdir()
    update(control, 1, "disable", "test-consumer", error=True)
    current.rmdir()
    backup.rename(current)
    echo(phone)
    with control_socket(control, "consumer") as waiting:
        assert b"pong" in exchange(waiting, "ping")
        update(control, 1, "disable", "test-consumer")
        send(waiting, "server.identify", b"\xa0")
        check_closed(waiting)
    # A previously disabled peer must be rejected even if it sends no identify.
    with control_socket(control, "consumer") as revoked:
        revoked.settimeout(1)
        check_closed(revoked)
    check_closed(*phone)
    for name in ("slave", "producer", "other"):
        synced(name + "-revoked.json", 2)
    assert json.loads(current.read_text())["disabled_ids"] == ["test-consumer"]
    echo(other)
    assert datagram("other", healthy) == active
    update(control, 1, "enable", "test-consumer", error=True)
    wait_log("node", "Device revoked or expired")
    stop(replica)
    previous = log_count("phone", "Service located service=echo/")
    update(control, 2, "enable", "test-consumer")
    launch("slave-restarted", node_bin, slave)
    synced("slave-revoked.json", 3)
    wait_log("phone", "Service located service=echo/", previous)
    synced("phone.json.revoked.json", 3)
    phone = connect("phone")

    agent("wrong", "consumer")
    wait_log("wrong", "Service located")
    with socket.create_connection((HOST, ports["wrong"]), timeout=3) as app:
        check_closed(app)
    wait_log("wrong", "peer_id mismatch expected=bad-id actual=test-producer")
    assert not select.select([listener], [], [], .15)[0], "Unexpected producer reached target"

    def denied(identity, command, params=b"\xa1\x6arequest_id\x01"):
        marker = "Unauthorized control command: " + command
        previous = log_count("node", marker)
        with control_socket(control, identity) as sock:
            identified = exchange(sock, "server.identify")
            assert b"server.identified" in identified
            assert (b"revocations" in identified) == (identity != "dashboard")
            send(sock, command, params)
            check_closed(sock)
        wait_log("node", marker, previous)

    denied("client", "revocation.query")
    denied("client", "revocation.update")
    denied("client", "server.cluster")
    denied("dashboard", "service.register")
    denied("consumer", "service.register")
    lookup = b"\xa3\x6arequest_id\x01\x67service\x64echo\x68protocol\x63tls"
    # Even a valid business credential must identify before using the control channel.
    for command, params in (("service.lookup", lookup), ("relay.open", lookup),
                            ("service.register", b"\xa0"), ("server.identify", b"\xa1\x61x\xf5")):
        previous = log_count("node", "Expected server.identify")
        with control_socket(control, "client") as sock:
            send(sock, command, params)
            check_closed(sock)
        wait_log("node", "Expected server.identify", previous)
    denied("producer", "service.lookup", lookup)
    denied("consumer", "relay.open", lookup.replace(b"tls", b"tcp"))
    denied("consumer", "service.lookup", lookup.replace(b"tls", b"udp"))
    pem = (DATA / "tls_channel_test_consumer.pem").read_text()
    digest = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()
    update(control, 3, "revoke", digest)
    check_closed(*phone)
    synced("producer-revoked.json", 4)
    assert json.loads(current.read_text())["revoked_fingerprints"] == [digest]
    echo(other)
    assert datagram("other", healthy) == active
    update(control, 4, "unrevoke", digest)
    update(control, 5, "disable", "test-producer")
    check_closed(*other)
    synced("other-revoked.json", 6)
    # A Master outage must retire admitted clients, not abort pending TLS handshakes.
    with ExitStack() as pending:
        raw = [pending.enter_context(socket.create_connection(slave_control, timeout=3)) for _ in range(5)]
        with control_socket(slave_control, "client") as active_control:
            assert b"server.identified" in exchange(active_control, "server.identify")
            stop(server)
            check_closed(active_control)
        with control_socket(slave_control, "client") as not_ready:
            not_ready.settimeout(1)
            check_closed(not_ready)
        restarted = launch("master-restarted", node_bin, node)
        wait_log("master-restarted", "Device revoked or expired")
        update(control, 6, "enable", "test-producer")
        synced("slave-revoked.json", 7)
        context = tls_context("client")
        for connection in raw:
            with context.wrap_socket(connection, server_hostname=HOST) as sock:
                assert b"server.identified" in exchange(sock, "server.identify")

    # An unwritable replica must not keep clients on an obsolete policy.
    cache = tmp / "slave-revoked.json"
    with control_socket(slave_control, "client") as client:
        assert b"server.identified" in exchange(client, "server.identify")
        cache.rename(backup)
        cache.mkdir()
        update(control, 7, "disable", "offline")
        check_closed(client)
        wait_log("slave-restarted", "Could not persist revocation list")
        cache.rmdir()
        backup.rename(cache)
    synced("slave-revoked.json", 8)
    with control_socket(slave_control, "client") as client:
        assert b"server.identified" in exchange(client, "server.identify")

    # A Dashboard with the wrong certificate ID stays connected for monitoring only.
    stop(restarted)
    node["control"]["dashboard_admin_id"] = "other-dashboard"
    launch("read-only", node_bin, node)
    wait_log("read-only", "Node listening control=")
    with control_socket(control, "dashboard") as monitor:
        assert b"dashboard_admin\xf4" in exchange(monitor, "server.identify")
        for request_id, command in enumerate(("revocation.query", "revocation.update"), start=1):
            result = exchange(monitor, command, b"\xa1\x6arequest_id" + bytes([request_id]))
            assert b"revocation.result" in result and b"Unauthorized" in result and b"policy" not in result
        assert b"server.status.reported" in exchange(monitor, "server.cluster", b"\xa1\x6arequest_id\x03")
    print("PASS: TLS/DTLS, expiry, roles, service allowlist, revocation sync, restart and peer pin")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        tmp = Path(directory)
        try:
            exercise(tmp, stack, *sys.argv[1:])
        except Exception:
            for log in sorted(tmp.glob("*.log")):
                print(log.name, log.read_text()[-1800:])
            raise
