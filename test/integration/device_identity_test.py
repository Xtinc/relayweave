"""Real control and business sessions with distinct certificates, live revocation and expiry."""
import hashlib
import json
from contextlib import ExitStack
from pathlib import Path
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time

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

    def update(name, proc, version, ids=(), fingerprints=(), error=False):
        policy = dict(version=version, disabled_ids=ids, revoked_fingerprints=fingerprints)
        (tmp / "next").write_text(json.dumps(policy))
        (tmp / "next").replace(tmp / (name + "-revoked.json"))
        marker = "Revocation reload failed" if error else f"Revocations loaded version={version}"
        previous = log_count(name, marker)
        proc.send_signal(signal.SIGHUP)
        wait_log(name, marker, previous)

    listener = reserve(stack, socket.SOCK_STREAM)
    listener.listen()
    udp_target = reserve(stack, socket.SOCK_DGRAM)
    udp_target.settimeout(4)
    with ExitStack() as reservations:
        node = configuration(DATA, reservations)
        ports = {name: reserve(reservations, socket.SOCK_STREAM).getsockname()[1]
                 for name in ("phone", "other", "short", "wrong")}
        udp_ports = {name: reserve(reservations, socket.SOCK_DGRAM).getsockname()[1]
                     for name in ("phone", "other")}
    for name in ("node", "producer", "other"):
        (tmp / (name + "-revoked.json")).write_bytes((DATA / "revoked.json").read_bytes())
    deadline = short_lived_certificate(tmp)
    node["certificate"].update(ca_file="trust.pem", revoked_file="node-revoked.json")
    node["consumer_services"] = ["echo", "datagrams"]
    # The generic Node fixture throttles each stream to 1 kB/s.
    node["tcp"].update(rx_bytes_per_second=0, tx_bytes_per_second=0, setup_timeout_ms=5000)
    node["udp"].update(rx_bytes_per_second=0, tx_bytes_per_second=0, setup_timeout_ms=5000)
    server = launch("node", node_bin, node)
    control = (HOST, node["control"]["port"])

    def agent_config(name, identity):
        prefix = str(tmp / "short" if identity == "short" else DATA / ("tls_channel_test_" + identity))
        config = dict(server=dict(host=HOST, port=control[1]), consumer_services=node["consumer_services"],
                      certificate=dict(ca_file=str(DATA / "tls_channel_test_ca.pem"),
                                       business_ca_file="trust.pem", certificate_chain=prefix + ".pem",
                                       private_key=prefix + ".key"))
        if name in ("producer", "other"):
            config["certificate"]["revoked_file"] = name + "-revoked.json"
        if name == "producer":
            config["services"] = [dict(name="echo", protocol="tls", target_host=HOST,
                                       target_port=listener.getsockname()[1]),
                                  dict(name="datagrams", protocol="dtls", target_host=HOST,
                                       target_port=udp_target.getsockname()[1])]
        else:
            config["forwards"] = [dict(service="echo", protocol="tls", listen_address=HOST,
                                       listen_port=ports[name], peer_id="bad-id" if name == "wrong" else "test-producer")]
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
        assert result.returncode == 1 and reason in result.stderr, result.stderr

    producer = agent("producer", "producer")
    mobile_agent = agent("phone", "consumer")
    other_agent = agent("other", "client")
    agent("short", "short")

    def echo(pair):
        app, target = pair
        app.sendall(b"a")
        assert target.recv(1) == b"a"
        target.sendall(b"b")
        assert app.recv(1) == b"b"

    def connect(name):
        wait_log(name, "Service located")
        app = stack.enter_context(socket.create_connection((HOST, ports[name]), timeout=4))
        listener.settimeout(4)
        target = stack.enter_context(listener.accept()[0])
        target.settimeout(2)
        echo((app, target))
        return app, target

    phone, other, short = connect("phone"), connect("other"), connect("short")
    assert time.time() < deadline
    mobile_agent.send_signal(signal.SIGHUP)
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
    reject_start(agent_config("short", "short"), "Agent certificate expired: short")
    assert not log_count("phone", "Revocations loaded") and not log_count("phone", "Revocation reload failed")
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
    update("producer", producer, 2, fingerprints=["broken"], error=True)
    echo(phone)
    update("producer", producer, 2, ids=["test-consumer"])
    check_closed(*phone)
    echo(other)
    wait_log("producer", "Relay [x] dtls producer service=datagrams device=test-consumer")
    assert datagram("other", healthy) == active
    with socket.create_connection((HOST, ports["phone"]), timeout=3) as app:
        check_closed(app)
    wait_log("producer", "peer revoked or expired")
    update("producer", producer, 2, error=True)
    update("producer", producer, 3)
    phone = connect("phone")

    agent("wrong", "consumer")
    wait_log("wrong", "Service located")
    with socket.create_connection((HOST, ports["wrong"]), timeout=3) as app:
        check_closed(app)
    wait_log("wrong", "unauthorized peer test-producer")
    listener.settimeout(.15)
    try:
        listener.accept()[0].close()
        raise AssertionError("Unexpected producer reached target")
    except TimeoutError:
        pass

    # Short CBOR strings and fixed parameters keep this test independent of the Dashboard packages.
    def denied(identity, command, params=b"\xa1\x6arequest_id\x01"):
        context = ssl.create_default_context(cafile=str(DATA / "tls_channel_test_ca.pem"))
        prefix = DATA / ("tls_channel_test_" + identity)
        context.load_cert_chain(prefix.with_suffix(".pem"), prefix.with_suffix(".key"))
        marker = "Unauthorized control command: " + command
        previous = log_count("node", marker)
        with socket.create_connection(control, timeout=3) as raw, context.wrap_socket(raw, server_hostname=HOST) as sock:
            query = b"\xa2\x67command" + bytes([0x60 + len(command)]) + command.encode() + b"\x66params" + params
            sock.sendall(len(query).to_bytes(4, "big") + query)
            check_closed(sock)
        wait_log("node", marker, previous)

    denied("client", "server.cluster")
    denied("dashboard", "service.register")
    denied("consumer", "service.register")
    lookup = b"\xa3\x6arequest_id\x01\x67service\x64echo\x68protocol\x63tls"
    denied("producer", "service.lookup", lookup)
    denied("consumer", "service.lookup", lookup.replace(b"echo", b"deny"))
    denied("consumer", "relay.open", lookup.replace(b"tls", b"tcp"))
    pem = (DATA / "tls_channel_test_consumer.pem").read_text()
    digest = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()
    update("node", server, 2, fingerprints=[digest])
    check_closed(*phone)
    update("node", server, 1, error=True)
    wait_log("node", "Device revoked or expired")
    echo(other)
    assert datagram("other", healthy) == active
    update("other", other_agent, 2, ids=["test-producer"])
    check_closed(*other)
    print("PASS: TLS/DTLS, expiry, role checks, optional Consumer policy, live revocation and peer pin")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        tmp = Path(directory)
        try:
            exercise(tmp, stack, *sys.argv[1:])
        except Exception:
            for log in sorted(tmp.glob("*.log")):
                print(log.name, log.read_text()[-1800:])
            raise
