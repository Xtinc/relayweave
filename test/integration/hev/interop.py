"""Run in a fresh Linux network namespace. Use only local processes and test credentials."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
from pathlib import Path
import sys
import socket
import socketserver
import ssl
import struct
import subprocess
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "test/integration"))
from control_fixture import update

LOCAL = "127.0.0.1"
NAME = "his.hospital.test"
QUESTION = b"\x03his\x08hospital\x04test\x00"
DNS = ("198.18.0.2", 53)


class DNSHandler(socketserver.BaseRequestHandler):
    def handle(self):
        packet, sock = self.request
        if not packet[12:].startswith(QUESTION):
            return
        question = packet[12:16 + len(QUESTION)]
        answer = b""
        if question.endswith(b"\x00\x01\x00\x01"):
            self.server.lookups += 1
            answer = struct.pack("!HHHIH4s", 0xc00c, 1, 1, 60, 4, socket.inet_aton(LOCAL))
        header = packet[:2] + struct.pack("!5H", 0x8180, 1, bool(answer), 0, 0)
        sock.sendto(header + question + answer, self.client_address)


class Origin(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(self.headers["Host"].encode())

    def log_message(self, *args):
        pass


def serve(stack, server):
    stack.enter_context(server)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    stack.callback(server.shutdown)
    return server


def lookup(qtype):
    query = struct.pack("!6H", 42, 256, 1, 0, 0, 0) + QUESTION + struct.pack("!HH", qtype, 1)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(2)
        sock.sendto(query, DNS)
        data, peer = sock.recvfrom(512)
        assert peer == DNS and data[:2] == query[:2]
        assert int.from_bytes(data[6:8], "big") == (qtype == 1)
        return socket.inet_ntoa(data[-4:])


def request(ip, port, context=None):
    with socket.create_connection((ip, port), timeout=5) as sock:
        with context.wrap_socket(sock, server_hostname=NAME) if context else sock as stream:
            stream.sendall(f"GET / HTTP/1.0\r\nHost: {NAME}\r\n\r\n".encode())
            with stream.makefile("rb") as response:
                data = response.read()
                assert b"200 OK" in data and data.endswith(NAME.encode()), data


def wait_until(check):
    for _ in range(100):
        if check():
            return
        time.sleep(0.1)
    raise RuntimeError("Service did not become ready")


def active_opens():
    lines = [row.split() for row in Path("/proc/net/snmp").read_text().splitlines() if row.startswith("Tcp:")]
    return int(lines[1][lines[0].index("ActiveOpens")])


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def exercise(args, tmp, stack):
    # Never add routes to a normal host network.
    links = json.loads(subprocess.check_output(["ip", "-j", "link", "show"]))
    if len(links) != 1 or links[0]["ifname"] != "lo" or "UP" in links[0]["flags"]:
        raise RuntimeError("Use unshare -Urnm in a fresh network namespace")
    subprocess.run(["ip", "link", "set", "lo", "up"], check=True)
    dns = serve(stack, socketserver.UDPServer(("127.0.0.54", 53), DNSHandler))
    dns.lookups = 0
    serve(stack, ThreadingHTTPServer((LOCAL, 8080), Origin))
    cert, key = tmp / "origin.pem", tmp / "origin.key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
                    "-nodes", "-days", "1", "-subj", "/CN=" + NAME, "-addext", "subjectAltName=DNS:" + NAME,
                    "-keyout", key, "-out", cert], check=True, stderr=subprocess.PIPE)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    origin = ThreadingHTTPServer((LOCAL, 8443), Origin)
    origin.socket = tls.wrap_socket(origin.socket, server_side=True)
    serve(stack, origin)
    client = ssl.create_default_context(cafile=str(cert))

    def start(name, *command):
        log = stack.enter_context((tmp / (name + ".log")).open("w"))
        proc = subprocess.Popen(command, cwd=tmp, stdout=log, stderr=subprocess.STDOUT)
        stack.callback(stop, proc)
        return proc

    listener = dict(address=LOCAL, port=11080, allow_udp=False,
                    allowed_targets=[dict(address=LOCAL, port=port) for port in (8080, 8443)])
    (tmp / "proxy.json").write_text(json.dumps(dict(proxy={}, socks5=listener)))
    # Only the Proxy sees the private DNS server. No host configuration is modified.
    (tmp / "resolv.conf").write_text("nameserver 127.0.0.54\n")
    start("proxy", "unshare", "-m", "sh", "-ec",
                  'mount --bind resolv.conf /etc/resolv.conf; exec "$@"', "proxy",
                  args.build / "proxy/relayweave-proxy", "proxy.json")

    for name in ("node", "producer", "consumer"):
        role = "node" if name == "node" else "agent"
        config = json.loads((ROOT / "examples" / f"{role}.example.json").read_text())
        identity = "server" if role == "node" else name
        prefix = str(ROOT / "test/data/tls_channel_test_")
        config["certificate"] = dict(certificate_chain=prefix + identity + ".pem",
                                     private_key=prefix + identity + ".key", ca_file=prefix + "ca.pem")
        if name != "consumer":
            cache = name + "-revoked.json"
            (tmp / cache).write_bytes((ROOT / "test/data/revoked.json").read_bytes())
            config["certificate"]["revoked_file"] = cache
        if role == "node":
            config["control"]["dashboard_admin_id"] = "test-dashboard"
            control = (LOCAL, config["control"]["port"])
            config["network_ports"][0]["address"] = LOCAL
            config["certificate"].update(server_ca_file=prefix + "ca.pem", ca_file=prefix + "client_ca.pem")
        else:
            config["certificate"]["business_ca_file"] = prefix + "client_ca.pem"
            config["server"]["host"] = LOCAL
            config["services"] = [s for s in config["services"] if name == "producer" and s["name"] == "demo-socks5"]
            if name == "producer":
                config["services"][0]["allowed_peer_ids"] = ["test-consumer"]
            else:
                config["forwards"] = [dict(service="demo-socks5", protocol="tls", peer_id="test-producer",
                                           listen_address=LOCAL, listen_port=1080)]
        (tmp / (name + ".json")).write_text(json.dumps(config))
        proc = start(name, args.build / role / ("relayweave-" + role), name + ".json")

        if name == "producer":
            producer = proc

    def ready():
        try:
            with socket.create_connection((LOCAL, 1080), timeout=2) as sock:
                sock.sendall(b"\x05\x02\x00\x02")
                return sock.recv(2, socket.MSG_WAITALL) == b"\x05\x00"
        except OSError:
            return False

    wait_until(ready)
    (tmp / "hev.yml").write_text(f"""tunnel:
  name: rwtest
  mtu: 1500
  ipv4: 198.18.0.1
socks5:
  address: 127.0.0.1
  port: 1080
  pipeline: false
  udp: 'off'
mapdns:
  address: 198.18.0.2
  port: 53
  network: 100.64.0.0
  netmask: 255.192.0.0
  cache-size: 10000
""")
    hev = start("hev", args.hev, "hev.yml")
    wait_until(lambda: "rwtest" in dict(socket.if_nameindex()).values())
    for network in ("198.18.0.2/32", "100.64.0.0/10"):
        subprocess.run(["ip", "route", "replace", network, "dev", "rwtest"], check=True)
    ip = lookup(1)
    assert ipaddress.ip_address(ip) in ipaddress.ip_network("100.64.0.0/10")
    assert lookup(1) == ip and not dns.lookups
    lookup(28)
    print(f"mapdns {NAME} -> {ip}, repeated A stable, AAAA empty")
    request(ip, 8080)
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda _: request(ip, 8443, client), range(8)))
    proxy_log = tmp / "proxy.log"
    wait_until(lambda: "Proxy [x] socks5" in proxy_log.read_text())
    audit = [line for line in proxy_log.read_text().splitlines() if f"target={NAME}:" in line]
    assert dns.lookups and audit
    assert "device=test-consumer" in (tmp / "producer.log").read_text()
    print(f"HTTP + 8 HTTPS requests with hostname validation, {dns.lookups} private A lookup(s) at Proxy")
    # No other network users exist here. Upstream 'off' still creates a TCP SOCKS session.
    before = active_opens()
    for endpoint in [(ip, 443), (ip, 53), (DNS[0], 5353)]:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(0.25)
            sock.sendto(b"test", endpoint)
            try:
                raise AssertionError(sock.recv(128))
            except TimeoutError:
                pass
    delta = active_opens() - before
    print(f"Non-mapdns UDP -> {delta} new TCP active opens (stock={args.stock})")
    assert (delta > 0) == args.stock and lookup(1) == ip and hev.poll() is None
    update(control, 1, "disable", "test-consumer")
    wait_until(lambda: "Revocations applied version=2" in (tmp / "producer.log").read_text())
    assert not ready() and producer.poll() is None
    print("Revoked device rejected by Producer")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("build", type=lambda path: Path(path).resolve())
    parser.add_argument("hev", type=lambda path: Path(path).resolve())
    parser.add_argument("--stock", action="store_true")
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        try:
            with ExitStack() as stack:
                exercise(parser.parse_args(), tmp, stack)
        except Exception:
            for log in tmp.glob("*.log"):
                print(log.name, log.read_text()[-1200:])
            raise
