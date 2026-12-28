"""Linux integration test with five separate network stacks and the real executables."""
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
IP = {node: f"10.87.0.{i}" for i, node in enumerate("xabcy", 1)}
LOCAL = "127.0.0.1"
PATH = ["a", "b", "c"]


def run(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, stdout=subprocess.PIPE, **kwargs).stdout


@contextmanager
def process(*args, **kwargs):
    proc = subprocess.Popen(args, **kwargs)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


class Network:
    def __init__(self, stack):
        self.stack = stack
        self.pids = {}
        for node in IP:
            proc = stack.enter_context(process("unshare", "--net", "sh", "-ec",
                                               "ip link set lo up; echo ready; exec sleep 300",
                                               stdout=subprocess.PIPE))
            if proc.stdout.readline() != b"ready\n":
                raise RuntimeError("Unable to create isolated network")
            self.pids[node] = proc.pid

    @contextmanager
    def enter(self, node):
        with open("/proc/self/ns/net", "rb") as previous, open(f"/proc/{self.pids[node]}/ns/net", "rb") as target:
            os.setns(target.fileno(), os.CLONE_NEWNET)
            try:
                yield
            finally:
                os.setns(previous.fileno(), os.CLONE_NEWNET)

    def link(self, a, b, mtu):
        run("ip", "link", "add", a+b, "type", "veth", "peer", "name", b+a)
        for left, right in ((a, b), (b, a)):
            dev = left + right
            run("ip", "link", "set", dev, "netns", str(self.pids[left]))
            with self.enter(left):
                run("ip", "address", "add", IP[left], "peer", IP[right] + "/32", "dev", dev)
                run("ip", "link", "set", dev, "mtu", str(mtu), "up")
                run("ethtool", "-K", dev, "tso", "off", "gso", "off", "gro", "off")

    def set_mtu(self, link, size):
        for dev in (link, link[::-1]):
            with self.enter(dev[0]):
                run("ip", "link", "set", dev, "mtu", str(size))

    def counters(self, dev, size):
        # At ingress before IP reassembly, emulate a carrier that discards IP fragments.
        # UDP header, link ID and NodeLink header use 48 bytes before the datagram ID.
        with self.enter(dev[0]):
            run("nft", "-f", "-", input=f"""
table netdev wire_{dev} {{
    chain received {{
        type filter hook ingress device "{dev}" priority -500;
        ip frag-off & 0x3fff != 0 counter drop
        udp dport 18448 @th,384,32 != 0 ip length > {size} counter drop
        udp dport 18448 @th,384,32 != 0 ip length {size} counter
    }}
}}
""")

    def check_wire(self, dev):
        with self.enter(dev[0]):
            report = run("nft", "list", "table", "netdev", f"wire_{dev}")
            fragments, oversize, exact = map(int, re.findall(r"counter packets (\d+)", report))
            if fragments or oversize or not exact:
                raise AssertionError(f"Unexpected wire size on {dev}: {report}")
            run("nft", "delete", "table", "netdev", f"wire_{dev}")

    def endpoint(self, node, kind, port):
        with self.enter(node):
            sock = self.stack.enter_context(socket.socket(socket.AF_INET, kind))
            sock.settimeout(5)
            sock.bind((LOCAL, port))
            return sock


def start(net, tmp, build, name):
    node = name in PATH
    role = "node" if node else "agent"
    config = json.loads((ROOT / "examples" / f"{role}.example.json").read_text())
    config["log"]["debug_enable"] = True
    cert = config["certificate"]
    cert["revoked_file"] = str(ROOT / "test/data/revoked.json")
    if node:
        config["cluster"].update(node_id=name, role="master" if name == "b" else "slave",
                                 address="0.0.0.0" if name == "b" else IP["b"])
        config["network_ports"][0]["address"] = IP[name]
        cert.update(ca_file=str(ROOT / "test/data/tls_channel_test_client_ca.pem"), server_ca_file="test.pem",
                    certificate_chain="test.pem", private_key="test.key")
    else:
        config["server"]["host"] = IP["a" if name == "x" else "c"]
        identity = "client" if name == "x" else "producer"
        prefix = str(ROOT / f"test/data/tls_channel_test_{identity}")
        cert.update(ca_file="test.pem", business_ca_file=str(ROOT / "test/data/tls_channel_test_client_ca.pem"),
                    certificate_chain=prefix + ".pem", private_key=prefix + ".key")
        config["services"], config["forwards"] = [], []
        for port, protocol in enumerate(("udp", "tls", "dtls"), 20000):
            if name == "y":
                config["services"].append(dict(name=protocol, protocol=protocol, target_host=LOCAL, target_port=port))
            else:
                config["forwards"].append(dict(service=protocol, protocol=protocol, path=PATH,
                                               listen_address=LOCAL, listen_port=port))
                if protocol in ("tls", "dtls"):
                    config["forwards"][-1]["peer_id"] = "test-producer"
    path = tmp / f"{name}.json"
    path.write_text(json.dumps(config))
    with net.enter(name), (tmp / f"{name}.log").open("w") as log:
        return net.stack.enter_context(process(build / role / f"relayweave-{role}", path,
                                               cwd=tmp, stdout=log, stderr=subprocess.STDOUT))


def exchange(streams):
    data = bytes(range(256)) * 48
    for src, dst in (streams, streams[::-1]):
        src.sendall(data)
        if dst.recv(len(data), socket.MSG_WAITALL) != data:
            raise AssertionError("Established TLS stream changed data or closed")


def datagram(client, target, seq):
    data = seq.to_bytes(4, "big") + bytes(range(256)) * 20
    client.sendto(data, target.getsockname())
    received, address = target.recvfrom(65535)
    if received != data:
        raise AssertionError(f"Incorrect forward UDP payload {seq}")
    target.sendto(data, address)
    if client.recv(65535) != data:
        raise AssertionError(f"Incorrect reverse UDP payload {seq}")
    return address


def exercise(net, tmp):
    target = net.endpoint("y", socket.SOCK_DGRAM, 20000)
    encrypted = net.endpoint("y", socket.SOCK_DGRAM, 20002)
    listener = net.endpoint("y", socket.SOCK_STREAM, 20001)
    listener.listen()
    client = net.endpoint("x", socket.SOCK_DGRAM, 0)
    # Wait for a real routed connection. Discovery and topology snapshots can arrive in either order.
    listener.settimeout(2)
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        stream = net.endpoint("x", socket.SOCK_STREAM, 0)
        stream.connect((LOCAL, 20001))
        stream.sendall(b"start")
        try:
            remote = net.stack.enter_context(listener.accept()[0])
        except TimeoutError:
            stream.close()
            continue
        remote.settimeout(5)
        if remote.recv(5, socket.MSG_WAITALL) != b"start":
            raise AssertionError("Unable to establish TLS service")
        break
    else:
        raise AssertionError("The configured route did not become available")
    pair = (stream, remote)
    exchange(pair)

    links = ("ab", "ba", "bc", "cb")

    def check_budget(sock, seq, size, destination=target):
        for dev in links:
            net.counters(dev, size)
        peer = datagram(sock, destination, seq)
        for dev in links:
            net.check_wire(dev)
        return peer

    check_budget(net.endpoint("x", socket.SOCK_DGRAM, 0), 0, 1300, encrypted)
    peer = check_budget(client, 0, 1300)
    if "Route forced=true service=udp/udp" not in (tmp / "x.log").read_text():
        raise AssertionError("UDP did not use the configured route")

    # Observe the Producer's own requests after startup, excluding the initial batch.
    with net.enter("c"):
        run("nft", "-f", "-", input="""
table netdev producer_probes {
    chain received {
        type filter hook ingress device "cy" priority -500;
        icmp type echo-request ip length 40 counter
        icmp type echo-request ip length 1500 counter
    }
}
""")
    # Keep the original association alive through a full periodic PMTU refresh.
    net.set_mtu("ab", 1500)
    net.set_mtu("bc", 1500)
    for seq in range(1, 15):
        time.sleep(5)
        if datagram(client, target, seq) != peer:
            raise AssertionError("Original UDP association was replaced")
    exchange(pair)
    with net.enter("c"):
        report = run("nft", "list", "table", "netdev", "producer_probes")
        rtt, mtu = map(int, re.findall(r"counter packets (\d+)", report))
        if rtt < 60 or not mtu:
            raise AssertionError(f"Producer did not refresh its access path: {report}")
    if check_budget(client, 15, 1300) != peer:
        raise AssertionError("Original UDP association was replaced after refresh")
    check_budget(net.endpoint("x", socket.SOCK_DGRAM, 0), 16, 1500)
    print("Existing UDP kept 1300, fresh UDP negotiated 1500 in both directions", flush=True)

    # A decreased MTU applies to a new association. The TCP stream stays open.
    net.set_mtu("bc", 1100)
    exchange(pair)
    time.sleep(70)
    check_budget(net.endpoint("x", socket.SOCK_DGRAM, 0), 17, 1100)
    check_budget(net.endpoint("x", socket.SOCK_DGRAM, 0), 18, 1100, encrypted)
    exchange(pair)
    print("Fresh UDP and DTLS negotiated 1100, established TLS still transfers both ways", flush=True)


def test(build):
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        tmp = Path(directory)
        net = Network(stack)
        for edge, size in zip(("xa", "ab", "bc", "cy"), (1500, 1400, 1300, 1500)):
            net.link(*edge, size)
        run("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-nodes", "-days", "1", "-subj", "/CN=test", "-addext",
            "subjectAltName=" + ",".join("IP:" + IP[n] for n in PATH),
            "-keyout", tmp / "test.key", "-out", tmp / "test.pem")
        try:
            processes = []
            for name in "bacyx":
                processes.append(start(net, tmp, build, name))
                if name == "b":
                    time.sleep(.3)
            for _ in range(30):
                time.sleep(1)
                if any(p.poll() is not None for p in processes):
                    raise RuntimeError("A participant exited early")
                log = (tmp / "x.log").read_text()
                if all(f"Service located service={p}/{p}" in log for p in ("udp", "tls", "dtls")):
                    break
            else:
                raise AssertionError("Missing service or cluster membership")
            exercise(net, tmp)
        except Exception:
            for log in sorted(tmp.glob("*.log")):
                print(log.name, *log.read_text().splitlines()[-18:], sep="\n", file=sys.stderr)
            raise


if __name__ == "__main__":
    if not hasattr(os, "setns"):
        sys.exit("Requires Linux with Python 3.12+")
    if len(sys.argv) > 1 and sys.argv[1] == "--isolated":
        if os.readlink("/proc/self/ns/net") == sys.argv[2]:
            sys.exit("Network namespace isolation failed")
        test(Path(sys.argv[3]).resolve())
    else:
        os.execvp("unshare", ["unshare", "--user", "--map-root-user", "--net", sys.executable,
                              __file__, "--isolated", os.readlink("/proc/self/ns/net"),
                              sys.argv[1] if len(sys.argv) > 1 else "build"])
