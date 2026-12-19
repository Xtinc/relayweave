"""Linux integration test with five separate network stacks and the real executables."""
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import re
import select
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
table netdev wire {{
    chain received {{
        type filter hook ingress device "{dev}" priority -500;
        ip frag-off & 0x3fff != 0 counter drop
        udp dport 18448 @th,384,32 != 0 ip length > {size} counter drop
        udp dport 18448 @th,384,32 != 0 ip length {size} counter
        udp dport 18448 @th,384,32 != 0 ip length >= {size - 48} counter
        udp dport 18448 @th,384,32 != 0 counter
    }}
}}
""")

    def read(self, dev):
        with self.enter(dev[0]):
            report = run("nft", "list", "table", "netdev", "wire")
            fragments, oversize, exact, near, total = map(int, re.findall(r"counter packets (\d+)", report))
            return fragments, oversize, exact, near, total

    def reset(self, dev, size):
        with self.enter(dev[0]):
            run("nft", "delete", "table", "netdev", "wire")
        self.counters(dev, size)

    def endpoint(self, node, kind, port):
        with self.enter(node):
            sock = self.stack.enter_context(socket.socket(socket.AF_INET, kind))
            sock.settimeout(5)
            sock.bind((LOCAL, port))
            return sock


def start(net, tmp, build, name):
    node = name in PATH
    role = "node" if node else "agent"
    config = json.loads((ROOT / role / f"{role}.example.json").read_text())
    config["log"]["debug_enable"] = True
    cert = config["certificate"]
    if node:
        config["cluster"].update(node_id=name, role="master" if name == "b" else "slave",
                                 address="0.0.0.0" if name == "b" else IP["b"])
        config["network_ports"][0]["address"] = IP[name]
        cert.update(ca_file="test.pem", server_ca_file="test.pem")
    else:
        config["server"]["host"] = IP["a" if name == "x" else "c"]
        cert.update(ca_file="test.pem")
        config["services"], config["forwards"] = [], []
        for port, protocol in enumerate(("udp", "tls"), 20000):
            if name == "y":
                config["services"].append(dict(name=protocol, protocol=protocol, target_host=LOCAL, target_port=port))
            else:
                config["forwards"].append(dict(service=protocol, protocol=protocol, path=PATH,
                                               listen_address=LOCAL, listen_port=port))
    cert.update(certificate_chain="test.pem", private_key="test.key")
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


def payload(seq):
    return seq.to_bytes(4, "big") + bytes((i + seq) % 256 for i in range(256)) * 20


def receive_sequence(sock, seq, seen):
    deadline = time.monotonic() + sock.gettimeout()
    while select.select([sock], [], [], max(0, deadline - time.monotonic()))[0]:
        data, peer = sock.recvfrom(65535)
        actual = int.from_bytes(data[:4], "big")
        if actual > seq or actual in seen or data != payload(actual):
            raise AssertionError(f"Invalid UDP payload: expected={seq}, got={actual}, size={len(data)}")
        seen.add(actual)
        if actual == seq:
            return peer
        print(f"Late UDP sequence {actual}, already counted as lost at the deadline", flush=True)
    raise TimeoutError


def datagram(client, target, seq, seen):
    data = payload(seq)
    client.sendto(data, (LOCAL, 20000))
    try:
        address = receive_sequence(target, seq, seen[0])
        target.sendto(data, address)
        receive_sequence(client, seq, seen[1])
        return True
    except TimeoutError:
        return False


def exercise(net, tmp):
    target = net.endpoint("y", socket.SOCK_DGRAM, 20000)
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

    for dev in ("ab", "bc", "cb"):
        net.counters(dev, 1300)
    seen = (set(), set())
    if not datagram(client, target, 0, seen):
        raise AssertionError("Initial heterogeneous UDP exchange failed")
    for dev in ("ab", "bc", "cb"):
        fragments, oversize, exact, near, total = net.read(dev)
        if fragments or oversize or not exact or not total:
            raise AssertionError(f"Wrong initial wire size on {dev}: {net.read(dev)}")
    log = (tmp / "x.log").read_text()
    if "forward=1224 reverse=1224" not in log or "Route forced=true service=udp/udp" not in log:
        raise AssertionError("Did not negotiate the 1300-byte transit bottleneck")
    print("1500/1400/1300/1500: bidirectional UDP budget 1224, TLS OK", flush=True)
    with net.enter("a"):
        run("nft", "delete", "table", "netdev", "wire")
    net.set_mtu("ab", 1500)
    target.settimeout(.2)
    client.settimeout(.2)
    seq = 0
    for mtu in (1500, 1300, 1100, 1500):
        for dev in ("bc", "cb"):
            net.reset(dev, mtu)
        net.set_mtu("bc", mtu)
        start_time = time.monotonic()
        exchange(pair)
        tcp_elapsed = time.monotonic() - start_time
        delivered = lost = consecutive = 0
        recovered = None
        # Require both senders to leave the temporary 500-byte fallback before the next drop.
        required = 2 if mtu == 1500 else 3
        while time.monotonic() - start_time < 60:
            seq += 1
            if datagram(client, target, seq, seen):
                delivered += 1
                consecutive += 1
                if recovered is None:
                    recovered = time.monotonic() - start_time
            else:
                consecutive = 0
                lost += 1
            if consecutive >= 12 and seq % 5 == 0 and all(net.read(dev)[required] >= 3 for dev in ("bc", "cb")):
                break
            time.sleep(.10)
        else:
            raise AssertionError(f"No sustained recovery at MTU {mtu}, delivered={delivered} lost={lost}")
        for dev in ("bc", "cb"):
            fragments, oversize, exact, near, total = net.read(dev)
            if oversize or not total:
                raise AssertionError(f"Unexpected wire size on {dev}: {net.read(dev)}")
        exchange(pair)
        print(f"MTU {mtu}: TLS {tcp_elapsed:.3f}s, UDP first echo {recovered:.3f}s, "
              f"elapsed {time.monotonic()-start_time:.3f}s, received={delivered}, lost={lost}", flush=True)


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
                if (f"peer={IP['b']} confirmed=" in log and "Service located service=udp/udp" in log
                        and "Service located service=tls/tls" in log):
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
