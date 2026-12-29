#!/usr/bin/env python3
"""Linux loopback cloud workload with SOCKS5, HTTP CONNECT and paced UDP downloads."""

import argparse
import asyncio
from contextlib import ExitStack
from copy import deepcopy
import json
import math
import os
from pathlib import Path
import re
import select
import shutil
import socket
import struct
import subprocess
import tempfile
import time

from service_scale import (DATA, HOST, agent_config, configuration, cpu, launch, locations,
                           read_log, reserve, timings, udp_drops, udp_queues, wait_log)

STAMP = struct.Struct("!QQ")
TCP_SIZE = 16384
EDGE = "127.0.0.2"


def start(stack, args, procs, role, config):
    on_cloud = role == "node" or (role in ("producer", "producer_udp", "proxy") and args.layout != "node")
    cores = args.cloud if on_cloud else args.peer
    binary = env = None
    if role.startswith(("producer", "consumer")):
        binary = getattr(args, role.split("_")[0] + "_binary")
        if args.worker_delay:
            env = dict(os.environ, RELAYWEAVE_BENCH_DELAY=role)
    procs[role] = launch(stack, args.output, args.build_dir, role, config,
                         command_prefix=("taskset", "-c", cores), binary=binary, env=env)


def loopback_cert(stack):
    """Make a one-day test leaf for both loopback addresses and discard it on exit."""
    tmp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
    (tmp / "extensions").write_text("basicConstraints=critical,CA:FALSE\n"
                                    "extendedKeyUsage=serverAuth,clientAuth\n"
                                    "subjectAltName=IP:127.0.0.1,IP:127.0.0.2\n")
    commands = [
        ["req", "-x509", *key, "-days", "1", "-subj", "/CN=LoopbackTest", "-addext",
         "basicConstraints=critical,CA:TRUE", "-keyout", "ca.key", "-out", "ca.pem"],
        ["req", "-new", *key, "-subj", "/CN=TestNode", "-keyout", "node.key", "-out", "node.csr"],
        ["x509", "-req", "-in", "node.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-days", "1",
         "-extfile", "extensions", "-out", "node.pem"],
    ]
    for command in commands:
        subprocess.run(["openssl", *command], cwd=tmp, check=True)
    return dict(server_ca_file=str(tmp / "ca.pem"), certificate_chain=str(tmp / "node.pem"),
                private_key=str(tmp / "node.key"))


def setup(stack, args, procs):
    origin = reserve(stack, socket.SOCK_STREAM)
    origin.listen(1024)
    origin.setblocking(False)
    sink = reserve(stack, socket.SOCK_DGRAM)
    sink.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4194304)
    with ExitStack() as held:
        node = configuration(DATA, held)
        proxy = {"proxy": {}}
        for name in ("http", "socks5"):
            proxy[name] = dict(address=HOST, port=reserve(held, socket.SOCK_STREAM).getsockname()[1])
    node["bandwidth_mbps"] = 1000
    for section in ("control", "tcp", "udp"):
        node[section] = dict(address=HOST, port=node[section]["port"])
    node["udp"]["max_relays"] = 128
    if args.shaped_mbps:
        node["tcp"]["port"] = 19002
        node["udp"]["port"] = 19003
    if args.example_rates:
        for section in ("tcp", "udp"):
            node[section].update(rx_bytes_per_second=2000000, tx_bytes_per_second=2000000,
                                 rx_max_burst_bytes=262144, tx_max_burst_bytes=262144)
    node["control"]["max_services_per_session"] = 256
    node["channel"] = dict(max_queued_messages=args.queue)
    node["cluster"]["node_id"] = "origin"
    dual = args.layout == "dual"
    for role in (["node", "producer", "edge"] if dual else ["node", "producer"]):
        shutil.copyfile(DATA / "revoked.json", args.output / (role + "-revoked.json"))
    node["certificate"]["revoked_file"] = "node-revoked.json"
    producer = agent_config(node["control"]["port"], "producer", args.queue)
    producer["certificate"]["revoked_file"] = "producer-revoked.json"
    producer["log"] = {"debug_enable": True}  # Record negotiated UDP fragment sizes.
    consumer = agent_config(node["control"]["port"], "client", args.queue)
    if dual:
        cert = loopback_cert(stack)
        node["certificate"].update(cert)
        producer["certificate"]["ca_file"] = consumer["certificate"]["ca_file"] = cert["server_ca_file"]
        consumer["server"]["host"] = EDGE
        consumer["log"] = {"debug_enable": True}
        edge = deepcopy(node)
        edge["cluster"].update(role="slave", node_id="edge")
        edge["certificate"]["revoked_file"] = "edge-revoked.json"
        edge["network_ports"][0]["address"] = EDGE
        for section in ("control", "tcp", "udp"):
            edge[section]["address"] = EDGE
    start(stack, args, procs, "node", node)
    start(stack, args, procs, "proxy", proxy)
    wait_log(args.output, procs, "proxy", lambda log: log.count("Proxy listening") == 2)
    wait_log(args.output, procs, "node", lambda log: "Node listening" in log)
    if dual:
        start(stack, args, procs, "edge", edge)
        wait_log(args.output, procs, "node", lambda log: "Cluster [+]" in log, timeout=12)

    definitions = [("socks5", "tls", proxy["socks5"]["port"]), ("http", "tls", proxy["http"]["port"]),
                   ("bulk", args.datagram, sink.getsockname()[1])]
    burst = None
    if args.dtls_opens:
        burst = reserve(stack, socket.SOCK_DGRAM)
        burst.setblocking(False)
        definitions.append(("burst", "dtls", burst.getsockname()[1]))
        if args.dtls_reuse:
            consumer["relay"] = {"udp_idle_timeout_ms": 350}
    definitions.extend((f"cold-{i}", "tls", origin.getsockname()[1]) for i in range(args.services - len(definitions)))
    producer["services"] = [dict(name=name, protocol=proto, target_host=HOST, target_port=port)
                            for name, proto, port in definitions]
    if args.split_udp:
        extra = deepcopy(producer)
        extra["services"] = [producer["services"].pop(2)]
        extra["certificate"]["revoked_file"] = "udp-revoked.json"
        shutil.copyfile(DATA / "revoked.json", args.output / "udp-revoked.json")
        start(stack, args, procs, "producer_udp", extra)
        wait_log(args.output, procs, "producer_udp", lambda log: "Service registered service=bulk/" in log)
    start(stack, args, procs, "producer", producer)
    wait_log(args.output, procs, "producer", lambda log:
             log.count("Service registered service=") == len(producer["services"]))
    consumer["forwards"] = []
    with ExitStack() as held:
        for name, proto, _ in definitions:
            kind = socket.SOCK_DGRAM if proto in ("udp", "dtls") else socket.SOCK_STREAM
            entry = dict(service=name, protocol=proto, listen_address=HOST,
                         listen_port=reserve(held, kind).getsockname()[1])
            if proto in ("tls", "dtls"):
                entry["peer_id"] = "test-producer"
            if dual:
                entry["path"] = ["edge", "origin"]
            consumer["forwards"].append(entry)
    ports = [item["listen_port"] for item in consumer["forwards"][:4]]
    begin = time.monotonic()
    if args.split_udp:
        extra = deepcopy(consumer)
        extra["forwards"] = [consumer["forwards"].pop(2)]
        start(stack, args, procs, "consumer_udp", extra)
    start(stack, args, procs, "consumer", consumer)
    wait_log(args.output, procs, "consumer", lambda log: len(locations(log)) == len(consumer["forwards"]), timeout=12)
    if args.split_udp:
        wait_log(args.output, procs, "consumer_udp", lambda log: "bulk" in locations(log), timeout=12)
    discovered = round((time.monotonic() - begin) * 1000, 2)
    time.sleep(6.5 if dual else .1)
    return origin, sink, burst, ports, node["udp"]["port"], discovered


async def receive(sock, size):
    reply = b""
    while len(reply) < size:
        part = await asyncio.get_running_loop().sock_recv(sock, size - len(reply))
        if not part:
            raise EOFError("proxy tunnel closed")
        reply += part
    return reply


async def open_tunnels(stack, args, origin, ports, count, offset=0, completed=None):
    """Pair each tunnel with its local origin socket by a unique client token."""
    loop = asyncio.get_running_loop()
    port = origin.getsockname()[1]
    clients = {}
    servers = {}
    latencies = []

    async def accept_one():
        sock, _ = await loop.sock_accept(origin)
        stack.enter_context(sock)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        token = await receive(sock, 8)
        servers[int.from_bytes(token, "big")] = sock
        await loop.sock_sendall(sock, token)

    async def connect(i):
        sock = stack.enter_context(socket.socket())
        sock.setblocking(False)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if args.slow_mib:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
        clients[i] = sock
        start_time = time.monotonic()
        await loop.sock_connect(sock, (HOST, ports[i % 2]))
        if i % 2:
            address = f"{HOST}:{port}"
            request = f"CONNECT {address} HTTP/1.1\r\nHost: {address}\r\n\r\n".encode()
            await loop.sock_sendall(sock, request)
            response = b"HTTP/1.1 200 Connection Established\r\n\r\n"
            if await receive(sock, len(response)) != response:
                raise RuntimeError("HTTP CONNECT failed")
        else:
            await loop.sock_sendall(sock, b"\x05\x01\x00")
            if await receive(sock, 2) != b"\x05\x00":
                raise RuntimeError("SOCKS5 negotiation failed")
            target = socket.inet_aton(HOST) + port.to_bytes(2, "big")
            await loop.sock_sendall(sock, b"\x05\x01\x00\x01" + target)
            if (await receive(sock, 10))[:4] != b"\x05\x00\x00\x01":
                raise RuntimeError("SOCKS5 CONNECT failed")
        token = i.to_bytes(8, "big")
        await loop.sock_sendall(sock, token)
        if await receive(sock, 8) != token:
            raise RuntimeError("tunnel mapping mismatch")
        end = time.monotonic()
        latencies.append(end - start_time)
        if completed is not None:
            completed.append(end)

    async def accept_all(n):
        for _ in range(n):
            await accept_one()

    for base in range(offset, offset + count, args.batch):
        indices = range(base, min(offset + count, base + args.batch))
        async with asyncio.timeout(12):
            await asyncio.gather(accept_all(len(indices)), *(connect(i) for i in indices))
    pairs = [(clients[i], servers[i]) for i in clients]
    return pairs, latencies


def associate(stack, count, port, sink):
    pairs = []
    sink.settimeout(5)
    for i in range(count):
        client = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
        client.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4194304)
        client.settimeout(5)
        client.connect((HOST, port))
        token = i.to_bytes(8, "big")
        client.send(token)
        data, address = sink.recvfrom(128)
        sink.sendto(data, address)
        if client.recv(128) != token:
            raise RuntimeError("association mapping mismatch")
        client.setblocking(False)
        pairs.append((client, address))
    sink.setblocking(False)
    return pairs


def memory(procs):
    """Sample resident and proportional memory and attribute socket counters by inode."""
    result = {}
    owners = {}
    for role, proc in procs.items():
        base = Path("/proc") / str(proc.pid)
        status = (base / "status").read_text()
        pss = (base / "smaps_rollup").read_text()
        fds = list((base / "fd").iterdir())
        result[role] = dict(rss_kib=int(re.search(r"VmRSS:\s+(\d+)", status)[1]),
                            hwm_kib=int(re.search(r"VmHWM:\s+(\d+)", status)[1]),
                            pss_kib=int(re.search(r"Pss:\s+(\d+)", pss)[1]),
                            fds=len(fds), socket_bytes=0, sockets=0, udp_sockets={})
        for fd in fds:
            try:
                link = os.readlink(fd)
            except FileNotFoundError:
                continue
            if link.startswith("socket:["):
                owners[link[8:-1]] = role
    with tempfile.TemporaryFile() as output:
        subprocess.run(["ss", "-HOnetuma", "src", "127.0.0.0/8"], stdout=output, check=True)
        output.seek(0)
        for line in output.read().decode().splitlines():
            ino = re.search(r"ino:(\d+)", line)
            if not ino or ino[1] not in owners:
                continue
            metrics = re.search(r"skmem:\(([^)]+)\)", line)
            if metrics:
                stats = dict(re.findall(r"([a-z]+)(\d+)", metrics[1]))
                item = result[owners[ino[1]]]
                item["sockets"] += 1
                if line.startswith("udp"):
                    item["udp_sockets"][ino[1]] = dict(local=line.split()[4], peer=line.split()[5],
                        receive_bytes=int(stats["r"]), receive_limit=int(stats["rb"]), drops=int(stats.get("d", 0)))
                item["socket_bytes"] += sum(int(stats.get(key, 0)) for key in ("r", "w", "f", "o"))
    # In some user namespaces ss omits UDP inode and skmem. /proc still exposes
    # the receive queue and cumulative drop counters, but no socket limit.
    for ino, row in udp_queues():
        if ino not in owners:
            continue
        item = result[owners[ino]]
        if ino not in item["udp_sockets"]:
            item["udp_sockets"][ino] = dict(local=row[1], peer=row[2], receive_limit=None,
                receive_bytes=int(row[4].split(":")[1], 16), drops=int(row[-1]))
            item["sockets"] += 1
            item["socket_bytes"] += sum(int(x, 16) for x in row[4].split(":"))
    return result


def usage(procs, before, seconds):
    used = cpu(procs) - before
    total = {role: round(sum(ns for key, ns in used.items() if key.startswith(role + "/")) / 1e7 / seconds, 2)
             for role in procs}
    total["driver"] = round(used["driver"] / 1e7 / seconds, 2)
    return dict(seconds=round(seconds, 4), cpu_pct=total,
                threads_pct={key: round(value / 1e7 / seconds, 2) for key, value in used.items()})


def packet_drops(procs, per_socket, queues):
    """Count drops on all UDP sockets held by the workload's processes."""
    counters = {"socket:[" + ino + "]": int(row[-1]) for ino, row in queues}
    totals = {}
    for role, pid in {**{k: p.pid for k, p in procs.items()}, "driver": os.getpid()}.items():
        totals[role] = 0
        for fd in (Path("/proc") / str(pid) / "fd").iterdir():
            try:
                identity = os.readlink(fd)
                if identity in counters:
                    per_socket[identity[8:-1]] = (role, counters[identity])
                    totals[role] += counters[identity]
            except FileNotFoundError:
                continue
    return totals


def drop_snapshot(procs, sink, node_port, per_socket):
    """Use one kernel snapshot for the port and inode counters at a window boundary."""
    queues = list(udp_queues())
    return udp_drops(sink, node_port, queues), packet_drops(procs, per_socket, queues)


def stream_phase(args, procs, streams, datagrams, sink, node_port, tcp_rate, udp_rate, started=None):
    """Pace both downloads. Count in-window payload separately from late arrivals."""
    duration = args.seconds
    sent = [0, 0]
    received = [0, 0]
    in_window = [0, 0]
    sizes = (TCP_SIZE, args.packet)
    padding = [bytes(size - STAMP.size) for size in sizes]
    delays = [[], []]
    rates = (tcp_rate * 125000 / TCP_SIZE, udp_rate * 125000 / args.packet)
    seen = set()
    partial = [bytearray() for _ in streams]
    next_seq = list(range(len(streams)))
    clients = {client.fileno(): (i, client) for i, (client, _) in enumerate(streams)}
    packets = {client.fileno(): (i, client) for i, (client, _) in enumerate(datagrams)}
    initial, final = {}, {}
    drops, all_drops = drop_snapshot(procs, sink, node_port, initial)
    if args.uplink:
        packets = {sink.fileno(): (None, sink)}
        indexes = {address: i for i, (_, address) in enumerate(datagrams)}
    with select.epoll() as poll:
        for fd in [*clients, *packets]:
            poll.register(fd, select.EPOLLIN)
        before = cpu(procs)
        begin = time.monotonic()
        if started:
            started(begin)
        deadline = begin + duration
        window = None
        peaks = {}
        next_sample = begin
        while True:
            now = time.monotonic()
            if now >= next_sample and now < deadline:
                for ino, row in udp_queues():
                    peaks[ino] = max(peaks.get(ino, 0), int(row[4].split(":")[1], 16))
                next_sample = now + .05
            if window is None and now >= deadline:
                window = usage(procs, before, now - begin)
            if window is None:
                for kind, rate in enumerate(rates):
                    due = min(int((now - begin) * rate) + 1, int(rate * duration))
                    for seq in range(sent[kind], min(due, sent[kind] + 64)):
                        payload = STAMP.pack(seq, time.monotonic_ns()) + padding[kind]
                        try:
                            if kind:
                                source, endpoint = datagrams[seq % len(datagrams)]
                                size = source.send(payload) if args.uplink else sink.sendto(payload, endpoint)
                            else:
                                size = streams[seq % len(streams)][1].send(payload)
                        except BlockingIOError:
                            break
                        if size != len(payload):
                            raise RuntimeError("short load generator write")
                        sent[kind] += 1
            events = poll.poll(0)
            for fd, _ in events:
                if fd in clients:
                    i, client = clients[fd]
                    data = client.recv(131072)
                    if not data:
                        raise EOFError("stream lost during download")
                    buf = partial[i]
                    buf.extend(data)
                    while len(buf) >= TCP_SIZE:
                        seq, stamp = STAMP.unpack_from(buf)
                        if seq != next_seq[i] or buf[STAMP.size:TCP_SIZE] != padding[0]:
                            raise RuntimeError("invalid TCP data")
                        del buf[:TCP_SIZE]
                        next_seq[i] += len(streams)
                        delays[0].append((time.monotonic_ns() - stamp) * 1e-9)
                        received[0] += 1
                        if time.monotonic() < deadline:
                            in_window[0] += 1
                else:
                    i, client = packets[fd]
                    for _ in range(64):
                        try:
                            if args.uplink:
                                data, address = client.recvfrom(65536)
                                i = indexes[address]
                            else:
                                data = client.recv(65536)
                        except BlockingIOError:
                            break
                        seq, stamp = STAMP.unpack_from(data)
                        if (seq >= sent[1] or seq in seen or seq % len(datagrams) != i or
                                data[STAMP.size:] != padding[1]):
                            raise RuntimeError("duplicate or invalid UDP data")
                        seen.add(seq)
                        delays[1].append((time.monotonic_ns() - stamp) * 1e-9)
                        received[1] += 1
                        if time.monotonic() < deadline:
                            in_window[1] += 1
            if window is not None and received[0] == sent[0] and (received[1] == sent[1] or now > deadline + .5):
                break
            if now > deadline + 5:
                raise TimeoutError("TCP drain timed out")
            if not events:
                time.sleep(.00025)
    for i, name in enumerate(("tcp", "udp")):
        window[name] = dict(target_mbps=[tcp_rate, udp_rate][i], sent=sent[i], received=received[i],
                            offered_mbps=round(sent[i] * sizes[i] * 8 / duration / 1e6, 3),
                            goodput_mbps=round(in_window[i] * sizes[i] * 8 / duration / 1e6, 3),
                            lost=sent[i] - received[i], **timings(delays[i]))
    last_drops, last_all = drop_snapshot(procs, sink, node_port, final)
    window["udp_drops"] = {k: v - drops[k] for k, v in last_drops.items()}
    window["window_start"] = begin
    window["window_end"] = deadline
    window["process_drops"] = {k: v - all_drops[k] for k, v in last_all.items()}
    window["socket_drops"] = {ino: dict(role=role, drops=drops - initial.get(ino, (role, 0))[1])
                              for ino, (role, drops) in final.items()}
    window["udp_rx_sampled_peak_bytes"] = peaks
    window["closed_udp_inodes"] = sorted(initial.keys() - final.keys())
    window["mem_available_kib"] = int(re.search(r"MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text())[1])
    if args.shaped_mbps:
        window["qdisc"] = subprocess.check_output(["tc", "-s", "qdisc", "show", "dev", "lo"], text=True)
    window["memory"] = memory(procs)
    return window


async def with_churn(stack, args, origin, burst, ports, traffic):
    """Use the data driver's actual time window for both open workloads."""
    loop = asyncio.get_running_loop()
    started = loop.create_future()
    worker = asyncio.create_task(asyncio.to_thread(stream_phase, *traffic,
        lambda begin: loop.call_soon_threadsafe(started.set_result, begin)))
    await asyncio.wait((worker, started), return_when=asyncio.FIRST_COMPLETED)
    if not started.done():
        return await worker
    begin = started.result()
    deadline = begin + args.seconds
    dtls_clients = []
    latencies, completed = [], []
    attempted = 0
    interval = 1 if burst else .2
    batch_size = args.dtls_opens or args.opens // 5
    wave = 0
    while not worker.done():
        target = max(wave, int((time.monotonic() - begin) / interval))
        if target * interval >= args.seconds:
            break
        await asyncio.sleep(max(0, begin + target * interval - time.monotonic()))
        if time.monotonic() >= deadline:
            break
        offset = args.connections + attempted
        attempted += batch_size
        if burst:
            if not args.dtls_reuse:
                dtls_clients.clear()
            while len(dtls_clients) < batch_size:
                client = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
                client.setblocking(False)
                client.connect((HOST, ports[3]))
                dtls_clients.append(client)
            async def handshake(index, client):
                start = time.monotonic()
                token = (offset + index).to_bytes(8, "big")
                await loop.sock_sendall(client, token)
                if await loop.sock_recv(client, 128) != token:
                    raise RuntimeError("DTLS burst reply mismatch")
                completed.append(time.monotonic())
                latencies.append(completed[-1] - start)

            async def echo():
                for _ in dtls_clients:
                    data, addr = await loop.sock_recvfrom(burst, 128)
                    await loop.sock_sendto(burst, data, addr)

            try:
                async with asyncio.timeout(3):
                    await asyncio.gather(echo(), *(handshake(i, c) for i, c in enumerate(dtls_clients)))
            except TimeoutError:
                break
        else:
            with ExitStack() as batch:
                _, samples = await open_tunnels(batch, args, origin, ports, batch_size, offset, completed)
                latencies.extend(samples)
        wave = target + 1
    result = await worker
    in_window = sum(t <= deadline for t in completed)
    result["churn"] = dict(protocol="dtls" if burst else "tls",
                           planned=math.ceil(args.seconds / interval) * batch_size, attempted=attempted,
                           opened=len(completed), in_window=in_window, late=len(completed) - in_window,
                           failed=attempted - len(completed), **timings(latencies))
    return result


def stalled_readers(procs, streams, mib, readers):
    """Bound the total volume sent to clients that deliberately stop reading."""
    count = min(len(streams), readers)
    payload = bytes(32768)
    totals = [0] * count
    until = time.monotonic() + 8
    while min(totals) < mib * 1048576 and time.monotonic() < until:
        for i, (_, server) in enumerate(streams[:count]):
            if totals[i] < mib * 1048576:
                try:
                    totals[i] += server.send(payload[:mib * 1048576 - totals[i]])
                except BlockingIOError:
                    continue
        time.sleep(.002)
    time.sleep(.7)
    return dict(slow_readers=count, offered_bytes=sum(totals), memory=memory(procs))


def experiment(stack, args, procs, publish):
    origin, sink, burst, ports, node_port, discovered = setup(stack, args, procs)
    runner = stack.enter_context(asyncio.Runner())
    publish({"stage": "ready", "discover_ms": discovered, "memory": memory(procs),
             "affinity": {k: sorted(os.sched_getaffinity(p.pid)) for k, p in procs.items()}})
    before = cpu(procs)
    t = time.monotonic()
    streams, delays = runner.run(open_tunnels(stack, args, origin, ports, args.connections))
    cold = usage(procs, before, time.monotonic() - t) if streams else {}
    publish(dict(stage="connect", **cold, **timings(delays), connections=len(streams), memory=memory(procs)))
    datagrams = associate(stack, args.flows, ports[2], sink)
    if args.layout == "dual":
        if "Node link selecting" not in read_log(args.output, "node"):
            raise RuntimeError("Expected a real NodeLink")
    for tcp, udp in args.loads:
        traffic = (args, procs, streams, datagrams, sink, node_port, tcp, udp)
        if args.opens or args.dtls_opens:
            data = runner.run(with_churn(stack, args, origin, burst, ports, traffic))
        else:
            data = stream_phase(*traffic)
        publish(dict(stage="traffic", **data))
    if args.slow_mib:
        publish(dict(stage="stalled", **stalled_readers(procs, streams, args.slow_mib, args.slow_clients)))
    for role in procs:
        log = read_log(args.output, role)
        if "Control [x]" in log or "queue full" in log:
            raise RuntimeError(f"control connection failed in {role}")


def load_pair(value):
    tcp, udp = map(int, value.split("+"))
    if min(tcp, udp) < 0:
        raise ValueError("negative rate")
    return tcp, udp


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--layout", choices=["shared", "node", "dual"], default="shared")
    parser.add_argument("--cloud", default="2,3", help="CPU list for server under test")
    parser.add_argument("--peer", default="0,1", help="CPU list for clients and traffic generator")
    parser.add_argument("--services", type=int, default=200)
    parser.add_argument("--connections", type=int, default=100, help="total tunnels split evenly across proxies")
    parser.add_argument("--flows", type=int, default=2, help="UDP associations")
    parser.add_argument("--batch", type=int, default=16)
    parser.add_argument("--shaped-mbps", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument("--example-rates", action="store_true", help="use the example 2 MB/s per relay per direction")
    parser.add_argument("--queue", type=int, default=512)
    parser.add_argument("--datagram", choices=["udp", "dtls"], default="udp")
    parser.add_argument("--split-udp", action="store_true", help="put the datagram service on its own pair of Agents")
    parser.add_argument("--loads", type=load_pair, nargs="+", default=[(0, 0), (40, 60), (100, 100)],
                        help="aggregate TCP+UDP application Mbps for each phase")
    parser.add_argument("--packet", type=int, default=1400)
    parser.add_argument("--seconds", type=float, default=4)
    parser.add_argument("--opens", type=int, default=0, help="extra short tunnels/s in five waves per second")
    parser.add_argument("--dtls-opens", type=int, default=0, help="independent DTLS associations per second")
    parser.add_argument("--dtls-reuse", action="store_true", help="repeat the DTLS burst after idle expiry")
    parser.add_argument("--worker-delay", action="store_true", help="sample Agent timers in a benchmark build")
    parser.add_argument("--uplink", action="store_true", help="reverse the UDP load direction")
    parser.add_argument("--producer-binary", type=Path)
    parser.add_argument("--consumer-binary", type=Path)
    parser.add_argument("--slow-mib", type=int, default=0, help="additional MiB per stalled client")
    parser.add_argument("--slow-clients", type=int, default=32)
    args = parser.parse_args()
    for role in ("producer_binary", "consumer_binary"):
        if path := getattr(args, role):
            setattr(args, role, path.resolve())
    if args.dtls_reuse and not args.dtls_opens:
        parser.error("--dtls-reuse requires --dtls-opens")
    if args.dtls_opens and (args.opens or args.split_udp or args.services < 4 or args.dtls_opens < 0
                            or len(args.loads) != 1 or args.dtls_opens * math.ceil(args.seconds) + args.flows > 128):
        parser.error("DTLS churn requires one load, four services, no TLS churn/split and at most 128 associations")
    if args.opens < 0 or args.opens % 5 or args.connections + args.opens // 5 > 512:
        parser.error("short tunnel rate must be a nonnegative multiple of five within proxy capacity")
    if not (3 <= args.services <= 256 and 0 <= args.connections <= 512 and 0 <= args.flows <= 32
            and 32 <= args.packet <= 8192 and 1 <= args.slow_clients <= 80
            and 0 <= args.slow_mib <= 6 and args.seconds >= 1 and args.batch > 0):
        parser.error("invalid size, connection count or duration")
    if (not args.connections and (args.slow_mib or any(t for t, _ in args.loads))) or (
            not args.flows and any(u for _, u in args.loads)):
        parser.error("positive load requires at least one corresponding connection")
    args.build_dir = args.build_dir.resolve()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "args.json").write_text(json.dumps(vars(args), default=str, indent=2))
    os.sched_setaffinity(0, {int(i) for i in args.peer.split(",")})
    windows = []
    with (args.output / "results.jsonl").open("w") as output, ExitStack() as stack:
        def publish(row):
            if row["stage"] == "traffic":
                windows.append((row["window_start"], row["window_end"]))
            print(json.dumps(row), file=output, flush=True)
            print(args.output.name, row["stage"], row.get("cpu_pct", {}), row.get("p95_ms", ""),
                  *(row[k]["goodput_mbps"] for k in ("tcp", "udp") if k in row),
                  row.get("udp", {}).get("lost", ""), flush=True)
        experiment(stack, args, {}, publish)
    if args.worker_delay:
        with (args.output / "results.jsonl").open("a") as output:
            for begin, end in windows:
                delays = {}
                for path in args.output.glob("*.delay"):
                    samples = [int(delta) / 1e6 for stamp, delta in
                               (line.split() for line in path.read_text().splitlines()) if begin <= int(stamp) / 1e6 < end]
                    delays[path.stem] = dict(samples=len(samples), **timings(samples))
                print(json.dumps(dict(stage="worker_delay", window_start=begin, timers=delays)), file=output)


if __name__ == "__main__":
    main()
