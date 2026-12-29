#!/usr/bin/env python3
"""Linux loopback benchmark for service discovery, relay bursts and steady echo RTT."""

import argparse
import asyncio
from collections import Counter
from contextlib import ExitStack
import json
import math
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "test/data"
HOST = "127.0.0.1"
sys.path.insert(0, str(ROOT / "test/node"))
from node_process_test import configuration, reserve


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=6)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def launch(stack, directory, build, name, config, *, command_prefix=(), binary=None, env=None):
    component = "node" if name in ("node", "edge") else "proxy" if name == "proxy" else "agent"
    binary = binary or build / component / ("relayweave-" + component)
    path = directory / (name + ".json")
    path.write_text(json.dumps(config, indent=2))
    log = stack.enter_context((directory / (name + ".log")).open("w"))
    process = subprocess.Popen([*command_prefix, binary, path], cwd=directory, env=env,
                               stdout=log, stderr=subprocess.STDOUT)
    stack.callback(stop, process)
    return process


def read_log(directory, name):
    return (directory / (name + ".log")).read_text(errors="replace")


def wait_log(directory, processes, name, ready, timeout=5):
    deadline = time.monotonic() + timeout
    while True:
        log = read_log(directory, name)
        for role, process in processes.items():
            if process.poll() is not None:
                raise RuntimeError(f"{role} exited\n{read_log(directory, role)[-1000:]}")
        if ready(log):
            return log
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{name} startup timed out\n{log[-1000:]}")
        time.sleep(.001)


def resources(processes):
    result = {}
    for role, process in processes.items():
        base = Path("/proc") / str(process.pid)
        rss = re.search(r"VmRSS:\s+(\d+)", (base / "status").read_text())
        result[role] = dict(rss_kib=int(rss[1]), fds=len(list((base / "fd").iterdir())))
    return result


def udp_queues():
    for line in Path("/proc/net/udp").read_text().splitlines()[1:]:
        row = line.split()
        yield row[9], row


def udp_drops(target, node_port, queues=None):
    """Read cumulative kernel drops for the benchmark's two shared loopback sockets."""
    ports = {target.getsockname()[1]: "echo", node_port: "node"}
    result = {}
    loopback = int.from_bytes(socket.inet_aton(HOST), sys.byteorder)
    if queues is None:
        queues = udp_queues()
    for _, fields in queues:
        address, port = fields[1].split(":")
        if int(address, 16) == loopback and int(port, 16) in ports:
            result[ports[int(port, 16)]] = int(fields[-1])
    if set(result) != {"node", "echo"}:
        raise RuntimeError("UDP socket counters unavailable")
    return result


def cpu(processes):
    result = Counter()
    for role, process in processes.items():
        for task in (Path("/proc") / str(process.pid) / "task").iterdir():
            name = (task / "comm").read_text().strip()
            result[f"{role}/{name}"] += int((task / "schedstat").read_text().split()[0])
    result["driver"] = time.process_time_ns()
    return result


def timings(samples):
    if not samples:
        return {}
    samples.sort()
    return {f"p{p}_ms": round(samples[math.ceil(p / 100 * len(samples)) - 1] * 1000, 3)
            for p in (50, 95, 99, 100)}


def locations(log):
    current = log.rsplit("Control [+]", 1)[-1]
    if "Control [x]" in current:
        return set()
    return set(re.findall(r"Service located service=([^/]+)/", current))


class DatagramEcho(asyncio.DatagramProtocol):
    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.transport.sendto(data, addr)


async def stream_echo(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        writer.close()


async def exercise(stack, args, processes, target, ports, node_udp_port):
    loop = asyncio.get_running_loop()
    datagram = target.type == socket.SOCK_DGRAM
    if datagram:
        if args.echo_rcvbuf:
            target.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, args.echo_rcvbuf)
        transport, _ = await loop.create_datagram_endpoint(DatagramEcho, sock=target)
        stack.callback(transport.close)
    else:
        server = await asyncio.start_server(stream_echo, sock=target, backlog=2048)
        stack.callback(server.close)

    sockets = {}
    for i in range(args.connections):
        client = stack.enter_context(socket.socket(socket.AF_INET, target.type))
        client.setblocking(False)
        if not datagram:
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sockets[i] = client

    async def exchange(i, sequence):
        client = sockets[i]
        payload = i.to_bytes(4, "big") + sequence.to_bytes(4, "big") + bytes(args.size - 8)
        start = time.monotonic()
        if sequence == 0:
            await loop.sock_connect(client, (HOST, ports[i % len(ports)]))
        await loop.sock_sendall(client, payload)
        reply = await loop.sock_recv(client, len(payload) + int(datagram))
        while not datagram and len(reply) < len(payload):
            more = await loop.sock_recv(client, len(payload) - len(reply))
            if not more:
                raise EOFError
            reply += more
        if reply != payload:
            raise ValueError("echo mismatch")
        return time.monotonic() - start

    async def phase(start, count, width):
        samples = []
        errors = Counter()

        async def run(i):
            for sequence in range(start, start + count):
                try:
                    async with asyncio.timeout(args.timeout):
                        samples.append(await exchange(i, sequence))
                except (TimeoutError, EOFError, OSError, ValueError) as exc:
                    errors[type(exc).__name__] += 1
                    sockets.pop(i).close()
                    return

        before = cpu(processes)
        begin = time.monotonic()
        indices = list(sockets)
        for offset in range(0, len(indices), width):
            await asyncio.gather(*(run(i) for i in indices[offset:offset + width]))
        elapsed = time.monotonic() - begin
        used = cpu(processes) - before
        return dict(ok=len(samples), errors=dict(errors), wall_ms=round(1000 * elapsed, 3),
                    rps=round(len(samples) / elapsed), **timings(samples),
                    cpu_ms={key: round(ns / 1e6, 2) for key, ns in used.items()})

    result = {"first": await phase(0, 1, args.batch or args.connections)}
    result["active"] = resources(processes)
    if datagram:
        result["echo_rcvbuf"] = target.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)
        result["first"]["udp_drops"] = udp_drops(target, node_udp_port)
    if sockets and args.rounds:
        result["steady"] = await phase(1, args.rounds, len(sockets))
        if datagram:
            drops = udp_drops(target, node_udp_port)
            result["steady"]["udp_drops"] = {key: value - result["first"]["udp_drops"][key]
                                             for key, value in drops.items()}
    return result


def agent_config(port, identity, queue):
    prefix = str(DATA / ("tls_channel_test_" + identity))
    config = dict(server=dict(host=HOST, port=port),
                  certificate=dict(ca_file=str(DATA / "tls_channel_test_ca.pem"),
                                   business_ca_file=str(DATA / "tls_channel_test_client_ca.pem"),
                                   certificate_chain=prefix + ".pem", private_key=prefix + ".key"))
    if queue:
        config["channel"] = dict(max_queued_messages=queue)
    return config


def measure(stack, args, directory, count, protocol, processes):
    datagram = protocol in ("udp", "dtls")
    kind = socket.SOCK_DGRAM if datagram else socket.SOCK_STREAM
    target = reserve(stack, kind)
    with ExitStack() as reservations:
        node = configuration(DATA, reservations)
    # Drop the integration fixture's intentionally small limits and traffic shaping.
    for section in ("control", "tcp", "udp"):
        node[section] = dict(address=HOST, port=node[section]["port"])
    node["udp"]["max_relays"] = 1024
    if args.tcp_limit:
        node["tcp"]["max_relays"] = args.tcp_limit
    if args.per_session:
        node["control"]["max_services_per_session"] = args.per_session
    if args.node_queue:
        node["channel"] = dict(max_queued_messages=args.node_queue)
    for role in ("node", "producer"):
        shutil.copyfile(DATA / "revoked.json", directory / (role + "-revoked.json"))
    node["certificate"]["revoked_file"] = "node-revoked.json"
    port = node["control"]["port"]
    producer = agent_config(port, "producer", args.agent_queue)
    producer["certificate"]["revoked_file"] = "producer-revoked.json"
    names = [f"bench-{i:04d}" for i in range(count)]
    producer["services"] = [dict(name=name, protocol=protocol, target_host=HOST,
                                 target_port=target.getsockname()[1]) for name in names]

    processes["node"] = launch(stack, directory, args.build_dir, "node", node)
    wait_log(directory, processes, "node", lambda log: "Node listening" in log)
    start = time.monotonic()
    processes["producer"] = launch(stack, directory, args.build_dir, "producer", producer)
    log = wait_log(directory, processes, "producer", lambda log:
                   log.count("Service registered service=") + log.count("Service registration rejected") >= count)
    result = dict(registered=log.count("Service registered service="),
                  rejected=log.count("Service registration rejected"),
                  publish_ms=round((time.monotonic() - start) * 1000, 2))
    if result["registered"] != count:
        return result

    peer = dict(peer_id="test-producer") if protocol in ("tls", "dtls") else {}
    consumers = {}
    with ExitStack() as reservations:
        for i in range(args.consumers):
            ports = [reserve(reservations, kind).getsockname()[1] for _ in names]
            config = agent_config(port, "client", args.agent_queue)
            config["forwards"] = [dict(service=name, protocol=protocol, listen_address=HOST,
                                       listen_port=p, **peer) for name, p in zip(names, ports)]
            consumers[f"consumer{i}" if i else "consumer"] = config

    before = cpu(processes)
    start = time.monotonic()
    for name, config in consumers.items():
        processes[name] = launch(stack, directory, args.build_dir, name, config)
    result["located"] = 0
    for name in consumers:
        log = wait_log(directory, processes, name, lambda log:
                       len(locations(log)) == count or log.count("Control [x]") >= 2)
        result["located"] += len(locations(log))
    if result["located"] == count * args.consumers:
        result["discover_ms"] = round((time.monotonic() - start) * 1000, 2)
        time.sleep(.05)
        used = cpu(processes) - before
        result["node_discovery_cpu_ms"] = round(used["node/node-control"] / 1e6, 2)
        control_ns = sum(used[f"{name}/agent-control"] for name in consumers)
        result["consumer_control_cpu_ms"] = round(control_ns / 1e6, 2)
        result["idle"] = resources(processes)
        if args.connections:
            runner = stack.enter_context(asyncio.Runner())
            result.update(runner.run(exercise(stack, args, processes, target, ports, node["udp"]["port"])))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--services", nargs="+", type=int, default=[1, 16, 64, 100, 101, 256])
    parser.add_argument("--protocol", nargs="+", choices=["tcp", "tls", "udp", "dtls"], default=["tcp"])
    parser.add_argument("--per-session", type=int, default=0, help="Node registration cap, 0 uses binary default")
    parser.add_argument("--agent-queue", type=int, default=0)
    parser.add_argument("--node-queue", type=int, default=0)
    parser.add_argument("--tcp-limit", type=int, default=0)
    parser.add_argument("--consumers", type=int, default=1, help="parallel discovery clients (control only if >1)")
    parser.add_argument("--connections", type=int, default=0, help="0 measures control only")
    parser.add_argument("--batch", type=int, default=0, help="open in waves, 0 opens all at once")
    parser.add_argument("--rounds", type=int, default=0, help="additional echoes per successful connection")
    parser.add_argument("--size", type=int, default=64)
    parser.add_argument("--echo-rcvbuf", type=int, default=0, help="UDP echo target SO_RCVBUF, 0 keeps OS default")
    parser.add_argument("--timeout", type=float, default=3, help="seconds per echo")
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    if args.consumers < 1 or (args.consumers > 1 and args.connections):
        parser.error("use one consumer for echo measurements")
    if (not all(1 <= n <= 256 for n in args.services) or not 8 <= args.size <= 32768 or
            min(args.connections, args.batch, args.rounds, args.echo_rcvbuf) < 0 or args.timeout <= 0 or args.repeats < 1):
        parser.error("check service count (1..256), payload (8..32768), load and timing arguments")
    args.build_dir = args.build_dir.resolve()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "args.json").write_text(json.dumps(vars(args), default=str, indent=2))
    with (args.output / "results.jsonl").open("w") as results:
        for repeat in range(1, args.repeats + 1):
            for protocol in args.protocol:
                for count in args.services:
                    directory = args.output / f"{protocol}-{count}-{repeat}"
                    directory.mkdir()
                    processes = {}
                    with ExitStack() as stack:
                        row = measure(stack, args, directory, count, protocol, processes)
                        row.update(repeat=repeat, protocol=protocol, services=count)
                        for role in processes:
                            log = read_log(directory, role)
                            row[role + "_overflows"] = log.count("TLS queue full") + log.count("receive queue is full")
                            row[role + "_disconnects"] = log.count("Control [x]")
                    print(json.dumps(row), file=results, flush=True)
                    print(directory.name, "registered", row["registered"], "located", row.get("located", "-"),
                          "discovery ms", row.get("discover_ms", "-"), "first replies", row.get("first", {}).get("ok", "-"),
                          "steady replies", row.get("steady", {}).get("ok", "-"), flush=True)


if __name__ == "__main__":
    main()
