#!/usr/bin/env python3
"""Compare TLS server write timing or TLS vs synthetic TCP on a dedicated Linux test port."""

import argparse
import ipaddress
import json
from pathlib import Path
import socket
import ssl
import struct
import time


# Sizes in bytes (client request, server response). Repeat in reverse order.
DELIVERY = {"32/32": (32, 32), "517/32": (517, 32),
            "517/1000": (517, 1000), "32/1000": (32, 1000)}


def info(sock):
    # Linux tcp_info, including optional counters on newer kernels.
    data = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 160)
    return dict(mss=struct.unpack_from("=I", data, 16)[0],
                ts=bool(data[5] & 1),
                acked=struct.unpack_from("=Q", data, 120)[0] if len(data) >= 128 else None,
                retrans=struct.unpack_from("=I", data, 100)[0],
                data_in=struct.unpack_from("=I", data, 152)[0] if len(data) >= 156 else None)


def send_flight(sock, data, gap_ms, row, limit):
    before = info(sock)
    size = before["mss"]
    row.update(flight=len(data), first_write=size, rest=len(data) - size)
    if not 0 < size < len(data):
        raise ValueError("first server output is not larger than one MSS")
    limit()
    sock.sendall(data[:size])
    sent = time.monotonic()
    if gap_ms:
        time.sleep(gap_ms / 1000.0)
    ack = info(sock)["acked"]
    if ack is not None:
        row["acked_before_rest"] = ack - before["acked"]
    limit()
    row["gap_ms"] = round((time.monotonic() - sent) * 1000, 2)
    sock.sendall(data[size:])


def tcp_control(sock, server, gap_ms, row, limit):
    # No TLS data, keys or application traffic. Use the same prefix at each size.
    sizes = DELIVERY.get(row["case"])
    up, down = sizes or (517, 1854)
    request = b"RelayWeave TCP test request".ljust(up, b".")
    response = b"RelayWeave TCP test response".ljust(down, b".")
    row.update(request_bytes=up, response_bytes=down)

    def expect(data):
        offset = 0
        while offset < len(data):
            limit()
            part = sock.recv(len(data) - offset)
            if not part:
                raise EOFError("peer closed")
            row["received"] += len(part)
            if part != data[offset:offset + len(part)]:
                raise ValueError("unexpected test bytes; check both scripts and modes")
            offset += len(part)

    if server:
        row["stage"] = "request"
        expect(request)
        row["stage"] = "response"
        if sizes:
            # One write removes the second send as a variable. The kernel may still segment.
            limit()
            sock.sendall(response)
        else:
            send_flight(sock, response, gap_ms, row, limit)
        row["stage"] = "confirmation"
        expect(b"C")
    else:
        limit()
        sock.sendall(request)
        row["stage"] = "response"
        expect(response)
        row["stage"] = "confirmation"
        limit()
        sock.sendall(b"C")
    row["stage"] = "ok"


def trial(sock, context, host, case, gap_ms):
    server = host is None
    start = time.monotonic()
    deadline = start + 6
    row = dict(case=case, stage="handshake", received=0)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def limit():
        left = deadline - time.monotonic()
        if left <= 0:
            raise socket.timeout("trial deadline")
        sock.settimeout(left)

    def flush():
        if not outgoing.pending:
            return
        data = outgoing.read()
        if server and "flight" not in row:
            send_flight(sock, data, gap_ms, row, limit)
        else:
            limit()
            sock.sendall(data)

    def run(operation):
        while True:
            try:
                value = operation()
            except ssl.SSLWantReadError:
                flush()
                limit()
                chunk = sock.recv(16384)
                if not chunk:
                    raise EOFError("peer closed")
                row["received"] += len(chunk)
                incoming.write(chunk)
                continue
            flush()
            return value

    def tls_trial():
        run(tls.do_handshake)
        row.update(stage="confirmation", tls=tls.version())
        # Only count success after both sides exchanged application data over mTLS.
        if server:
            run(lambda: tls.write(b"S"))
            if run(lambda: tls.read(1)) != b"C":
                raise ValueError("missing client confirmation")
        else:
            if run(lambda: tls.read(1)) != b"S":
                raise ValueError("missing server confirmation")
            run(lambda: tls.write(b"C"))
        row["stage"] = "ok"
        try:
            tls.unwrap()
        except ssl.SSLWantReadError:
            pass
        flush()

    try:
        if case == "TCP" or case in DELIVERY:
            tcp_control(sock, server, gap_ms, row, limit)
        else:
            incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
            tls = context.wrap_bio(incoming, outgoing, server_side=server, server_hostname=host)
            tls_trial()
    except (OSError, ValueError, EOFError) as exc:
        row["error"] = type(exc).__name__ + ": " + str(exc)
    row.update(elapsed_ms=round((time.monotonic() - start) * 1000), **info(sock))
    return row


def connect_trial(conn, host, port, case):
    conn.settimeout(6)
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1000)
    target = "{}:{}".format(host, port)
    print("Connecting to {} (case {}, 6s timeout)".format(target, case), flush=True)
    start = time.monotonic()
    try:
        conn.connect((host, port))
    except OSError as exc:
        print(json.dumps(dict(case=case, stage="connect", target=target,
                              elapsed_ms=round((time.monotonic() - start) * 1000),
                              error=type(exc).__name__ + ": " + str(exc))), flush=True)
        return False
    print("TCP connected {}:{} -> {}".format(*conn.getsockname(), target), flush=True)
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen", type=ipaddress.IPv4Address, help="Node's local IPv4, server mode")
    parser.add_argument("--peer", type=ipaddress.IPv4Address, help="only accept this client's public IPv4")
    parser.add_argument("--port", type=int, required=True, help="dedicated test port, not the control port")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--gap-ms", type=int, default=250, help="server delay for B or both comparison cases")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--compare-tcp", action="store_true",
                      help="run TLS, synthetic TCP, synthetic TCP, TLS with the same server delay")
    mode.add_argument("--delivery", action="store_true",
                      help="single-write synthetic TCP requests and replies, varying each direction separately")
    args = parser.parse_args()
    server = args.listen is not None
    if server != (args.peer is not None):
        parser.error("--listen and --peer must be supplied together")
    if not 1 <= args.gap_ms <= 1000 or not 1024 <= args.port <= 65535:
        parser.error("gap must be 1..1000 ms and port 1024..65535")
    cfg = args.config or Path("/etc/relayweave/" + ("node.json" if server else "agent.json"))
    config = json.loads(cfg.read_text(encoding="utf-8"))
    if args.port == config["control" if server else "server"]["port"]:
        parser.error("choose a separate test port")
    if args.delivery:
        context = None
        cases = tuple(DELIVERY)
    else:
        cert = config["certificate"]
        purpose = ssl.Purpose.CLIENT_AUTH if server else ssl.Purpose.SERVER_AUTH
        context = ssl.create_default_context(purpose, cafile=str(cfg.parent / cert["ca_file"]))
        context.verify_mode = ssl.CERT_REQUIRED
        context.load_cert_chain(str(cfg.parent / cert["certificate_chain"]), str(cfg.parent / cert["private_key"]))
        cases = ("TLS", "TCP") if args.compare_tcp else ("A", "B")
    rows = []
    with socket.socket() as listener:
        if server:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((str(args.listen), args.port))
            listener.listen(2)
            print("Ready on {}:{} for {} (150s total)".format(args.listen, args.port, args.peer), flush=True)
            end = time.monotonic() + 150
        else:
            host = str(ipaddress.IPv4Address(config["server"]["host"]))
        for case in cases + cases[::-1]:
            if server:
                while True:
                    left = end - time.monotonic()
                    try:
                        if left <= 0:
                            raise socket.timeout()
                        listener.settimeout(left)
                        conn, peer = listener.accept()
                    except socket.timeout:
                        print(json.dumps(dict(case=case, stage="accept", expected_peer=str(args.peer),
                                              port=args.port, error="150s listener deadline expired")), flush=True)
                        return 1
                    if peer[0] == str(args.peer):
                        print("Accepted {} TCP {}:{}".format(case, *peer), flush=True)
                        break
                    conn.close()
                    print("Rejected TCP {}:{} (expected {})".format(*peer, args.peer), flush=True)
            else:
                if rows:
                    time.sleep(1)
                conn = socket.socket()
            with conn:
                if not server and not connect_trial(conn, host, args.port, case):
                    return 1  # No trial ran. Keep both ends from assigning different cases.
                row = trial(conn, context, None if server else host, case, 0 if case == "A" else args.gap_ms)
                print(json.dumps(row, sort_keys=True), flush=True)
                rows.append(row)
    for case in cases:
        group = [r for r in rows if r["case"] == case]
        print(case, "ok={}/2".format(sum(r["stage"] == "ok" for r in group)),
              "received={}".format([r["received"] for r in group]),
              "acked={}".format([r["acked"] for r in group]))
    return int(any("error" in r for r in rows))


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError) as error:
        raise SystemExit("Test stopped: {}".format(error))
