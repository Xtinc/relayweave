#!/usr/bin/env python3
"""Linux control-path A/B test. Uses only the configured Agent endpoint and Python 3.6+ stdlib."""

import argparse
import ipaddress
import json
from pathlib import Path
import socket
import ssl
import struct
import sys
import time


# WireMessage: big-endian length followed by nlohmann's CBOR command/params map.
IDENTIFY = b"\xa2\x67command\x6fserver.identify\x66params\xa0"
IDENTIFIED = b"\xa2\x67command\x71server.identified\x66params"


def tcp_stats(sock):
    # Linux uapi/linux/tcp.h. Older kernels can return a shorter tcp_info.
    info = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 160)
    scale = info[6] >> 4 if sys.byteorder == "little" else info[6] & 15

    def field(offset):
        return struct.unpack_from("=I", info, offset)[0] if len(info) >= offset + 4 else None

    return dict(ts=bool(info[5] & 1), rcv_scale=scale if info[5] & 4 else None,
                snd_mss=field(16), rcv_mss=field(20), pmtu=field(60),
                advmss=field(84), local_retrans=field(100), data_segs_in=field(152))


def record_progress(data):
    """Measure TLS wire framing only. A recv() boundary is not a TCP segment."""
    pos = count = 0
    while pos + 5 <= len(data):
        size = 5 + int.from_bytes(data[pos + 3:pos + 5], "big")
        if pos + size > len(data):
            return dict(complete=count, partial_bytes=len(data) - pos, record_bytes=size)
        pos += size
        count += 1
    return dict(complete=count, partial_bytes=len(data) - pos)


def check(context, address, mss, small_buffer, timeout):
    result = dict(case="B" if small_buffer else "A", stage="connect", mss_limit=mss)
    start = time.monotonic()
    received = bytearray()
    incoming, outgoing = ssl.MemoryBIO(), ssl.MemoryBIO()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG, mss)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if small_buffer:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)

        def remaining():
            left = deadline - time.monotonic()
            if left <= 0:
                raise socket.timeout("deadline expired")
            sock.settimeout(left)

        def flush():
            if outgoing.pending:
                remaining()
                sock.sendall(outgoing.read())

        def run(operation):
            while True:
                try:
                    value = operation()
                except ssl.SSLWantReadError:
                    flush()
                    remaining()
                    chunk = sock.recv(16384)
                    if not chunk:
                        raise EOFError("TCP closed")
                    if not received:
                        result["first_rx_ms"] = round((time.monotonic() - start) * 1000)
                    received.extend(chunk)
                    incoming.write(chunk)
                    continue
                flush()
                return value

        def read_exact(size):
            data = bytearray()
            while len(data) < size:
                piece = run(lambda: tls.read(size - len(data)))
                if not piece:
                    raise EOFError("TLS closed")
                data.extend(piece)
            return data

        try:
            sock.settimeout(timeout)
            sock.connect(address)
            result.update(local_port=sock.getsockname()[1],
                          rcvbuf=sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF),
                          stage="handshake")
            deadline = time.monotonic() + timeout
            tls = context.wrap_bio(incoming, outgoing, server_hostname=address[0])
            run(tls.do_handshake)
            result.update(tls=tls.version(), stage="identify")
            deadline = time.monotonic() + timeout
            frame = struct.pack("!I", len(IDENTIFY)) + IDENTIFY
            if run(lambda: tls.write(frame)) != len(frame):
                raise ValueError("short TLS write")
            size = int.from_bytes(read_exact(4), "big")
            if not 0 < size <= 65536 or not read_exact(size).startswith(IDENTIFIED):
                raise ValueError("expected server.identified")
            result["stage"] = "identified"
        except (OSError, EOFError, ValueError) as error:
            result["error"] = type(error).__name__ + ": " + str(error)
        result.update(elapsed_ms=round((time.monotonic() - start) * 1000),
                      rx_bytes=len(received), records=record_progress(received), **tcp_stats(sock))
        if result["stage"] == "identified":
            try:
                tls.unwrap()
            except ssl.SSLWantReadError:
                pass  # Send close_notify without waiting for the peer to close.
            except OSError:
                return result
            try:
                flush()
            except OSError:
                pass
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("/etc/relayweave/agent.json"))
    parser.add_argument("--mss", type=int, default=1000)
    parser.add_argument("--repeat", action="store_true", help="run A B B A instead of A B")
    args = parser.parse_args()
    if not 536 <= args.mss <= 1460:
        parser.error("MSS must be between 536 and 1460")
    cfg = json.loads(args.config.read_text(encoding="utf-8"))
    server, cert = cfg["server"], cfg["certificate"]
    host = str(ipaddress.IPv4Address(server["host"]))
    if cert.get("server_name"):
        parser.error("this comparison requires the IPv4/no-SNI configuration")
    address = (host, int(server["port"]))
    ctx = ssl.create_default_context(cafile=str(args.config.parent / cert["ca_file"]))
    ctx.load_cert_chain(str(args.config.parent / cert["certificate_chain"]),
                        str(args.config.parent / cert["private_key"]))
    timeout = cfg.get("channel", {}).get("handshake_timeout_ms", 5000) / 1000.0
    print("Node {}:{}  OpenSSL={}  timeout={}s".format(*address, ssl.OPENSSL_VERSION, timeout), flush=True)
    results = []
    for case in ("ABBA" if args.repeat else "AB"):
        if results:
            time.sleep(20)  # Space attempts to limit failed-auth counts on the Node.
        row = check(ctx, address, args.mss, case == "B", timeout)
        print(json.dumps(row, sort_keys=True), flush=True)
        results.append(row)
    for case in "AB":
        rows = [r for r in results if r["case"] == case]
        ok = sum(r["stage"] == "identified" for r in rows)
        print("{} identified={}/{} received={}".format(case, ok, len(rows),
                                                       [r["rx_bytes"] for r in rows]))
    return int(any("error" in row for row in results))


if __name__ == "__main__":
    sys.exit(main())
