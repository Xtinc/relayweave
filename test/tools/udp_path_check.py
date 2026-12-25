#!/usr/bin/env python3
"""One-shot bidirectional UDP delivery test for Linux / Python 3.6+. No RelayWeave credentials."""

import argparse
import ipaddress
import os
import select
import socket
import struct
import sys
import time


# Sizes include our header, but not the IPv4 (20) or UDP (8) headers.
SIZES = (32, 512, 1000, 1300, 1332, 1333, 1372, 1472)
ROUNDS = 5
COUNT = ROUNDS * len(SIZES)
GAP = 0.1
FULL = (1 << COUNT) - 1
UP, ACK, START, DOWN, REPORT, DONE = range(6)
# Two 40-bit bitmaps fit alongside the run ID and return-path challenge in 32 bytes.
HEADER = struct.Struct("!4sBB8s8s5s5s")
MAGIC = b"RWU1"
ZERO = bytes(8)


def packet(kind, run, token=ZERO, seq=0, first=0, second=0):
    head = HEADER.pack(MAGIC, kind, seq, run, token, first.to_bytes(5, "big"), second.to_bytes(5, "big"))
    if kind in (UP, DOWN):
        return head.ljust(SIZES[seq % len(SIZES)], b".")
    return head


def receive(sock, deadline):
    while time.monotonic() < deadline:
        if not select.select([sock], [], [], max(0, deadline - time.monotonic()))[0]:
            break
        data, peer = sock.recvfrom(65535)
        if len(data) < HEADER.size:
            continue
        magic, kind, seq, run, token, first, second = HEADER.unpack_from(data)
        if magic != MAGIC or kind > DONE or seq >= COUNT:
            continue
        first, second = int.from_bytes(first, "big"), int.from_bytes(second, "big")
        if data != packet(kind, run, token, seq, first, second):
            continue
        yield peer, kind, seq, run, token, first, second


def send(sock, peer, data):
    try:
        sock.sendto(data, peer)
        return True
    except OSError as exc:
        print("Local send failed: payload={} error={}".format(len(data), exc), flush=True)
        return False


def repeat(sock, peer, data):
    # Repeat only control packets. Data packets are never retried.
    for _ in range(3):
        send(sock, peer, data)
        time.sleep(0.05)


def train(sock, peer, kind, run, token=ZERO):
    sent = 0
    for seq in range(COUNT):
        if send(sock, peer, packet(kind, run, token, seq)):
            sent |= 1 << seq
        time.sleep(GAP)
    return sent


def summary(up_sent, up_rx, down_sent, down_rx):
    print("UDP_bytes  IPv4_bytes  UP_rx/sent  DOWN_rx/sent")

    def total(bits, column):
        if bits is None:
            return "?"
        return sum((bits >> i) & 1 for i in range(column, COUNT, len(SIZES)))

    for column, size in enumerate(SIZES):
        up = "{}/{}".format(total(up_rx, column), total(up_sent, column))
        down = "{}/{}".format(total(down_rx, column), total(down_sent, column))
        print("{:9}  {:10}  {:>10}  {:>12}".format(size, size + 28, up, down))
    print("UP = client to Node, DOWN = Node to client, ? = unconfirmed, target = {} per size".format(ROUNDS))
    return 0 if up_sent == up_rx == down_sent == down_rx == FULL else 1


def server(sock, allowed):
    print("Ready UDP {}:{} for {} (120s to start)".format(*sock.getsockname(), allowed), flush=True)
    for peer, kind, seq, run, token, _, _ in receive(sock, time.monotonic() + 120):
        if peer[0] == allowed and kind == UP and token == ZERO:
            break
    else:
        raise SystemExit("No valid uplink packet from the allowed IP within 120s")
    print("UP from {}:{}".format(*peer), flush=True)
    challenge = os.urandom(8)
    up_rx = 1 << seq
    send(sock, peer, packet(ACK, run, challenge, seq))
    # Pin this run to its observed NAT mapping. Send only short ACKs until
    # the client proves receipt, then run one independent downlink train.
    for source, kind, seq, rid, token, sent, _ in receive(sock, time.monotonic() + COUNT * GAP + 5):
        if source != peer or rid != run:
            continue
        if kind == UP and token == ZERO and not up_rx & (1 << seq):
            up_rx |= 1 << seq
            send(sock, peer, packet(ACK, run, challenge, seq))
        elif kind == START and token == challenge:
            up_sent = sent
            break
    else:
        print("No confirmed return path. DOWN was not started.")
        return summary(None, up_rx, 0, 0)

    print("DOWN sending {} independent datagrams".format(COUNT), flush=True)
    down_sent = train(sock, peer, DOWN, run, challenge)
    repeat(sock, peer, packet(REPORT, run, challenge, first=up_rx, second=down_sent))
    for source, kind, seq, rid, token, received, _ in receive(sock, time.monotonic() + 5):
        if source == peer and rid == run and token == challenge and kind == DONE:
            return summary(up_sent, up_rx, down_sent, received)
    print("No client summary. Check the client for DOWN delivery.")
    return summary(up_sent, up_rx, down_sent, None)


def client(sock, peer):
    run = os.urandom(8)
    print("UP to {}:{} sending {} datagrams".format(*peer, COUNT), flush=True)
    up_sent = train(sock, peer, UP, run)
    challenge = None
    acked = 0
    for source, kind, seq, rid, token, _, _ in receive(sock, time.monotonic() + 1):
        if source == peer and rid == run and kind == ACK and challenge in (None, token):
            challenge = token
            acked |= 1 << seq
    print("32-byte ACKs received: {}/{}".format(bin(acked).count("1"), COUNT), flush=True)
    if challenge is None:
        print("No ACK returned. Check the Node's UP counts. DOWN was not started.")
        return summary(up_sent, None, 0, 0)

    repeat(sock, peer, packet(START, run, challenge, first=up_sent))
    down_rx = 0
    up_rx = down_sent = None
    for source, kind, seq, rid, token, first, second in receive(sock, time.monotonic() + COUNT * GAP + 2):
        if source != peer or rid != run or token != challenge:
            continue
        if kind == DOWN:
            down_rx |= 1 << seq
        elif kind == REPORT:
            up_rx, down_sent = first, second
        if down_sent is not None and down_rx == down_sent:
            break
    repeat(sock, peer, packet(DONE, run, challenge, first=down_rx))
    if down_sent is None:
        print("No Node summary. Check the Node for UP delivery and DOWN sends.")
    return summary(up_sent, up_rx, down_sent, down_rx)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--listen", type=ipaddress.IPv4Address, help="Node's local IPv4 address")
    mode.add_argument("--host", type=ipaddress.IPv4Address, help="Node's public IPv4 address")
    parser.add_argument("--peer", type=ipaddress.IPv4Address, help="allowed client public IPv4 (Node only)")
    parser.add_argument("--port", type=int, default=19443)
    args = parser.parse_args()
    if (args.listen is None) != (args.peer is None):
        parser.error("--listen and --peer must be supplied together")
    if not 1024 <= args.port <= 65535 or not sys.platform.startswith("linux"):
        parser.error("use Linux and a dedicated UDP port in 1024..65535")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        # Linux in.h constants are missing in older Python socket modules.
        sock.setsockopt(socket.IPPROTO_IP, getattr(socket, "IP_MTU_DISCOVER", 10),
                        getattr(socket, "IP_PMTUDISC_DO", 2))
        if args.listen is not None:
            sock.bind((str(args.listen), args.port))
            return server(sock, str(args.peer))
        return client(sock, (str(args.host), args.port))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except OSError as error:
        sys.exit("UDP test stopped: {}".format(error))
