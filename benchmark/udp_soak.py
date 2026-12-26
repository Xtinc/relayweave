#!/usr/bin/env python3
"""RelayWeave two-site UDP soak test. Python 3.6+, standard library only."""
import argparse
import array
import base64
import collections
import csv
import datetime
import json
import math
import os
from pathlib import Path
import platform
import re
import select
import signal
import socket
import struct
import sys
import time
import zipfile
import zlib

LOCAL = "127.0.0.1"
MAGIC = b"U2"
HELLO, READY, DATA, PING, PONG, FIN, STOP, BIG_PING, BIG_PONG, RESULT = range(10)
HEADER = struct.Struct("!2sBBIIQQ")  # magic, site, type, config tag, instance, sequence, elapsed us
CRC = struct.Struct("!I")
clock = time.monotonic


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def duration(value):
    match = re.fullmatch(r"([0-9]+)([smhd]?)", value)
    if not match:
        raise argparse.ArgumentTypeError("use 60, 45s, 30m, 24h or 3d")
    return int(match[1]) * {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}[match[2]]


def encode(site, kind, tag, instance, seq, stamp, padding=b""):
    body = HEADER.pack(MAGIC, site, kind, tag, instance, seq, stamp) + padding
    return body + CRC.pack(zlib.crc32(body))


def decode(data):
    if len(data) < 32 or data[:2] != MAGIC:
        return None
    if zlib.crc32(data[:-4]) != CRC.unpack_from(data, len(data) - 4)[0]:
        raise ValueError("crc")
    return HEADER.unpack_from(data)[1:]


class Distribution:
    """Bounded histogram in microseconds. Quantize upward, at most 1% above 1 ms."""
    def __init__(self):
        self.bins = collections.Counter()
        self.n = self.total = self.maximum = 0

    def add(self, us):
        us = max(0, round(us))
        step = 10 if us < 10000 else 100 if us < 100000 else 1000
        self.bins[(us + step - 1) // step * step] += 1
        self.n += 1
        self.total += us
        self.maximum = max(self.maximum, us)

    def pct(self, p):
        rank = math.ceil(p * self.n / 100)
        for key in sorted(self.bins):
            rank -= self.bins[key]
            if rank <= 0:
                return min(key, self.maximum) / 1000
        return None

    def result(self):
        return dict(samples=self.n, mean_ms=round(self.total / self.n / 1000, 4) if self.n else None,
                    p50_ms=self.pct(50), p95_ms=self.pct(95), p99_ms=self.pct(99),
                    max_ms=self.maximum / 1000 if self.n else None)


class Seen:
    """One bit per successfully sent sequence, including late/out-of-order arrivals."""
    def __init__(self, limit):
        self.limit = limit
        self.bits = bytearray()
        self.unique = self.duplicates = self.reordered = self.max_depth = 0
        self.high = -1

    def add(self, seq):
        if not 0 <= seq < self.limit:
            raise ValueError("sequence outside test")
        index, bit = divmod(seq, 8)
        if index >= len(self.bits):
            self.bits.extend(bytes(index + 1 - len(self.bits)))
        mask = 1 << bit
        if self.bits[index] & mask:
            self.duplicates += 1
            return False
        self.bits[index] |= mask
        self.unique += 1
        if seq < self.high:
            self.reordered += 1
            self.max_depth = max(self.max_depth, self.high - seq)
        self.high = max(self.high, seq)
        return True

    def losses(self, sent):
        if sent is None:
            return dict(sent=None, lost=None, loss_pct=None, longest_burst=None, bursts=None)
        if not self.high < sent <= self.limit:
            raise ValueError("sender total conflicts with received sequence numbers")
        # Process only incomplete octets. Count gaps crossing octet boundaries and tail loss.
        runs = longest = 0
        last = -2
        for match in re.finditer(b"\x00+|[^\x00\xff]", self.bits):
            base = 8 * match.start()
            value = self.bits[match.start()]
            if not value:
                if base != last + 1:
                    runs += 1
                    first = base
                last = min(8 * match.end(), sent) - 1
                longest = max(longest, last - first + 1)
                continue
            for bit in range(min(8, sent - base)):
                if value & (1 << bit):
                    continue
                slot = base + bit
                if slot != last + 1:
                    runs += 1
                    first = slot
                last = slot
                longest = max(longest, slot - first + 1)
        tail = 8 * len(self.bits)
        if tail < sent:
            if last != tail - 1:
                runs += 1
                first = tail
            longest = max(longest, sent - first)
        missing = sent - self.unique
        return dict(sent=sent, lost=missing, loss_pct=100 * missing / sent if sent else None,
                    longest_burst=longest, bursts=runs)


class Receiver:
    def __init__(self, limit, seconds):
        self.seen = Seen(limit)
        self.by_second = array.array("I", [0]) * seconds
        self.variation = Distribution()
        self.jitter_us = self.max_jitter_us = 0.0
        self.previous = None
        self.last = None
        self.max_gap = 0
        self.outages = 0
        self.silence = 0.0
        self.open_gap = False
        self.draining = False

    def silence_until(self, now, threshold, event, closing=False):
        if self.draining or self.last is None or now < self.last:
            return
        gap = now - self.last
        self.max_gap = max(gap, self.max_gap)
        if gap >= threshold:
            if not self.open_gap:
                self.outages += 1
                self.open_gap = True
                event("gap_start", round(gap * 1000, 3))
            if closing:
                self.silence += gap
                self.open_gap = False
                event("gap_end", round(gap * 1000, 3))

    def accept(self, seq, stamp, now, threshold, event, window):
        second = stamp // 1000000
        if second >= len(self.by_second):
            raise ValueError("timestamp outside test")
        if not self.seen.add(seq):
            return
        self.by_second[second] += 1
        self.silence_until(now, threshold, event, True)
        self.last = now
        # Only consecutive sequence numbers arriving in order contribute delay variation.
        if self.previous is not None:
            prev_seq, prev_stamp, prev_time = self.previous
            if seq == prev_seq + 1:
                delta = abs((now - prev_time) * 1e6 - (stamp - prev_stamp))
                self.variation.add(delta)
                window.add(delta)
                self.jitter_us += (delta - self.jitter_us) / 16
                self.max_jitter_us = max(self.max_jitter_us, self.jitter_us)
        self.previous = seq, stamp, now


def udp(port, buf):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, buf)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, buf)
        if sys.platform.startswith("linux"):
            sock.setsockopt(socket.SOL_SOCKET, getattr(socket, "SO_RXQ_OVFL", 40), 1)
        sock.bind((LOCAL, port))
        sock.setblocking(False)
        return sock
    except Exception:
        sock.close()
        raise


def write_json(path, value):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
    tmp.replace(path)


class Soak:
    def __init__(self, a, out, listener, sender, sender_drops=0):
        self.a, self.out, self.listener, self.sender = a, out, listener, sender
        self.site = int(a.site == "wh")
        self.peer = "wh" if a.site == "sh" else "sh"
        self.forward = (LOCAL, a.forward)
        self.instance = int.from_bytes(os.urandom(4), "big")
        self.remote = None
        self.config = dict(run=a.run, duration=a.duration, size=a.size, mbps=a.mbps, direction=a.direction,
                           warmup=a.warmup, drain=a.drain)
        if a.hour:
            self.config["profile"] = "hour"
        self.tag = zlib.crc32(json.dumps(self.config, sort_keys=True).encode())
        self.padding = os.urandom(a.size - 32)
        self.rate = a.mbps * 1e6 / (8 * a.size)
        self.tx_active = a.direction in ("both", a.site)
        self.rx_active = a.direction in ("both", self.peer)
        self.limit = math.ceil(self.rate * a.duration)
        self.rx = Receiver(self.limit, a.duration)
        self.echoes = Seen(5 * a.duration + 1)
        self.rtt = Distribution()
        self.big_rtt = Distribution()
        self.win_big = Distribution()
        self.big_echoes = Seen(5 * a.duration + 1)
        self.big_pings = 0
        self.lag = Distribution()
        self.tx_seconds = array.array("I", [0]) * a.duration
        self.sent = self.slots = self.skipped = self.pings = 0
        self.bad = self.foreign = self.send_errors = self.io_errors = 0
        # SO_RXQ_OVFL is cumulative over the socket's lifetime.
        self.sender_drops = sender_drops
        self.kernel_drops = {listener: 0, sender: sender_drops}
        self.start = self.peer_total = self.peer_source = None
        self.peer_changes = 0
        self.have_echo = self.peer_ready = self.stop = self.peer_stopped = False
        self.events = (out / "events.csv").open("w", newline="")
        self.event_writer = csv.writer(self.events)
        self.event_writer.writerow(["utc", "event", "detail"])
        self.timeline = (out / "timeline.csv").open("w", newline="")
        self.writer = csv.writer(self.timeline)
        self.writer.writerow(("utc", "second", "phase", "sent", "unique_rx", "tx_mbps", "rx_mbps",
                              "unfilled_to_highest", "duplicates", "reordered", "bad", "ipdv_p95_ms",
                              "jitter_ms", "rtt_p95_ms", "rx_silence_ms", "skipped", "tx_errors", "io_errors",
                              "kernel_drops", "cpu_core_pct", "equal_size_rtt_p95_ms"))
        self.first = clock()
        self.prev = self.totals()
        self.prev_cpu = time.process_time()
        self.win_rtt, self.win_var = Distribution(), Distribution()

    def stage_drops(self):
        return sum(self.kernel_drops.values()) - self.sender_drops

    def totals(self):
        seen = self.rx.seen
        return (self.sent, seen.unique, seen.duplicates, seen.reordered, self.bad,
                self.skipped, self.send_errors, self.io_errors, self.stage_drops())

    def event(self, what, value):
        self.event_writer.writerow((utc(), what, value))
        self.events.flush()

    def error(self, error):
        self.io_errors += 1
        if self.io_errors <= 3 or self.io_errors & (self.io_errors - 1) == 0:
            self.event("socket_error", str(error))

    def send(self, kind, seq, stamp, target=None, nonce=None):
        payload = self.padding if kind in (DATA, BIG_PING, BIG_PONG) else b""
        data = encode(self.site, kind, self.tag, self.instance if nonce is None else nonce, seq, stamp, payload)
        try:
            if target is None:
                self.sender.sendto(data, self.forward)
            else:
                self.listener.sendto(data, target)
            return True
        except OSError as exc:
            self.error(exc)
            return False

    def receive(self, sock):
        # Bound each drain batch so a saturated receiver cannot starve the pacer.
        for _ in range(64):
            try:
                if sys.platform.startswith("linux"):
                    data, ancillary, _, addr = sock.recvmsg(65535, 64)
                    for level, name, value in ancillary:
                        if level == socket.SOL_SOCKET and name == getattr(socket, "SO_RXQ_OVFL", 40):
                            self.kernel_drops[sock] = struct.unpack_from("=I", value)[0]
                else:
                    data, addr = sock.recvfrom(65535)
            except BlockingIOError:
                return
            except OSError as exc:
                self.error(exc)
                return
            now = clock()
            try:
                msg = decode(data)
                if not msg or addr[0] != LOCAL or msg[0] == self.site or msg[2] != self.tag:
                    self.foreign += 1
                    continue
                _, kind, _, nonce, seq, stamp = msg
                if sock is self.sender:
                    if addr != self.forward or nonce != self.instance:
                        self.foreign += 1
                    elif kind == BIG_PONG and self.start is not None and len(data) == self.a.size:
                        if 0 < seq <= self.big_pings and self.big_echoes.add(seq - 1):
                            delta = (now - self.start) * 1e6 - stamp
                            self.big_rtt.add(delta)
                            self.win_big.add(delta)
                    elif kind == PONG:
                        if seq == 0:
                            self.have_echo = True
                        elif self.start is not None and seq <= self.pings and self.echoes.add(seq - 1):
                            delta = (now - self.start) * 1e6 - stamp
                            self.rtt.add(delta)
                            self.win_rtt.add(delta)
                    continue
                if kind in (HELLO, READY):
                    if self.remote is None:
                        self.remote = nonce
                    if self.remote == nonce:
                        self.peer_ready |= kind == READY
                        self.send(PONG, 0, stamp, addr, nonce)
                if nonce != self.remote:
                    self.foreign += 1
                    continue
                if self.peer_source != addr:
                    if self.peer_source:
                        self.peer_changes += 1
                    self.peer_source = addr
                    self.event("peer_port", addr[1])
                if kind == PING:
                    self.send(PONG, seq, stamp, addr, nonce)
                elif kind == BIG_PING and len(data) == self.a.size:
                    self.send(BIG_PONG, seq, stamp, addr, nonce)
                elif kind == DATA and self.start is not None:
                    if len(data) != self.a.size or not self.rx_active:
                        raise ValueError("invalid payload")
                    self.rx.accept(seq, stamp, now, self.a.gap_ms / 1000, self.event, self.win_var)
                elif kind == FIN and self.start is not None:
                    if seq > self.limit or (self.peer_total is not None and seq != self.peer_total):
                        raise ValueError("invalid FIN")
                    self.peer_total = seq
                elif kind == STOP:
                    self.peer_stopped = True
            except ValueError:
                self.bad += 1

    def poll(self, wait):
        # select() preserves sub-millisecond timeouts on Linux.
        for sock in select.select([self.listener, self.sender], [], [], max(0, wait))[0]:
            self.receive(sock)

    def prepare(self):
        print("{}: UDP 127.0.0.1:{} -> {} via local :{}; waiting for matching peer".format(
            self.a.site, self.a.listen, self.peer, self.a.forward), flush=True)
        next_hello = 0
        advertised_ready = False
        while not self.stop and not self.peer_stopped:
            now = clock()
            if self.start is None and now - self.first >= self.a.wait:
                self.event("preflight_timeout", "peer={} echo={} ready={} foreign={}".format(
                    self.remote, self.have_echo, self.peer_ready, self.foreign))
                return False
            ready = self.remote is not None and self.have_echo
            if now >= next_hello or (ready and not advertised_ready):
                self.send(READY if ready else HELLO, 0, 0)
                advertised_ready = ready
                next_hello = now + 0.2
            if ready and self.peer_ready and self.start is None:
                self.start = now + self.a.warmup
                self.event("preflight_ok_ms", round((now - self.first) * 1000))
            if self.start is not None and now >= self.start:
                return True
            self.poll(min(0.05, next_hello - now, self.start - now if self.start else 1))
        return False

    def tick(self, now, second, phase):
        new = self.totals()
        tx, rx, dup, reorder, bad, skip, errors, io, drops = [n - p for n, p in zip(new, self.prev)]
        self.prev = new
        cpu = time.process_time()
        span = max(now - self.last_tick, 1e-6)
        scale = self.a.size * 8e-6 / span
        missing = self.rx.seen.high + 1 - self.rx.seen.unique
        silence = max(0, now - self.rx.last) if self.rx.last is not None else 0
        self.writer.writerow((utc(), second, phase, tx, rx, round(tx * scale, 5), round(rx * scale, 5),
                              missing, dup, reorder, bad, self.win_var.pct(95), round(self.rx.jitter_us / 1000, 3),
                              self.win_rtt.pct(95), round(silence * 1000), skip, errors, io, drops,
                              round((cpu - self.prev_cpu) * 100 / span, 1), self.win_big.pct(95)))
        self.timeline.flush()
        if second == 1 or second % self.a.log_every == 0 or phase == "final":
            print("{} {}s TX {:.3f} RX {:.3f} Mbps  holes={}  RTT.p95={} ms  IPDV.p95={} ms  "
                  "skipped={} local_drops={}".format(self.a.site, second, tx * scale, rx * scale, missing,
                                                      self.win_rtt.pct(95), self.win_var.pct(95),
                                                      self.skipped, new[-1]), flush=True)
        self.win_rtt, self.win_var, self.win_big = Distribution(), Distribution(), Distribution()
        self.last_tick, self.prev_cpu = now, cpu

    def measure(self):
        a = self.a
        end = self.start + a.duration
        self.last_tick = self.start
        self.prev_cpu = time.process_time()
        self.event("start", self.instance)
        self.start_utc = utc()
        if self.rx_active and self.rx.last is None:
            self.rx.last = self.start
        next_ping, next_big, second = self.start, self.start + 0.1, 1
        while not self.stop and not self.peer_stopped:
            now = clock()
            if now >= end:
                break
            if self.rx_active:
                self.rx.silence_until(now, a.gap_ms / 1000, self.event)
            if now >= self.start + second:
                self.tick(now, second, "load")
                second = int(now - self.start) + 1
            if now >= next_ping:
                if self.send(PING, self.pings + 1, int((clock() - self.start) * 1e6)):
                    self.pings += 1
                next_ping = now + 0.2
            if now >= next_big:
                if self.send(BIG_PING, self.big_pings + 1, int((clock() - self.start) * 1e6)):
                    self.big_pings += 1
                next_big = now + 0.5
            due = end
            if self.tx_active:
                # Absolute schedule; avoid replaying an entire backlog after a process stall.
                elapsed = now - self.start
                due = self.start + self.slots / self.rate
                if now >= due and self.slots < self.limit:
                    self.lag.add((now - due) * 1e6)
                    if now - due > 0.01:
                        missed = max(0, int(elapsed * self.rate) - self.slots)
                        self.skipped += missed
                        self.slots += missed
                    if self.send(DATA, self.sent, int(elapsed * 1e6)):
                        self.tx_seconds[int(elapsed)] += 1
                        self.sent += 1
                    else:
                        self.send_errors += 1
                    self.slots += 1
                    due = self.start + self.slots / self.rate
            self.poll(min(end, due, next_ping, next_big, self.start + second) - clock())
        self.complete = clock() >= end and not self.stop and not self.peer_stopped
        if self.complete and self.tx_active:
            self.skipped += self.limit - self.slots
        if self.rx_active:
            self.rx.silence_until(min(end, clock()), a.gap_ms / 1000, self.event, True)
            # Drain packets can fill sequence holes, but must not reopen the final gap.
            self.rx.draining = True
        self.tick(clock(), min(second, a.duration), "final")
        self.event("drain" if self.complete else "interrupted", self.sent)
        deadline = clock() + (a.drain if self.complete else 0.5)
        while clock() < deadline:
            self.send(FIN if self.complete else STOP, self.sent, 0)
            self.poll_until(min(clock() + 0.2, deadline))
            if self.stop or self.peer_stopped:
                self.complete = False
                break

    def poll_until(self, deadline):
        while clock() < deadline:
            self.poll(deadline - clock())

    def finish(self, status):
        r, a = self.rx, self.a
        self.event("end", status)
        self.events.close()
        self.timeline.close()
        # Counts are grouped by sender monotonic seconds, even for delayed packets.
        with (self.out / "delivery.csv").open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["sender_second", "local_sent", "peer_unique_rx"])
            if hasattr(self, "start_utc"):
                for i, (tx, rx) in enumerate(zip(self.tx_seconds, r.by_second)):
                    writer.writerow((i, tx, rx))
        (self.out / "received.bits").write_bytes(r.seen.bits)
        factor = a.size * 8e-6 / a.duration
        loss = r.seen.losses(self.peer_total)
        stats = dict(status=status, site=a.site, peer=self.peer, instance=self.instance,
                     peer_instance=self.remote, config=self.config, sender_enabled=self.tx_active,
                     receiver_enabled=self.rx_active, start_utc=getattr(self, "start_utc", None),
                     end_utc=utc(), preflight_ms=round((self.start - self.first - a.warmup) * 1000)
                     if self.start else None, forward=a.forward, listen=a.listen, sender_port=self.sender.getsockname()[1],
                     tx=dict(sent=self.sent, skipped=self.skipped, errors=self.send_errors,
                             target_packets=self.limit if self.tx_active else 0,
                             mbps=self.sent * factor if status == "complete" else None,
                             schedule_lag=self.lag.result()),
                     rx=dict(unique=r.seen.unique, duplicates=r.seen.duplicates, reordered=r.seen.reordered,
                             max_reorder_depth=r.seen.max_depth, corrupt=self.bad, highest=r.seen.high,
                             mbps=r.seen.unique * factor if status == "complete" else None,
                             variation=r.variation.result(), peak_jitter_ms=r.max_jitter_us / 1000,
                             max_gap_ms=r.max_gap * 1000, gaps=r.outages, gap_seconds=r.silence,
                             gap_threshold_ms=a.gap_ms, **loss),
                     rtt=dict(probes=self.pings, missing=self.pings - self.echoes.unique, **self.rtt.result()),
                     big_rtt=dict(probes=self.big_pings, missing=self.big_pings - self.big_echoes.unique,
                                  **self.big_rtt.result()),
                     local=dict(socket_errors=self.io_errors, kernel_drops=self.stage_drops(),
                                foreign=self.foreign, peer_port_changes=self.peer_changes,
                                rcvbuf=self.listener.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF),
                                platform=platform.platform(), python=platform.python_version()))
        if status == "complete":
            stats["series"] = stage_samples(self.out, self.config)
        if self.peer_total is None:
            stats["prefix"] = r.seen.losses(r.seen.high + 1)
        stats["thresholds"] = dict(loss_pct=a.loss_pct, rtt_ms=a.rtt_ms, ipdv_ms=a.ipdv_ms, max_gaps=a.max_gaps)
        stats["issues"] = assess(stats)
        write_json(self.out / "summary.json", stats)
        print("status={}  RX unique={} loss_pct={} max_burst={}  RTT.p99={} ms  IPDV.p99={} ms  "
              "max_gap={:.1f}ms  issues={}\n{}".format(
                  status, r.seen.unique, loss["loss_pct"], loss["longest_burst"], self.rtt.pct(99),
                  r.variation.pct(99), r.max_gap * 1000, stats["issues"], self.out), flush=True)
        return stats


def assess(s):
    issues = []
    rx, tx, limits = s["rx"], s["tx"], s["thresholds"]
    if s["status"] != "complete":
        issues.append(s["status"])
    if rx["sent"] is None:
        issues.append("unknown_peer_total")
    if s["receiver_enabled"] and not rx["unique"]:
        issues.append("no_data_received")
    if s["sender_enabled"] and tx["sent"] < tx["target_packets"] * 0.99:
        issues.append("offered_load_below_99pct")
    for flag, value in (("send_error", tx["errors"]), ("bad_datagrams", rx["corrupt"]),
                        ("local_receive_overflow", s["local"]["kernel_drops"]),
                        ("no_rtt_sample", not s["rtt"]["samples"])):
        if value:
            issues.append(flag)
    for key, value in (("loss_pct", rx["loss_pct"]), ("rtt_ms", s["rtt"]["p99_ms"]),
                       ("ipdv_ms", rx["variation"]["p99_ms"]), ("max_gaps", rx["gaps"])):
        if key != "rtt_ms" and not s["receiver_enabled"]:
            continue
        if limits[key] is not None and (value is None or value > limits[key]):
            issues.append(key)
    if s["local"]["socket_errors"]:
        issues.append("socket_error")
    if "big_rtt" in s:
        big = s["big_rtt"]
        if not big["samples"]:
            issues.append("no_big_rtt")
        elif limits["rtt_ms"] is not None and big["p99_ms"] > limits["rtt_ms"]:
            issues.append("big_rtt_ms")
    return issues


def stage_samples(folder, config):
    """Bound wire size. Loss uses sender time buckets, delay uses local observation time."""
    seconds = config["duration"]
    step = math.ceil(seconds / 180)
    points = [[0, 0, None, None, None] for _ in range(math.ceil(seconds / step))]
    with (folder / "delivery.csv").open() as f:
        n = 0
        for row in csv.DictReader(f):
            if n >= seconds or int(row["sender_second"]) != n:
                raise ValueError("invalid delivery seconds")
            p = points[n // step]
            p[0] += int(row["local_sent"])
            p[1] += int(row["peer_unique_rx"])
            n += 1
        if n != seconds:
            raise ValueError("incomplete delivery CSV")
    with (folder / "timeline.csv").open() as f:
        for row in csv.DictReader(f):
            second = int(row["second"]) - 1
            if not 0 <= second < seconds:
                raise ValueError("invalid timeline second")
            p = points[second // step]
            for idx, key in enumerate(("ipdv_p95_ms", "rtt_p95_ms", "equal_size_rtt_p95_ms"), 2):
                if row.get(key):
                    p[idx] = max(p[idx] or 0, float(row[key]))
    return dict(step=step, points=points)


def stage_series(result):
    """Pair sender and receiver windows on a fresh clock for this stage."""
    cfg = result["config"]
    wh, sh = (result["endpoints"][s] for s in ("wh", "sh"))
    seconds = cfg["duration"]
    step = wh["series"]["step"]
    rows = []
    for endpoint in (wh, sh):
        samples = endpoint["series"]
        pts = samples["points"]
        if (step != samples["step"] or len(pts) != math.ceil(seconds / step)
                or sum(p[0] for p in pts) != endpoint["tx"]["sent"]
                or sum(p[1] for p in pts) != endpoint["rx"]["unique"]):
            raise ValueError("inconsistent time series")
    for i, (w, s) in enumerate(zip(wh["series"]["points"], sh["series"]["points"])):
        span = min(step, seconds-i*step)
        values = []
        for sender, receiver in ((w, s), (s, w)):
            sent, delivered = sender[0], receiver[1]
            if not 0 <= delivered <= sent:
                raise ValueError("inconsistent per-window delivery")
            rate = delivered*cfg["size"]*8e-6/span if sent else None
            loss = 100*(sent-delivered)/sent if sent else None
            values.append((rate, loss, receiver[2], sender[3], sender[4]))
        rows.append((i*step, span, values))
    return rows


def join(paths, out):
    if not any((p / "01").is_dir() for p in paths):
        result = join_stage(paths, out)
        results = [("离线复核", result)]
    else:
        names = plan(argparse.Namespace(duration=None, hour=False, quick=False))
        results = []
        suite = None
        for i, (name, _, _, _, _) in enumerate(names, 1):
            key = "%02d" % i
            dirs = [p / key for p in paths]
            if not any(d.exists() for d in dirs):
                break
            (out / key).mkdir()
            result = join_stage(dirs, out / key)
            run = result["config"]["run"]
            if suite is None:
                suite = run.rsplit("-", 1)[0]
            if run != suite + "-" + key:
                raise ValueError("mixed suites or wrong stage order")
            results.append((name, result))
        if len(results) != len(names):
            markdown(out, results, len(names), "原始目录未包含所有阶段")
            return 2
    markdown(out, results, len(results), "")
    return int(any(r["issues"] for _, r in results))


def join_stage(paths, out):
    # Cross-check the two *independent* logs, including the case where all FINs were lost.
    data = {}
    for path in paths:
        report = json.loads((path / "summary.json").read_text(encoding="utf-8"))
        if report["status"] != "complete":
            raise ValueError("only completed load phases can be paired")
        report["series"] = stage_samples(path, report["config"])
        data[report["site"]] = (path, report)
    if set(data) != {"wh", "sh"}:
        raise ValueError("need one WH and one SH run")
    wh, sh = data["wh"][1], data["sh"][1]
    if (wh["config"] != sh["config"] or wh["instance"] != sh["peer_instance"]
            or sh["instance"] != wh["peer_instance"]):
        raise ValueError("configuration or session mismatch")
    cfg = wh["config"]
    seconds = cfg["duration"]
    for source, target in (("wh", "sh"), ("sh", "wh")):
        src, tx = data[source]
        dst, rx = data[target]
        direction = source + "-" + target
        total = tx["tx"]["sent"]
        received = rx["rx"]
        if not tx["sender_enabled"]:
            if total or received["unique"] or received["sent"] not in (None, 0):
                raise ValueError("unexpected traffic on disabled direction")
            received.update(Seen(0).losses(0))
            rx["issues"] = assess(rx)
            continue
        if received["sent"] not in (None, total):
            raise ValueError("peer FIN contradicts local send count")
        seen = Seen(total)
        seen.bits = (dst / "received.bits").read_bytes()
        seen.high, seen.unique = received["highest"], received["unique"]
        counts = bytes(bin(i).count("1") for i in range(256))
        if len(seen.bits) != (seen.high + 8) // 8 or sum(seen.bits.translate(counts)) != seen.unique:
            raise ValueError("damaged sequence bitmap")
        received.update(seen.losses(total))
        rx["issues"] = assess(rx)
        index = -1
        sum_sent = sum_rx = 0
        # A row describes packets *originating* in this sender second, independent of clock offsets.
        with (src / "delivery.csv").open() as sf, (dst / "delivery.csv").open() as df, (
                out / (direction + ".csv")).open("w", newline="") as joined:
            writer = csv.writer(joined)
            writer.writerow(("second", "sent", "delivered", "lost", "loss_pct", "delivered_mbps"))
            for index, (a, b) in enumerate(zip(csv.DictReader(sf), csv.DictReader(df))):
                if int(a["sender_second"]) != index or int(b["sender_second"]) != index:
                    raise ValueError("missing sender second")
                count, got = int(a["local_sent"]), int(b["peer_unique_rx"])
                if not 0 <= got <= count:
                    raise ValueError("impossible second totals")
                loss = 100 * (count - got) / count if count else None
                rate = got * cfg["size"] * 8e-6
                writer.writerow([index, count, got, count - got, loss, round(rate, 6)])
                sum_sent += count
                sum_rx += got
            if index + 1 != seconds or sum_sent != total or sum_rx != seen.unique:
                raise ValueError("incomplete delivery CSV")
    result = combine(wh, sh)
    write_json(out / "combined.json", result)
    return result


def number(x, decimals=3):
    if x is None:
        return "—"
    return format(x, ",.{}f".format(decimals)) if isinstance(x, float) else format(x, ",")


def exchange(session, stats):
    """Repeat bounded summary fragments until both peers acknowledge the complete set."""
    data = json.dumps(stats, sort_keys=True, separators=(",", ":")).encode()
    chunks = [data[i:i+480] for i in range(0, len(data), 480)]
    if len(chunks) > 32:
        raise ValueError("summary too large")
    parts = {}
    deadline = clock() + 45
    next_send = 0
    done = remote = count = None
    ack = False
    while not session.stop and clock() < deadline:
        now = clock()
        if now >= next_send:
            # Both sides send through their own forward. Receipt is piggybacked on every chunk.
            info = (session.remote << 32) | (len(chunks) << 1) | int(remote is not None)
            for i, chunk in enumerate(chunks):
                try:
                    session.sender.sendto(encode(session.site, RESULT, session.tag, session.instance,
                                                 i, info, chunk), session.forward)
                except (BlockingIOError, ConnectionRefusedError):
                    pass
            next_send = now + 0.15
            if ack and remote is not None:
                if done is None:
                    done = now + 0.65
                if now >= done:
                    return remote
        if not select.select([session.listener], [], [], max(0, next_send - clock()))[0]:
            continue
        try:
            packet, addr = session.listener.recvfrom(1024)
            msg = decode(packet)
        except (BlockingIOError, ValueError):
            continue
        if not msg or addr[0] != LOCAL:
            continue
        site, kind, tag, nonce, seq, stamp = msg
        if (site, tag, nonce) != (1-session.site, session.tag, session.remote):
            continue
        if kind == STOP:
            break
        if kind != RESULT or stamp >> 32 != session.instance:
            continue
        size = (stamp & 0xffffffff) >> 1
        if not 0 <= seq < size <= 32 or count not in (None, size):
            continue
        count = size
        ack |= bool(stamp & 1)
        parts[seq] = packet[HEADER.size:-CRC.size]
        if remote is None and len(parts) == count:
            remote = json.loads(b"".join(parts[i] for i in range(count)))
    raise ValueError("已中断" if session.stop else "交换两端统计超时或对端停止")


def combine(one, two):
    sites = {x["site"]: x for x in (one, two)}
    if set(sites) != {"sh", "wh"} or one["config"] != two["config"]:
        raise ValueError("mismatched reports")
    flows = []
    for source, target in (("wh", "sh"), ("sh", "wh")):
        a, b = sites[source], sites[target]
        if a["status"] != "complete" or a["instance"] != b["peer_instance"]:
            raise ValueError("incomplete or unrelated session")
        rx = b["rx"]
        sent = a["tx"]["sent"]
        if rx["sent"] not in (None, sent) or not 0 <= rx["unique"] <= rx["highest"]+1 <= sent:
            raise ValueError("inconsistent sender totals")
        if rx["sent"] is None:
            # Last received sequence ends a delivered run. Any missing suffix is a new burst.
            tail = sent - rx["highest"] - 1
            prefix = b["prefix"]
            lost = sent - rx["unique"]
            rx.update(sent=sent, lost=lost, loss_pct=100 * lost / sent if sent else None,
                      bursts=prefix["bursts"] + int(tail > 0),
                      longest_burst=max(tail, prefix["longest_burst"]))
        b["issues"] = assess(b)
        if a["sender_enabled"]:
            flows.append(dict(direction=source+"-"+target, tx=a["tx"], rx=rx, rtt=a["rtt"]))
    issues = [site + "/" + issue for site in ("wh", "sh") for issue in sites[site]["issues"]]
    return dict(config=one["config"], flows=flows, issues=issues, endpoints=sites)


def plan(a):
    if a.duration:
        return [("自定义", a.duration, a.mbps, a.size, a.direction)]
    def seconds(full, hour):
        if a.quick:
            return 3
        return hour if a.hour else full

    # 3,390 s of traffic in hour mode. Leave 210 s for warmup, drain, idle and coordination.
    stages = [("连通性", seconds(60, 30), 2, 1200, "both"),
              ("低负载", seconds(300, 60), 0.1, 256, "both"),
              ("武汉单发", seconds(300, 120), 2, 1200, "wh"),
              ("上海单发", seconds(300, 120), 2, 1200, "sh"),
              ("双向基线", seconds(600, 180), 2, 1200, "both"),
              ("小包", seconds(300, 90), 2, 128, "both")]
    stages += [("包长 {}".format(n), seconds(180, 60), 2, n, "both")
               for n in (1400, 1424, 1425, 1456, 1457, 4096)]
    stages += [("阶梯 {}M".format(rate), seconds(300, 90), rate, 1200, "both")
               for rate in (1, 2, 5, 10, 20)]
    stages += [("持续负载", seconds(21600, 600), None, 1200, "both"),
               ("耐久", seconds(86400, 1320), None, 1200, "both"),
               ("静默后恢复", seconds(60, 60), 1, 1200, "both")]
    return stages


def stable_rate(results):
    stable = 0
    for name, result in results:
        if name.startswith("阶梯"):
            if result["issues"]:
                break
            stable = result["config"]["mbps"]
    return stable


def execute(a, out):
    stages = plan(a)
    results = []
    # Match the entire suite before sending any test traffic.
    spec = ("series-v1", stages, a.run, a.long_cap, a.loss_pct, a.rtt_ms, a.ipdv_ms, a.gap_ms, a.max_gaps)
    token = zlib.crc32(json.dumps(spec, ensure_ascii=True).encode())
    print("报告路径 {}".format(out / "report.md"), flush=True)
    markdown(out, [], len(stages), "")
    current = [None]
    def stop(*_):
        if current[0] is not None:
            current[0].stop = True
        else:
            raise KeyboardInterrupt
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    sender = None
    try:
        for idx, (name, seconds, rate, size, direction) in enumerate(stages, 1):
            current[0] = None
            if rate is None:
                rate = min(a.long_cap, stable_rate(results) * 0.6 or 0.1)
            if name == "静默后恢复":
                time.sleep(2 if a.quick else 60)
            cfg = argparse.Namespace(**vars(a))
            cfg.duration, cfg.mbps, cfg.size, cfg.direction = seconds, rate, size, direction
            cfg.run = "{}-{:08x}-{:02d}".format(a.run, token, idx)
            folder = out if a.duration else out / "{:02d}".format(idx)
            if folder != out:
                folder.mkdir()
            print("[{}/{}] {}  {}s  {} Mbps  {} B".format(idx, len(stages), name, seconds, rate, size),
                  flush=True)
            with udp(a.listen, a.buffer) as listener:
                if sender is None:
                    sender = udp(0, a.buffer)
                    sender_drops = 0
                session = Soak(cfg, folder, listener, sender, sender_drops)
                current[0] = session
                if not session.prepare():
                    session.finish("interrupted" if session.stop or session.peer_stopped else "preflight_timeout")
                    raise ValueError("预检失败，请确认两端命令、UDP 映射和运行时间")
                session.measure()
                stats = session.finish("complete" if session.complete else "interrupted")
                if not session.complete:
                    raise ValueError("测量中断")
                peer = exchange(session, stats)
                result = combine(stats, peer)
                write_json(folder / "combined.json", result)
                results.append((name, result))
                if session.stop:
                    raise KeyboardInterrupt
                current[0] = None
                if name == "耐久":
                    # Keep the client's source endpoint bound through the silent interval.
                    sender_drops = session.kernel_drops[sender]
                else:
                    sender.close()
                    sender = None
            markdown(out, results, len(stages), "")
            del session
    except (KeyboardInterrupt, OSError, ValueError, KeyError) as exc:
        markdown(out, results, len(stages), "第 {} 阶段 {} · {}".format(idx, name, str(exc) or "已中断"))
        print("测试未完成，已保存报告。{}".format(exc), file=sys.stderr)
        return 2
    finally:
        if sender is not None:
            sender.close()
    print("完成 {}".format(out / "report.md"))
    return int(any(r["issues"] for _, r in results))

def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    who = p.add_mutually_exclusive_group(required=True)
    who.add_argument("--site", choices=("wh", "sh"))
    who.add_argument("--join", nargs=2, type=Path, help="rebuild a report from a pair of suite or single-stage directories")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--hour", action="store_true", help="all 20 stages in about one hour")
    mode.add_argument("--quick", action="store_true", help="short rehearsal, 3 seconds per stage")
    mode.add_argument("--duration", type=duration, help="single custom stage, e.g. 5m")
    p.add_argument("--out", type=Path)
    p.add_argument("--run", default="soak")
    p.add_argument("--long-cap", type=float, default=2.0, help="per-direction endurance ceiling in Mbps")
    p.add_argument("--mbps", type=float, help="single stage only")
    p.add_argument("--size", type=int, help="single stage only")
    p.add_argument("--direction", choices=("both", "sh", "wh"), help="single stage only")
    p.add_argument("--listen", type=int, default=5201)
    p.add_argument("--forward", type=int, default=15201)
    p.add_argument("--wait", type=int, default=600)
    p.add_argument("--warmup", type=int)
    p.add_argument("--drain", type=int)
    p.add_argument("--gap-ms", type=float, default=1000.0)
    p.add_argument("--buffer", type=int, default=4194304)
    p.add_argument("--log-every", type=int, default=60)
    p.add_argument("--loss-pct", type=float, default=0.1)
    p.add_argument("--rtt-ms", type=float, default=200.0)
    p.add_argument("--ipdv-ms", type=float, default=30.0)
    p.add_argument("--max-gaps", type=int, default=0)
    a = p.parse_args(argv)
    if a.duration is None and any(v is not None for v in (a.mbps, a.size, a.direction)):
        p.error("use --duration when selecting a custom rate, size or direction")
    if a.warmup is None:
        a.warmup = 1 if a.quick else 3
    if a.drain is None:
        a.drain = 1 if a.quick else 3
    a.size = a.size if a.size is not None else 1200
    a.mbps = a.mbps if a.mbps is not None else 2.0
    a.direction = a.direction or "both"
    if not 0.1 <= a.long_cap <= 12 or len(a.run) > 100:
        p.error("use a long-cap of 0.1..12 Mbps and a short run name")
    if a.duration is not None and not 1 <= a.duration <= 604800:
        p.error("duration must be 1s..7d")
    for _, seconds, rate, size, _ in plan(a):
        if not 32 <= size <= 65499 or (rate is not None and not 0 < rate <= 1000):
            p.error("use 32..65499 bytes and 0 < mbps <= 1000")
        pps = (rate or 0.1) * 1e6 / (8 * size)
        if not 1 <= pps <= 50000 or pps * seconds > 2 ** 30:
            p.error("choose 1..50000 packets/s and at most 2^30 packets per stage")
        if not math.isfinite(a.gap_ms) or a.gap_ms <= 1000 / pps:
            p.error("gap-ms must be larger than one regular packet interval")
    if not 1 <= a.listen <= 65535 or not 1 <= a.forward <= 65535 or a.listen == a.forward:
        p.error("listen and forward must be different valid UDP ports")
    if min(a.wait, a.drain, a.warmup, a.log_every) < 1 or not 4096 <= a.buffer <= 2 ** 30:
        p.error("wait, drain, warmup and log-every must be >= 1, buffer must be 4096..1073741824")
    if any(not math.isfinite(v) or v < 0 for v in (a.loss_pct, a.rtt_ms, a.ipdv_ms, a.max_gaps)):
        p.error("limits must be non-negative finite numbers")
    return a


def main():
    a = parse_args()
    out = a.out or Path("udp-results") / ((a.site or "audit") + "-" +
                                          datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ"))
    out.mkdir(parents=True, exist_ok=False)
    return join(a.join, out) if a.join else execute(a, out)


NAMES = {"wh": "武汉", "sh": "上海"}
WARN = {"socket_error": "本机套接字异常", "loss_pct": "丢包率", "max_gaps": "断流", "rtt_ms": "小包 RTT",
        "big_rtt_ms": "等长 RTT", "ipdv_ms": "抖动", "no_data_received": "无有效数据",
        "offered_load_below_99pct": "实际发送不足 99%", "local_receive_overflow": "本机接收溢出",
        "send_error": "发送失败", "bad_datagrams": "报文异常", "no_rtt_sample": "小包无回包",
        "no_big_rtt": "等长无回包"}


# Fixed axis glyphs (Droid Sans Fallback and Noto Sans). No runtime font dependency.
LABELS = "0123456789.WHS-:BM连通性低负载武汉上海单发双向基线小包长阶梯持续耐久静默恢复自定义离核 后有效吞吐量丢率抖动等无样本RTmbps%+e"
PIXELS = zlib.decompress(base64.b64decode(
    b"eNrtfQdYVUfX7hw6CkhTMWLHXqOo2Ili1ARbNLERxQS7UTQWTIzBqBFjCfaoxJKoIbGhwWjURFSiRFGxIx0FRKTXA6esf2bX"
    b"2QUhN//973fvPe/zuM9x9maX2WvWu9rMQcgEE0wwwQQTTDDBBBNMMMEEE0wwwQQTTDDBBBNMMMEEE0wwwYT/3+HiWssDnTpx"
    b"X+q4mUt2WNiK3x0lezROqmey6uRMPmzcLFV3d2jw75/KzU6ttS334abYY/HPTm/ZSPWx6rJfHDpZ0e327EeDTmbITHmjnZQn"
    b"6u6iflVXp9felHkdyX+tO7EXJj3RmH7UTvwbH9AWqdwnvlGraq/R1l3y3/bNVY5p6q1hxKR+dSdx9K6nkCvzxubKE9Wt9j6a"
    b"2Fazw/2Nfyb9wxRNfL8hq/r/Xg6b1al2l5ntPzxXc4//huFe11Eh+oI8YAlWkzB3qZigrtyw7WBTqyty/cm8XlvFiO/d2aSC"
    b"TfjPg/1n1uyXXVX1lO0nI3mcFPbMBsJ4+N98kA7UMeXDzBybdhk2/euI7Pwu9J7PjVPUru0B88nHOOg/K0KpFVHhJstl/gIT"
    b"Hd/h8JrH2JQkZy72+HNaFY75yPA2w9pPc6zlu4JSHZBmbnex4Y12DJo7t+Mg+ZP3jZuUp28H3uyX8dCO1j85m5nP1eCw9VcF"
    b"QW4CBTW7lO9Vf9j489wzRswTuXQTA6LCZpT3oo/uBGPIx40IhJxLT1OMDEHct9IwCddVTmK/BNPvd3IAj27kv9nhEvsnIVkj"
    b"u8de/fvvhkH9+zuhwBKald8+yAF/94b+XdpK5Qq1hQ8VijvtSrXvPbpM3VZwr1T/mzHH6qm2h0GgvInrN+RW8HutR5NDK6+R"
    b"M1eHXUxOkZKe5fM/FccOSuzNfHYpk3Bz3f4SqFitlx5K/hscQ8FfeqjG3r2Hb0DwD389tJfu6Fl2RGGhCfKAJXi2ysOFZ0v7"
    b"R3+ANaOKIiWWk/T+28r6s2XqHLwNLZKbg0mRJl1swn8eguB2A1TPy6tPQZwXQWe6He07ePAQ1mXHKuG0VI8NSGuv4MefyhzC"
    b"gUHKkU/aUzs+0BvORBBQfkDDJUuWrIdTeNv1XRg6V1RPjXJZHEHPv0PHqvpwzXYHIbmDHfC4KHuMwyBrYI5HnQ3Pl3CgPBzN"
    b"pduEjqfAUvovht7Czx6ZgRVFSlF/ofU4e73oIP7KEk8puqqd7Loj4+NT4Fk8g0xIiY+fyu/xhfeZzy/AZR6srQU/fg5TPARY"
    b"KfnR5hR8K7T5sXc3HD95JryjoudDDW7oM+4WXsuPwdAau3b+/v4RsMzffxTXmi10/UolP74LX8pvnj/et0GePjo6+hjfHph/"
    b"8CDcOHgDGH5861mMRsqPg2GE/FSfQG68gHekbqzhB9nBXmEsMuEw+8VLahpBAOPyCPaJH3vUESjj/nCMnB9RJNTKYbua+ErH"
    b"PLI2NfrwmpZcq40jwUxY4MhBIM6mxn3Mpz90pE/TDSSYyNs/jBDXV+HHwyWC6RLIvhxW3JLSMwsM5BS65zEnt3flz8OMcq9+"
    b"RbrB7LfuMnn4uI+EH9tGM3hfwY914pj7yzX7lb1Rfme49P7D5XIYrm2JGlf8hv4H+TEICv/DtK7r9lRt4udqwSrvXNZpkGJY"
    b"5MvKtFCFy1//yzvFpY82qEb+bOIhWt7Wi30nWuXR9T6Lyde9lEWB/EFV6REh/Tm76vn+lsqI1+n8sjszNbXogb+BMdDeAVYl"
    b"fQPPhV39ATyZLw/hO7lHdTCxIuPKUrd/1/v9mU54fma8vHGMIMKiqH8Gj6yGi/IcR7cTHvvrp2aLXuZNRxQ/WmIlb3SU82OD"
    b"igMovGjaqIFrpAMezdEnHMb4yVBOGdWd09LSMiAPb6cMgZGWyVm8sNivZDEBPT6CHPPuC0LkV3nKcjOcZXbq9tbEj8zxmkvG"
    b"Uh4+fPsIP78F/n4YL0qm+w0Wjz+fbYk0eceJ85FQNkRgzdkYc4wnu0XAUvztbwMfGZoSGBi4Ge4FcuAd5B6hoYfgeCiDSDgU"
    b"GjqIP9OF55bcaHVDG96qmR8bFNF6pouCHxv8BYc0FD+2srA4UY5tmgO6exLrnNFLls3HwuKWWcktmltJ9eHW7OxsYzne8Hdk"
    b"/vwqcSJxj1VBWWnpdX4ourm5PbiON251FfyouQ5zhhO0oYaum9taaOzmVueidlvoPhBUemDc5CYwe/4Glh/7fyAyNpGrUr0B"
    b"DHoGq/n2FiWPQ0W8yTd3xPecXQRF2SwaCf3wOJZCAvgJmudX7Mfalf5BjCddCN+6IlaGOZJ+W/Hdd9/9AZfx9ouaRl150tol"
    b"Ae8NbC8NWKwFGbghP9nP71kWFsKWaHehJJhg500wxvgj8+nN5xgCmT/upsaPuigef1H86LB8QcDkscMe32tkpma3CMiWyoPr"
    b"E8NmC4ofWxxmMEzOj7a/GxZ/XHl//Kgd8O34JG3AeF9uRwfmtifBdvb+O8j50f16P7SrsnVt+JHRY6UPtzaRtUcKNx/yP8iP"
    b"jc5VPPuYcfgNV/9tcJu1LQ4r98zFJpaCHy0OsE/7SJZnsM1i29PUYiibQMmP71THjx2eMTvaVcePDWU8W860vmoqO81ALdN+"
    b"sBZdsAHSycdmAEaVX4cfa8GPXux1YcB/Az8SbJA1svdgW0rzI1r2FXLxGZpT8LYPQW+6nWRHpmdB+WoxtNnIYTacsGTGqIwf"
    b"V0M/dghNgj5Uc8Nf4E/G8FkOS9Tjq32xjvRqrWJinMHW7CIxntm/ATIr+p58awwrauZHfPxyWK9sjqW1w3kxKmrEPl1H1qVs"
    b"dF5qGrnCTvQeEKfySgbfFidVM3F0fPVTpit9VtMC1ws/7GHiRi2BHoNmhVKDoE5Lnh8b0rr1iH7ORB6HobOcH9/Jhm8oQ80P"
    b"23htDaEITYU19dNShdTtxzuOwtkd0zsJN8qKHkrLyIKijFtoTHBwcNUdvOHf5WQYXS92rCK+iuFkCGZu1x0j5zQVNJ2moq76"
    b"xsVlQVzc8TBYiNAC+Ezkx58nw+zsjRw/an7qT8vVyuCr8HUwA95ysX9gnNxNAO1nXdohIBrchX7wpO95uMiPgxlpO19qjo0e"
    b"EE1HOx9Xq4s/vWeLWn5/o6mrj7W0385mZOiNGQSXahp1FRFqrb3nY/wJW+fz4GLveq7L/FGSjjn/HcmffSrXAYHgYjNWnR+L"
    b"BTGZQfEjh5gY6f8HDP+MiOYzmMiI6NKRA6TygGy+hageyviqw6VL2ZWXMLgI7jEDPmSRcXjnvO1YL16Qe9j9YLK0getPn3CC"
    b"yhfh4avY9iGXWJS/4r60UeqxvLb/CfxIIklG8gJ+g77/8lSfgna0U6BSz1vugQqtiv+4s2pDGxd8/DxZ+/K48fUbBIEyN4Cp"
    b"xGBU8uNUyLDBUGSVbJIg9eOW9TrIMuHmNgx+Brns/wKZ/Z3GlME6WfsjeNLbdakRxtTcBSOAGbL3AFLxh3UlfFwLfrxErtv1"
    b"k5PoX/NjX5v6Q5OhyoFuNEAh4zy8D4WQLfuTCbDW+vB4xZn+wgb1EzAQu5oLmG6Mnw1lJ+zLytPS8iADu398HznngyvLj+/C"
    b"2+IZhhTpvmH8pvbaW3SO0Xf8+PHzIQxvxy+DbXjL2Z+BKwWkJJMt9+7NWL/n90Q2VDmiJn4kxw81/j1uNochIj/eao6Rdpds"
    b"k0V+3AFrZ8/+HrZzx/Nq9c2YRkQXB6LmjBRmC7mouMd2FB5L+FGAyI9m1x9ZdjNuaDd7yz3GKt4qHj/K6MPyY6tKarwHQLD4"
    b"n6XQQcqPrU5C/gSJt4z5cX+lO/KpumqJupQ+5E27fdmFUJD9nR327tbD9OHf8PSx87tDEPPdekV81SohGq2Bnu07deq0C0bg"
    b"rVgk9R47nrlIrl50dLOLRxPvcRU9TpsFBv4KiwP9PtmLnb5M2B/ahOfHLzdBSPpsjh+F41m5skQ/YwnqSgmi4w1jCWWGWFD8"
    b"SOXalgj8ODRKokz7PfQVRnsO8YVX6T2IU+dOnce37vTTFSV/6NLGYMFyl/YbUTT7sG9Vi1FXddqCBuW1tSiJUoSc6joNsbNr"
    b"N9bOohX8gb3T7CLOlnUiI2L85JKs8Rw8eH60w3en7j8Kvm8czY+tOhHcu8d8iOmOI4YpWBnol6MOf/RDfcp4XUPJw8d7VPKP"
    b"9aKiciqxi2rkpNKJDChNOzQhWDWa9gH4SBu4/vzg4cOHSZCBtwf490VwnQgU6wO3leqxui2WGuSOliVW2rfhR7y1qCU/5v97"
    b"eqxXVdl1B+xGaBCoGUIra0MKom1NzPwY2CdrXwAF3vkq/GjJvPcnzF9JlBwjZGnwjTK6+kR3TMmPiyBW9X7mwqvqJbxxFYyW"
    b"NV0BUkpxGsKkza2Ayewcg19r7gI7HUkd1De+SiVW+ACAlrXgx5e1NIioHqUrLmQX+AigE934KJullWNwWM6PdZPyXe2USTGk"
    b"vRsWdh7Oh4Vd5vXqiWuzYdrtGXAsLOw6/BIWFsYTyTbg+bE/ZZ0jqy2dLjKVA1mQirfBNcV5qms/9KA7qwhJ7Hab3kHBj1wK"
    b"hg8TkuOttzvHVrLZTDgg8iMjNkkxVCaP9ZYk4P3ELuXXrbBFgd97BnZnm4l9FCfRUg8l/OjLppqmUvy4BLYsiy10XQxF6bBj"
    b"dCtaqWw3OHH+Y3SBUG7rW3WlE1cR5Ep877ZSfuypP9IYyfixSdUeNLgklcRC3tFmCXmlZfAe+2UilkTKvWLiaS7kAmXH8MaD"
    b"D6uvXVl8HpUKHcE98JzCwgooKsTo449R9LeQVzW/DAuYL6FGkXVsNm3adBU2b9rk6RAfX1oSn8VfN/DBYF9Yv/hTsIuJeQyP"
    b"YmJm0XJliZ7iNxJKGTvNM2bE3OWTsBtr5keEPA9SoJ3JbwDr9Aa4r83S79N+qC/qtfE5FMDjABtf6jxsv1k+yK+POujX1jwU"
    b"DVIBEv/COgY+EupVhBe/1NARnSttgzucCEnKX/zdy+U/kObHvkTEH2eSbQ8haLaEglc1cZJSMQpwV9vd+dmdpj0TH9QdXfqs"
    b"kSwf7cRKsMCPb3L3jW3biDRiBfBx5u5BDJ7ksp/N5JpYUY8qyKHkzfH2n1ELI6vRY5HwWC0KdFBOgsvcTxTnHnTULE4uu+cn"
    b"3ZXR+rfigsNuCt7c6YHbf1KUOtt/+ag079ZnrtK8cAzqA1GY1vQdasuPNl88rXz1c1tFsw7I6AmBJ4pAaltUrpZ/5LyzHaqJ"
    b"xiJlf2JZ3xqq5Md1mLlUCiHRecDevFk1l10PafJdoXDDHNVJlVtRA9lE5ce1Mkf+Jk8zAS6cIGdZAc9QLfgxHqLM/xk/XgNw"
    b"qo4fPwZoQDem7GIIv2558UyRH3t7eeGRtguWOTaGjVT5ANuuXUtCVMOpsNXdE9j0d771ylwWX+2hMxJ+1EZERFyG23grxlcK"
    b"nwtVsFWCJejs6uq670NXAg/YhLfO1AM0Z6ppwrLo0Pkz3XJiigPJSyXdQgp+lNUDcMc/P4w85uJP2CWOrHJS51FVQbaVIj/W"
    b"xRzRR/8zX6baim+fDnvQ1yQAf6DYGk0STSnCjxP8GYyW8+NZttTjEsWP66CwABYi58bYvWZ8WVHmkm/y8dXRHNOQB4px4h8p"
    b"mLBWc1l8VR76x/y4Aib012ayN/5WcSFvQpyA6xbIBd/On9ieuSzjx5VyO+QryCozdEVt2vVs1+7NXu2CgCuuDNQFPbkdpAv/"
    b"AdysnCT5xx3wO6P0zdKpklE7vqDyXTL8IkT5CeSvVzcy8jakRkb60XKFHA0hLD8KMSB7FFPBF+fkSPjxToSAhxSvvcVct0DP"
    b"fNB53vpl1zVcGmahhB/XQ/aO/pqBZ4w7aX5k+g0dqMKO0HHjmzWORDN4GERDjJ0doomKnwvRrvgCQu65V7ASwJxmIQwMGyx7"
    b"o/K17+OPKH0A3jrR/Oir4N810TIISYxBYwiePmU+fMUbbRla/0NygufN0MQHlFgx8tAs81RDCT8+5C7niNAFQlMGPrMxo5CB"
    b"zsB+8mn2PuyQiIRA9ot/H2l/qvJj/cJrSeceJFiq67FzcKdW/Hgqntzo758x9ztOsutFJmmLryP/k6cZpD1BPn/oIvvMkpzP"
    b"YDiH++URGqfw4qrlR8so5jSKWl3sZw1iEu5VKifSVsePbYx0dR2X+bex73YS7ijmYfXSJ9XdpeTHPVBaAXlHmsuazctg6M5C"
    b"4xPVSQZ18qRljEwyJANipz2BP2UvrCcbMcaehmVtEpB3EdoHwYvhBDGBfpCFPwkeyflxNcCtt/+Z/1h2ppr4qmP/p/C7pDHn"
    b"LSC0NhEOzxD5UQ+Qi9CfwrDbIWnXGvVsxYSB129FG7Ee683QDc2P1g8L9hJ+JLGee5BN1zmgQlGScwV+NPP0HAtLPT09PZBG"
    b"dwj5bHWVZI2GM6qaLkpvEMNIR0yGJbZTPlXyYycW7tLjtdvQIuNOZAWbxZGVQwoOSl6RbdF5mdXro+zNAzDzaioTMhqDjlY6"
    b"0PzIObsP5fx48zyDuxQ/NnBvUnDbgvUQJnnOPfDosJiY/JLnR/OMFN4+Mre3gDMkvjaV8OMqIUOeodfrwagXsUDgR/tHGU2i"
    b"mp/+HBsf2YGey/hBmg/wNb5IamwyPBDj5Kw+7NiODeJ9tGQCp0Ed7LrriFRqbp2ttyPbJpUXoUAtijyItH5joGn8Zpoft0MC"
    b"++rGwQy6dqA5A8Zkp/nR3dvbG7bgDf4+E04JxzNyRayRweE9MD+2LhglptBS+CD5KQk/popFNc/BXV7DoZJyCmFVj+ZahTPN"
    b"j3uDznzK1FjtXLZXPA/bbzPh4U8xL+FozSPRGo6r7wgFuOnN4SjPj44JJe2ZIYQNlG/JTYgJdc3MogJGCdR/WjaTyj8SfuxO"
    b"CqSuxpMtF2kYOluGAa/PP5KAWe8mH7+XmNl3lkYyH5aRB/NPy3L60fzY03sWHMR3jjv+3jViaMqUZaRsYtV31dQjcf2pwd28"
    b"EY7iLe1w/mL0TIp8W5E8Jfxo1uhTIyyvFT/C/e5uPwLo5zZ8u1wS4sO7Yro0WgPyAgjcfqNLI6zOl0nbsWW6xrG1/1ZJY1e4"
    b"gbzgqnl8RddT5ZnzasOPi6DsfeeusXBB1v4mQA82UWFbe360uAKPFeFkksop+UoxPdj6saEffhMKftzLvpJXMme/Ae4HZsdU"
    b"levOgXJnRWPLVHz0Pnke07YUbnR0mlEJYFWbBKTBAaXAgG5QYK7Jh+nKtDMlPLwMkRxw7LB/GyrnLmA85CxpLDLLhsEInYJR"
    b"80R+HOxzCfNg//nz5y+G83g7UNKuPezjEwRBPj7rOf3mAtOwHmtwoY2MHx3yJ67k46vWRml1KcOPp+5J+VGYqhGJnbyr6EAF"
    b"H1m0CPbh+HE29JBYOVz5iB86UtUA1ZR/ZI+vR7hnhie+2rqa4quk+xPgl3AW26m3fr9STxIFtsUnbArFunSGH3cTM2e3gh+5"
    b"GgzJ/EfNnxUd8Lbth0wxWlaEMM1vCxMyZutXV4NICxbAzK10JPz4NfDdsyQ4ODg3KTj4HBxl61i8xPyjN3zCdrErpWpGAJw1"
    b"+IyFsUx8VaIPz16H+or4pOW9NGyWuA3x1Ybve2a1pYuCH93OFtmL/NgsP4U1RzU3n1lLTBwGUeu1Wq3BoK2CMs4KxjIG4fPn"
    b"k0TFF5DIH87KFfYVXrwFXqFgMxfESGFMLvdSwu/VJr6K3L5qo86Ptk/LWjN5h6+oxi5aCRpL+23M7RObtxifuw1JG1HDoHOE"
    b"cFW3cgecST0vMjTHj7bR2B6xjBs/eH/Jn7k2aBYI5cPj7kF0C86tioFrA1FN+cedcRTkFRMq/Ng6NduhxeMnLbwNy0dWbbaW"
    b"y0PreO1ASf4xiH8VefgBLXnX+zOuMiq1kPvCVWA5kuot9zfh5E5oxXx1lPSnhaD6htNptz2kfvWUfqCqHoMfNbXjR6zcmgOT"
    b"HTwGD6W7ejFZv6uKPyFZiLtwTeYy6WGzItpor9W23QL7ZsI335N76keHu/hnkhWG3mGs8sGgly1S0oO97hQxmlALfgyD8m5I"
    b"jR/hVYiNwhDciNT40WJ4U+vmG7iSURFtAfLftekWD8nKy2riFVlSrOEPgS4dihU3+iXTC9eguBYkZaeDt1tAqZUmB3p1BGhR"
    b"G35EaCQpi9yiHGVED5v/Q36ExI8kjaVoJ+xE9hWF1vPp/OPhXJ6xpEkW0q791s1tEkxyc5vH2/9DWzB6zAVbsCvAC2+5d9ML"
    b"CfyIXpxV8uO5+1J+1DRfpxu2YH7z5pjqrj2zfCUY3zYQgpVr7Pnza9+W1sDVZUTWIj2tq14xt1mNH+uaOaQ9h/w0gmdQmMYb"
    b"TbFPiMf0IoFsM89LMyTw/CFBAvH9xcBGMRtVPaBfSelkhh8Zb3sHzY9JaWmZkM1cNC0HMvG2GZ8RmNZwqncBQIEhblyTlkLF"
    b"tG0ek4Vg+bE1pWRpftwuicQw8VVdhDy+itAzbGzkyfjxdCaMe/zrJ1jJSfjR7oOT2OCe2pV1Oo5DEO+qbKvs23QUmqWbOaTN"
    b"CUrJUPz4DgRQ/mNXLqszG2YiCT9+6Onp+XvU8LVr1yY/XRvBj7Jx2dnZZFLGAcb1NAimLytXrXTbfniu2QdNr+aL0r4r6hEk"
    b"cDMYzGvBj6PhA3V+RF76h/VQy9xUpdk+6LRc+bD9RqJhKeU9LO4W1bSIzhuwH+0RPdo2QiLogEV8RRqHIkEjWoTvsfSFCcjp"
    b"g4EwC52u4DrC/CakTRXowHJ1FVyxqIEfz78kvu+rNLItFcbXTW5ak8HAfTnH7XivoMjTryh/27mXUOV5HP5qIJEHfDGn7baE"
    b"H4XnvZmuqe+H+70R0Q/2PHOeeijDKfqeZsOHITLlz/WnnZ1dH5iFt+Kb7Fv1pC7hR5eMLHc1Paaa+1XjRxsS5WayqFsgSbLL"
    b"aMEkAl7K/8RgzoihrB0fCfHz66ilcIZmFjQq1Xl+TccDq+NHjY5vbyOzUAAG/tP46jrQ+aq1WzZdWAXbZXFO/dN6Njb74C/1"
    b"+qVLEC+L3AKzKMckUkEix7sAXRWNh+BhG4tPy2CxfMfCxKrnwR/Kz19dAjJ4Opwjsw2Xz2Yne9SYf2QKM54CKHqCqRkM+gf8"
    b"6Ims2h6TWDmEH70hS+OHBUvOj+1IBn4oHCIf1hJ+BPm8AG4et5j89xMjDDw/XklU8uO1WCk/ooFVK1EUWzi83+BPVBrNj9cj"
    b"Ila9Aavp0yy+Vod1IHO1LWrDj4uvuYT8BkdDNn0TErIPzoW4qNUt0PzYvDTtZWwdNmb4Hn2mGxDKhkUMOTY18eO6kJCQVPgZ"
    b"b0MOwssN+MOFi7Xk3jZWfrzTv70m7imq8ziLH34z2IgVN/8xrqyuyI8FSRgphB/PpMn5EYuVl4Ifb9xASBcm4cd2xrUwZkSb"
    b"EEhPysb/kpIYPx65loOBBPZmCz2h59/u47uQYonmGQegO5dU+dE8/4JsfQAyxgqpEiiGH7cHBQXdi5LHVwmIjiUZij+KaEkn"
    b"cnVU56NfjqJgATbkqBeTkK4M8XSDY2Ky7yzNj+tILVykjkl4y6pE5sGlxolV3rQFzqZJM+AJlzBtJ+k3hN7JK/FFwWohPik6"
    b"wFYUVcTlQ+8AT7fOCzUoPiWEww2RNGYZ/vy1gPnfzbQ3yk8Ij+XXi14PZ9y+oTX5j+dLyYOWFUjz+4Hkchu0FfyVQzjrpYMu"
    b"uQt6YEj4fdOo9vknNHuyGkvkgTHGW8+DhCw+udERVqGhZHj6kpxeAzoQxmNCpKxczvxJUR0ZPwr9qcg/ts8t78LOfxyoT2qi"
    b"yBNthxSb2vEjE6EAJsq/ScaPJWxqvVT+J+rtSDMnHSBnmixJet6Q92kQLG+Fjef2kkJQDXZeguF9+cSJusLYkiUgrXQMH62H"
    b"xFrzYxDoxlUneT/K+f3Q6+e/bBeKDznUA6bKYABAUxUyVS5E1Zhlg5lQqFrTsx9+qA1LbYDIvSTi/TFEHIJDteZH5FJAqoj/"
    b"NT9iW89AT/8j/Gj2AvqdgREKfjxOMUZzCT/ubtcuAALatVsq48fRAQEBR2AF3rZS8uN2Qx0FP6ZelvHjLeOvEbk5ERELCHc8"
    b"T7eS8iMTfXl1ThKtyGDt6pvysuJq+JEcvwb77YcuNsQPL0pXM6b+Jj2O+aDUql0cDB1iOG5BJsCclIZDKg09yZc/6MAcw497"
    b"SZnqXml81fEgseduHiED4KwQ6T8IiT9OduCs0xYnYRLPgglssJjjx8+FHZgfH7I1mGO855WfVvBjR21qfYmEdGngXvQLNvA3"
    b"SPjxbHZ3khl5f9OmJwBhmzY94wrF9i/sQgTKxrUxKZFaBZ058+GI4d62gRo7D4/JHu0rwz08PJor+BGFa+vK+dEloeBXmCLh"
    b"xwdYvedGoR7+/g/u+O/h5aex58iZcPNKRqEGmZf8kL5Lwo89DXvQJAfXStj2PrXExIR8QTiTaH6UgHqRSY9QdfyIX0mJNMvi"
    b"CVdxF9+BywcP/oC/XOXvk+u3ZochuRMaZbhS40yCQbjPo3gp8Idu8vclja8ST1rLDX8feEpX0HvDLb6c7RZ4i/nHp/HP1fkx"
    b"gxTgvGDqcIqlMyGms5X/jelFh3ycEGpSF0XG4HfUDGl4U5OTB7u5e2JI7XL64UXcGN5d0Qhpnt7Co9roRlwf3pDdHSYgFn4M"
    b"C2smMUO+QjJ+5PqzlZeX14ewBm/5idadsqtI6JpZH2CyIaWzXI/VL4ZVtePHQpYfA1T4kUmI7ZJX7XPtO+GFMjkzIR6M8umJ"
    b"Zsi5IMO2J1xGbhKHp7r8oxaWsjMI5fHhG0w05Qb8VFt+XAC68dVKXoS8XvTw6/kxWh5nxkS0k/VnFZZIZwDlhXuyLOEDoLbk"
    b"Z6dKGFEblhoBz27Bmwg1hfQ7EoupBn5Ej9QrpP5R/pFcwFkSqSX8iFXz/sp8SwU/diS1AyOAWbLDRsKPfP3qVBk/IqRYH0Dk"
    b"xykwGDV5S0PzYxv2USl+/DA0NDTjWWjoZOZ+xUgwxY8nSiyRk7tgn7NRBC8tFL9ZC35kjj9VqkHDCr/FjMdP6bXhJiwm3+S+"
    b"8Daf2Wn4mgTqLjrO1j+VuCuR+qEVcVg/umTDbxopPyrrc+w+za3a4unp+fwa3qzTafdyeqABc0rmz9+CRNECCuDGOceP3cWF"
    b"/Lj4KiLTk8q9FPyI5kC0Hc2PYwEMQ7G+X0LzY9OqWdy6Jc3Lb5D3FXOLrsfAF8yZIYlPNmDWJ52omF9D8+OAznL/sekj3RD7"
    b"5HJvmh+JwIRHYT0piT88h6rkP/evmjrIDNsdc3dnWlD86JRSRLyZEMOufLHkwOcKZEEMCQJ/kgpnaH78SJxsuIzix4Hw2Lqa"
    b"+Cp2gnSQ7i7lRz/80FmJtmhq/lCxTpvrN5usshBHNKziWc1L5U+FadXyY/ZxDvE0aZyAv1kOioRHGpofBU07hubH8MOX1flR"
    b"T9YP0leRrVHCj41yXjDZv+gqMZE/nlvv6VEa92W8RB7sIefCN5NGivnHJlqsQyy2Q1vLF8Rl6iXovr/EWHImxFF1X2TxpXR7"
    b"GT/ycnhYHq94p1C3ZC1GfiLZLjdqF8n12Eoob/av+ZFQ3WO5KxTExjkfQ5TK+7TNkaSpWWzEZ28Jcdh/vF0LfrytqMwRBnTF"
    b"SMcFIF0H8jX8OMOo92OIVkZeYSNaOrT63Ag/q11EJf94ckonx3a7AObK2heB8SPnwZlwVsUXfK60DJ11cK5jvd53Qb7odb2G"
    b"9q0X5MJlFYJXzkO00xnLc4kDmmgsl5TnV8uPDeM+7VqvEX5r02tNhdXNf+xrY9fpDIhRS44fB2HBDEOo9vlHlh9/iowX57bV"
    b"zI9uxo1ovMGc4kfz34y9SUgtV2rfRkX3mb6Q6Khk8/q+Vgp+nI15djxfubkFmBVVuudol1W86lkzPzLHJyb5+PjM8fXZBtM4"
    b"Y/B4NfV1Vr/Az+RlLTTmQAL9trCS2s/E18wj4QEskvDjaHbZkuEiP9plQVT7MP7cS7rFwCu+CNd19Ka/mTCaRyWEm/XmJlGN"
    b"edmO5kdN0gYlP9oPqI8GNZfyI6axI/C4PcWPbVatxUbAYjLnnvIfB5mz/GgdkzqNvK/kE1J+NLta2kiav2vm/8OthrjbJpal"
    b"kBVWBij5ESnWX31RhVmmV1nJIIofX2ZkZJRHIQd398vn3edpufmYnVqYmTs0HdnifkvskDQdABMoftzGePn9qw47l4t1Jmt1"
    b"G2xXwEEX9NZtOGuHas4/XtVVfq9R50fH3VB80Jg7ScaPdtHlnpbN3sos6SjGgbl+64M7Z0YVZHnWOBIPYFu4On7M5daGuZRG"
    b"kcYwuGY8QwaJ7Q2Id62ZH+3QkIwOKvw4iJHB7ETmg7ajLP+AsaypqBVnNlzg6pAMRu7LBak8uLFlHwI/nir5cMWJQoBFU5jV"
    b"W8aIa2PV2TWVGvl0JjZVN0hwlf16S/qzI5aoWfAN3rLrI1km5vv0JbdhNJBtmxF51+WKsk4WnPjX/Hinu9t6tfrVuO5u64Aa"
    b"1exIPTrGw2FwuWK9L9Sk4ok5sirWe36tqGhW48f5ANs8nDvP/URR33KLUQ9nNLXjRw+DSpSEuAr8XO1mteRHLl12Vk55Fuz8"
    b"hcL28j9ooBVXvqLwNXueKrmfyE4/uttQ+Rdq8xD/BmCWZd4NkIZqw49u3PNerv2vLFU3/5HFBTMZP5plAQyV8qPD9crZFir8"
    b"yLR/6YOlZbjrtLAfP0C15cexyU5Xn1nMEWMWTV1dTsF6tKpkV+smwkAasmzbyZsVALm/o8458NLc12Aj8uMoCN10McfLRfs9"
    b"WljJPkODsgyiS0YXVY5FI7WlE2viR+Z4W4PCDxrgxyI7ifvC/taF7UU4SnqhzpwCgN+608KZ/9IF2T4Zav49HHLKrBxG8yMV"
    b"oeA14xQ87pvx/iMWlGGcfb7xkRF017CKcVlfDjAJrTFwup7TXPz6q+LMIZEfmZBMIs2PFp/fxy9zK5R+UY/OP2J+vV9sKa3P"
    b"4dZfPW4YOBGGDn/HsEqqD1FvwwyaX7YkA5SHYwfM/bZu8LvxE1Xyj3J+bHMUchk9PqyqKlDkx83YObnD5x/FLE7uwJjVy0td"
    b"Cr6yL76G0NOb1PrkLchEF8/8dGe0Ti9MtNGQnJV/RcFdyJ2nkeQfQ7wF7BY1xwTYPg+ONVThR6s5OXDLA40thD+6S/jxeyjM"
    b"wpJSUnKFzpNyfrfzT3BzcmH56BoGom1xugZFPXRjsbDm+GqHvHSHlSSuZXYcbkFsvRr4cfB3QnJLyo8j2cofXSX7KU6yN/+J"
    b"VDEy97ZVsRIYE19FMu2j9vsddwGKLq7oFbk+NceeCfQJuX+3B8ZlavzokcysFcY96pMnsv6UWTbduUmG/PqrzborFOUMUJl2"
    b"9Q/5kcETxfzHV8wax49skZoeLnBXelNjmTgtMFq0RphxC+Ep80H1tmdqE4JVf9hMhR+7gTo/Oq76O7uq4M5a9Z+wUeHHZdGZ"
    b"VUV/zVEWelp9/kT7KryNoj0YtKp1aX5XCnUvwhVhvMEl+ryrn1ir+XFlSj8uBICZBPiebMXWavnRasmVzMrSW4usak2Pqtfl"
    b"+LHk5kJLJONHtB1eWUj4cUJW8Y6qwshvV69YenT9rBkBAf4aWfviBXOpdpYfRwQI+ccAK5ofc4avcK9cNQECd4sx7s4biyrx"
    b"SLJflm2IECq4t5bcj9iS8jdRttGvgmH6Pm7Q950P6Wn47g3xh7uiA5WdTtznIxtLsd7fC/mkEH5gHuznQqDc7yUlA79iyjTq"
    b"eA3/owm/5znKQuVJUv1gFvalBjmOPVAMUe98q4VLU3hPpWWinviyti6RcMEK9a2sHKPkR6wIUoUpzI7s+gLpl9lP3pYKe3Hg"
    b"A0eEeoSVw9NRMUWeJx9Q5hvpD5BLrZnxZDO3+q6u9Rs17+i9GtZQ+vbRHSMTOZ9dDIXdJfwYwBg5Cn50PAcL0USYDKDlVvOw"
    b"RM05fdjEnMyv5EdeWM5RP6wILea8KvdFXW7CxYYCP274DP3x9nsMP5qV8Pxo5fuLAc5ySnNEIfzZg46v/sLw4wWKH5dWOp45"
    b"4Q1Dd6TvJuGlAHHSJGt3TSvP7oJttcRSUQE1GLHxrhGLxP2Q8W0saso/ehQU1kdL9LoSbciaVSuWBs4L4OTW4ZNnUDCfGFuN"
    b"fwXjyb4UP44/s3fN3KFN0Pj19v4yfrT+JNew2Rp1zqzyff1AXEM6Pkq8H3V+3C3MDOv5sqQbWfLbwfU8tue3wGMPkR+f8tU5"
    b"T8FbchH2R8zSc5kPrpbiDV8GWfHsp7AWjOUFSF3y1bZDv93PI+vnNKyBH0V5kPJjj34NuSKQANS2V9NTFeIbcI5JbWRpy1Ra"
    b"UPmI0QX6ADbT293crN5w4/HX86MwHiOrzROZP4bHlv+OHzfOeKgt+FHeB0HwrHtUWf4hefDcZsMTbUVymOJXWzromU5z+KU8"
    b"e3mttLPZnBtFmEe8kAn/t+JCcR/U5psEo/wHaaprZ/XYJUozOVL8+D1AgsWpBLO/wPA129pibyJUHGCNRJvAfLjVCol+Elu/"
    b"2r2tJlqIfXwLuqSzmz7qxZh6zYr03MR+q7ziesjuJVxmC9yaXIEb7PFzCmXYIh7PYdWeHYrf+5DzI8E6I1SdIwqpyd4SIeN3"
    b"3RDAplvgF2IXja3Kt1bw4+OiDDEFMF+qt/n1FupoOBp7NMcStcoxGqkV1ldlRv+WX6C4n+v0ee5SayU8gQecnVE/NNac5sf+"
    b"uhR7NX7cqF9Ekopt+0/mQyg3M5P4pG//F7dKtLwtW5e5z3FZ8BtZENHsC2OGHc+PRDWE3a20Qc0S4tmKXkSCvPBATKO0iYMc"
    b"K4EfA4/mn0Dok4uloirTJESgHU/tKqZ0uUtqu5FVQhptd+HNQ0YtdSspZg0a8/AX+Onvfd294+YU8ltNKR0Fflwn/srgDoEf"
    b"TxnIij1dw5L50AE3t61nCRSu5kV1OPaKVlP5R04kf/vlUKbBje63lllwlSHMjnl/v/ZXexwKszFHRD3jVjncr8KP/UtfpBj5"
    b"QJJTeS4JXNj20DyAX+sisyNwVyPwo1p9DoMPaEFn7suB+zW4XIOO+yJYvsm4t/JSbkd+t9LfZ4l8CoCCHyl5UPv9xyUkoLgI"
    b"dyddV2znhFz0iTfvGfI0VIbuFevsfcilGYf/r/Pj/24EQYGJAEx4LZqy+YS6bw4exS6l0uT17dgdjsXD200EPzY+iq2H6i/C"
    b"6qubt8Yt4iJnUpodOTxVdN2ct0o85nP8KhcN9q3m9LyLBx1c7h9zgqO5LiSnPFeYEKmZPvb1z9VFzEHPOx+91V6+/57yB2vb"
    b"H5nIc2qdKQe5+xnEFb724+ZFD+ajH0fECOPkvRE7hXnljb0lkP0uiYadcdP+95NUcKVT6M9X/lT8LDCq03/c1IBZs2cFfDhu"
    b"SDu6knq8v/g//tuYNMIQ1vsYr8IpjYrRtIodhKz7MJE4Kk/x0fFrB7hwk93Byxdk4UOPfXyYaxRntwzbz3zsPU6U3I/RR/l1"
    b"O4ccomdKI/N53LpJPc63Ru9ePoPFYegfkdQyCWOHoI6tEObcOnuZitkhI2i5Qnb8z3X3m8UHrK9sGs8Z+G2mhv52mRe3NrGU"
    b"R+cXy/sAb/BJMasmXbwGDPL25uwx8+OzqOSlZvgZLp/7ZqmYAd17N+HKB5J+0+zg3dgeDV8vb93Ic+zhJ+YOlfwAzB9M9brV"
    b"riNnDgohqSB+PI1fSp7IbJNQuNkjVsjiDortUcPwtZIvnzNbmIX6RmOxyMnquDwe+O0B6f8pecB2aex7ssOdN2CDtuEHC6fL"
    b"Y1uLtp74dR8lAm/+yL8JnwWfBS14v4mkP5VvTshzfvt/gh8LTQRgggkmmGCCCSZ+NMEEE0wwwQQTP5pgggkmmGCCiR9NMMEE"
    b"E0wwwQQTTDDBBBNM+H8F/wWxuwdm"
))


def short_stage(name):
    if " " in name:
        group, value = name.split(" ", 1)
        return group, value + ("B" if group == "包长" else "")
    if name == "小包":
        return "小包", "128B"
    if name == "静默后恢复":
        return "静默", "恢复"
    return (name[:2], name[2:]) if len(name) > 3 else (name, "")


def chart_png(rows, labels, stage=None):
    """Draw one stage's five aligned time plots, or a cross-stage bar comparison."""
    width, height = (1220, 1148) if stage else (1650, 354)
    left, right = (126, width-62) if stage else (130, width-60)
    ink = (50, 73, 94)
    colors = ((0, 127, 144), (219, 100, 37))
    image = [bytearray(b"\xff" * width * 3) for _ in range(height)]

    def rect(x, y, w, h, color):
        line = bytes(color) * w
        for row in range(y, y + h):
            image[row][x*3:(x+w)*3] = line

    def text(x, y, label, align=0):
        advances = {"W": 21, "H": 16, "S": 13, "M": 18, "%": 17, ".": 6, ":": 6, " ": 6}
        widths = [21 if ord(c) > 127 else advances.get(c, 12) for c in label]
        x -= int(sum(widths) * align)
        for char, advance in zip(label, widths):
            start = LABELS.index(char) * 24
            for dy in range(28):
                offset = start + dy * len(LABELS) * 24
                for dx, alpha in enumerate(PIXELS[offset:offset+24]):
                    if alpha:
                        i = 3 * (x + advance // 2 - 12 + dx)
                        image[y+dy][i:i+3] = bytes(255-(255-v)*alpha//255 for v in ink)
            x += advance

    def line(x, y, x2, y2, side):
        # A broken second trace keeps both directions visible on coincident plateaus.
        size = 3 if side else 4
        steps = max(abs(x2-x), abs(y2-y), 1)
        for k in range(steps+1):
            px = x + round((x2-x)*k/steps)
            py = y + round((y2-y)*k/steps)
            if side and ((px if abs(x2-x) >= abs(y2-y) else py) % 13 >= 8):
                continue
            rect(px-size//2, py-size//2, size, size, colors[side])

    def axes(values, top, bottom):
        high = max((v for pair in values for v in pair if v is not None), default=0) or 1
        step = 10 ** math.floor(math.log10(high / 4))
        unit = next(n * step for n in (1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10)
                    if n * step * 4 >= high)
        for j in range(5):
            y = bottom - (bottom-top)*j//4
            rect(left, y, right-left, 2, (214, 225, 234))
            text(left-14, y-14, ("%.8f" % (j*unit)).rstrip("0").rstrip("."), 1)
        return (bottom-top) / (4*unit)

    for j, site in enumerate(("WH", "SH")):
        x = right - 185 + j * 104
        if stage:
            line(x, 25, x+34, 25, j)
        else:
            rect(x+8, 14, 20, 16, colors[j])
        text(x + 42, 11, site)

    if stage:
        title, cfg = stage
        seconds = cfg["duration"]
        text(22, 11, title)
        text(width//2, 11, "{} B   {:g} Mbps".format(cfg["size"], cfg["mbps"]), .5)
        rect(20, 50, width-40, 2, (184, 202, 214))
        def xpos(t):
            return left + round((right-left)*t/seconds)

        # Use the same grid on every panel. Values are per-window, plotted at window centers.
        ticks = min(8, seconds)
        for k in range(ticks+1):
            t = round(seconds*k/ticks)
            h, rem = divmod(t, 3600)
            m, sec = divmod(rem, 60)
            label = "%02d:%02d:%02d" % (h, m, sec) if seconds >= 3600 else "%02d:%02d" % (m, sec)
            text(xpos(t), height-42, label, .5)
        for metric, label in enumerate(("有效吞吐量  Mbps", "丢包率  %", "抖动  ms",
                                        "32 B  RTT  ms", "等长包  RTT  ms")):
            top = 114 + metric*208
            bottom = top + 144
            text(22, top-45, label)
            for k in range(ticks+1):
                rect(xpos(round(seconds*k/ticks)), top, 1, bottom-top, (215, 226, 235))
            values = [[pair[side][metric] for side in (0, 1)] for _, _, pair in rows]
            scale = axes(values, top, bottom)
            if not any(v is not None for pair in values for v in pair):
                text((left+right)//2, (top+bottom)//2-14, "无样本", .5)
                continue
            for side in range(2):
                previous = None
                for i, (t, span, _) in enumerate(rows):
                    value = values[i][side]
                    if value is None:
                        previous = None
                        continue
                    x, y = xpos(t+span/2), bottom-round(scale*value)
                    if previous is None:
                        line(xpos(t), y, x, y, side)
                    else:
                        line(previous[0], previous[1], x, y, side)
                    if i+1 == len(rows) or values[i+1][side] is None:
                        line(x, y, xpos(t+span), y, side)
                    if len(rows) <= 30:
                        r = 5-side*2
                        rect(x-r, y-r, r*2+1, r*2+1, colors[side])
                    previous = x, y
    else:
        top, bottom = 54, 266
        scale = axes(rows, top, bottom)
        stride = (right-left) / len(rows)
        bar = min(47, int(stride*.36))
        for i, pair in enumerate(rows):
            x = round(left+(i+.5)*stride)
            if i:
                rect(round(left+i*stride), bottom+9, 1, 53, (220, 227, 234))
            for side, value in enumerate(pair):
                if value is not None:
                    h = max(2, round(scale*value))
                    rect(x-bar-1 if not side else x+1, bottom-h, bar, h, colors[side])
            first, second = short_stage(labels[i])
            text(x, bottom+8, first, .5)
            text(x, bottom+37, second, .5)

    def chunk(kind, payload):
        return (struct.pack("!I", len(payload)) + kind + payload
                + struct.pack("!I", zlib.crc32(kind + payload)))
    data = zlib.compress(b"".join(b"\x00"+row for row in image), 3)
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack("!IIBBBBB", width, height, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", data) + chunk(b"IEND", b""))


def charts(out, results):
    folder = out / "charts"
    folder.mkdir(exist_ok=True)
    lines = ["", "## 分阶段时间曲线", "",
             "每张图从本阶段开始发流时计时。五行共用时间轴，各行纵轴独立。蓝绿实线 WH 表示武汉发出，橙色虚线 SH 表示上海发出。RTT 按发起端分组。", "",
             "吞吐量和丢包率按发送窗口对账。抖动和两种 RTT 显示窗口内每秒 P95 的最高值。空白表示未发送或无样本。", ""]
    stages = [name for name, _ in results]
    if len(stages) > 1:
        links = ["[{:02d} {}](charts/stage-{:02d}.png)".format(i, name, i)
                 for i, name in enumerate(stages, 1)]
        lines += ["**点击阶段名称查看原图**", ""]
        for start in range(0, len(links), 5):
            lines += [" · ".join(links[start:start+5]), ""]
    files = []

    def plot(key, title, rows, stage=None):
        path = folder / (key + ".png")
        # Output directories are new per run. Completed stage charts are immutable.
        if not stage or not path.exists():
            tmp = path.with_suffix(".tmp")
            tmp.write_bytes(chart_png(rows, stages, stage))
            tmp.replace(path)
        files.append(path)
        lines.extend(["![{}](charts/{})".format(title, path.name), ""])

    for index, (name, result) in enumerate(results, 1):
        cfg = result["config"]
        step = result["endpoints"]["wh"]["series"]["step"]
        title = "%02d  %s" % (index, name)
        fmt = "时:分:秒" if cfg["duration"] >= 3600 else "分:秒"
        direction = dict(wh="武汉单发", sh="上海单发", both="双向")[cfg["direction"]]
        lines += ["### " + title, "",
                  "{} · 每发送端 {:g} Mbps · {} B · {} 秒 · 采样窗口 {} 秒 · 横轴为{}".format(
                      direction, cfg["mbps"], cfg["size"], cfg["duration"], step, fmt), ""]
        plot("stage-%02d" % index, title, stage_series(result), (title, cfg))

    lines += ["## 阶段对比", "", "横轴标明测试内容。B 表示载荷字节，M 表示每方向 Mbps。"
              "短横条表示零或接近零，空白表示无样本。", ""]
    sites = ("wh", "sh")
    for key, title, field in (
            ("throughput", "有效吞吐量（Mbps）", lambda x: x["mbps"]),
            ("loss", "丢包率（%）", lambda x: x["loss_pct"]),
            ("ipdv", "抖动 P99（ms）", lambda x: x["variation"]["p99_ms"]),
            ("gap", "最长接收间隔（ms）", lambda x: x["max_gap_ms"])):
        rows = []
        for _, result in results:
            values = {f["direction"][:2]: field(f["rx"]) for f in result["flows"]}
            rows.append([values.get(site) for site in sites])
        lines.extend(["**{}**".format(title), ""])
        plot(key, title, rows)
    for key, label in (("rtt", "32 B"), ("big_rtt", "等长包")):
        rows = [[r["endpoints"][s].get(key, {}).get("p99_ms") for s in sites] for _, r in results]
        title = label + " 往返时延 P99（ms）"
        lines.extend(["**{}**".format(title), ""])
        plot(key, title, rows)
    return lines, files


def bundle(out, files):
    tmp = out / "report.zip.tmp"
    with zipfile.ZipFile(str(tmp), "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in [out / "report.md"] + files:
            archive.write(str(path), path.relative_to(out).as_posix())
    tmp.replace(out / "report.zip")


def markdown(out, results, count, error):
    """Rebuild one portable report after every paired stage, atomically."""
    warnings = sum(bool(r["issues"]) for _, r in results)
    state = "未完成" if error else ("已完成" if len(results) == count else "进行中")
    lines = ["# 武汉 ↔ 上海 · UDP 端到端质量报告", "",
             "**{}**　已对账 {} / {} 阶段，{} 个阶段有告警。".format(state, len(results), count, warnings), ""]
    if error:
        lines += ["> " + error.replace("\n", " "), ""]
    files = []
    if results:
        first = results[0][1]["endpoints"]["wh"]
        last = results[-1][1]["endpoints"]["wh"]
        limits = first["thresholds"]
        lines += ["测量窗口（武汉 UTC） `{}` 至 `{}`。".format(first["start_utc"], last["end_utc"]), ""]
        if first["config"].get("profile") == "hour":
            lines += ["> 一小时模式 · 持续负载 10 分钟，耐久 22 分钟。结果仅覆盖本次测量时段。", ""]
        elif count > 1 and results[0][1]["config"]["duration"] == 3:
            lines += ["> 快速演练，每阶段仅 3 秒。样本量不足以评估长期稳定性或链路容量。", ""]
        if any(name.startswith("阶梯") for name, _ in results):
            rate = stable_rate(results)
            lines += ["从最低档开始连续通过的最高双向档位为 **{}**。".format(
                "{} Mbps / 方向".format(rate) if rate else "无"), ""]
        for name, r in results:
            if name in ("持续负载", "耐久"):
                lines.append("- **{}**　每方向 {} Mbps，{}".format(name, r["config"]["mbps"], "，".join(
                    "{} 发出丢包 {}%，最长接收间隔 {} ms".format(NAMES[f["direction"][:2]],
                        number(f["rx"]["loss_pct"], 5), number(f["rx"]["max_gap_ms"])) for f in r["flows"])))
            if name == "静默后恢复":
                lines.append("- 静默后两端重新就绪耗时（含等待对端）为武汉 {} ms、上海 {} ms。".format(
                    r["endpoints"]["wh"]["preflight_ms"], r["endpoints"]["sh"]["preflight_ms"]))
        figures, files = charts(out, results)
        lines += figures
        lines += ["", "## 交付与稳定性", "",
                  "各行按发送方向统计。速率为每方向应用载荷 Mbps，间隔与抖动单位为 ms。", "",
                  "| 阶段 | 秒 | 字节 | 方向 | 目标 / 实发 / 有效 | 发送 / 收到 | 丢包数 / % | 最长连丢 | 乱序 / 重复 | 抖动 P99 | 断流次数 / 最长间隔 |",
                  "|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|"]
        for index, (name, r) in enumerate(results, 1):
            name = "%02d %s" % (index, name)
            cfg = r["config"]
            for flow in r["flows"]:
                a, b = flow["direction"].split("-")
                t, x = flow["tx"], flow["rx"]
                lines.append("| {} | {} | {} | {}→{} | {} / {} / {} | {} / {} | {} / {} | {} | {} / {} | {} | {} / {} |".format(
                    name, cfg["duration"], cfg["size"], NAMES[a], NAMES[b], cfg["mbps"], number(t["mbps"]),
                    number(x["mbps"]), number(t["sent"]), number(x["unique"]), number(x["lost"]),
                    number(x["loss_pct"], 5), number(x["longest_burst"]), x["reordered"], x["duplicates"],
                    number(x["variation"]["p99_ms"]), x["gaps"], number(x["max_gap_ms"])))
        lines += ["", "## 往返时延 RTT（ms）", "",
                  "两端独立发起回显。每格依次为 **平均 / P50 / P95 / P99 / 最大**，只统计收到回包的样本。", "",
                  "| 阶段 | 发起端 | 32 B 往返 | 回包 / 发出 | 等长往返 | 回包 / 发出 |",
                  "|---|---|---:|---:|---:|---:|"]
        def delay(d):
            if not d:
                return "— | —"
            return "{} | {} / {}".format(" / ".join(number(d[k+"_ms"]) for k in
                         ("mean", "p50", "p95", "p99", "max")), number(d["samples"]), number(d["probes"]))
        for index, (name, r) in enumerate(results, 1):
            name = "%02d %s" % (index, name)
            for side in ("wh", "sh"):
                s = r["endpoints"][side]
                lines.append("| {} | {} | {} | {} |".format(name, NAMES[side], delay(s["rtt"]), delay(s.get("big_rtt"))))
        lines += ["", "## 告警与测量质量", "",
                  "上限为丢包 {}%，两组 RTT P99 各 {} ms，抖动 P99 {} ms，接收间隔达到 {} ms 计断流，允许 {} 次。".format(
                      limits["loss_pct"], limits["rtt_ms"], limits["ipdv_ms"], first["rx"]["gap_threshold_ms"], limits["max_gaps"]), "",
                  "丢包、抖动和断流按接收端标注，RTT 按发起端标注。漏发、发送错误、接收队列溢出和报文异常只列非零项。", ""]
        notes = []
        for name, r in results:
            for side in ("wh", "sh"):
                s = r["endpoints"][side]
                items = [WARN.get(i, i) for i in s["issues"]]
                for label, value in (("漏发", s["tx"]["skipped"]), ("发送错误", s["tx"]["errors"]),
                                     ("接收溢出", s["local"]["kernel_drops"]), ("报文异常", s["rx"]["corrupt"])):
                    if value:
                        items.append("{} {}".format(label, value))
                if items:
                    notes.append("- {} · {}　{}".format(name, NAMES[side], "、".join(items)))
        lines += notes or ["已完成阶段未触发告警，未观察到本机漏发或接收队列溢出。"]
        lines += ["", "## 口径", "",
                  "- 丢包按成功发送与排空后唯一有效序号之差计算。漏发单列，未计入丢包。最长间隔含阶段首尾。",
                  "- 抖动为相邻连续序号的接收间隔与发送间隔之差的绝对值。RTT 由同一端计时，含对端回显处理。",
                  "- 等长回显的请求和响应均与该阶段数据包等长。两组探测独立于负载，单向阶段也会双向探测。— 代表无样本。"]
    tmp = out / "report.md.tmp"
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    tmp.replace(out / "report.md")
    bundle(out, files)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError) as exc:
        print("UDP soak: {}".format(exc), file=sys.stderr)
        sys.exit(2)
