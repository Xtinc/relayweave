"""Deterministic accounting and local two-process tests for udp_soak.py."""
import csv
from contextlib import contextmanager
import itertools
import json
import os
from pathlib import Path
import random
import socket
import subprocess
import sys
import tempfile
import unittest
import zipfile

import udp_soak as soak


class Accounting(unittest.TestCase):
    def test_sequence_accounting(self):
        rng = random.Random(32)
        for size in [0, 1, 7, 8, 9, 63, 128, 255, 10000]:
            for probability in [0, 0.01, 0.5, 0.99, 1]:
                values = [rng.random() < probability for _ in range(size)]
                runs = [len(list(g)) for b, g in itertools.groupby(values) if not b]
                delivered = [i for i, v in enumerate(values) if v]
                rng.shuffle(delivered)
                seen = soak.Seen(size)
                for seq in delivered:
                    self.assertTrue(seen.add(seq))
                    self.assertFalse(seen.add(seq))
                summary = seen.losses(size)
                self.assertEqual(summary["lost"], sum(runs))
                self.assertEqual(summary["bursts"], len(runs))
                self.assertEqual(summary["longest_burst"], max(runs or [0]))
                self.assertEqual(seen.duplicates, len(delivered))
                self.assertIsNone(seen.losses(None)["loss_pct"])

    def test_reorder_jitter_and_gaps(self):
        receiver = soak.Receiver(32, 4)
        receiver.last = 0.0
        events = []
        for seq, us, now in [(0, 0, .01), (1, 10000, .022), (3, 30000, .03),
                             (2, 20000, .05), (2, 20000, .06), (4, 2000000, 2.3)]:
            receiver.accept(seq, us, now, 1, lambda k, v: events.append(k), soak.Distribution())
        self.assertEqual(receiver.variation.n, 1)
        self.assertEqual(receiver.variation.pct(99), 2)
        self.assertEqual(receiver.seen.reordered, 1)
        self.assertEqual(receiver.seen.duplicates, 1)
        self.assertEqual(receiver.seen.losses(6)["lost"], 1)
        self.assertEqual(events, ["gap_start", "gap_end"])
        self.assertEqual(list(receiver.by_second), [4, 0, 1, 0])

    def test_drain_fills_tail_without_reopening_gap(self):
        rx = soak.Receiver(10, 3)
        rx.last = 0.0
        events = []
        def record(name, value):
            events.append(name)
        rx.silence_until(3, 1, record, True)
        rx.draining = True
        rx.accept(0, 1000000, 3.5, 1, record, soak.Distribution())
        self.assertEqual(rx.seen.losses(1)["lost"], 0)
        self.assertEqual(events, ["gap_start", "gap_end"])
        self.assertEqual(rx.silence, 3)

    def test_schedule_and_rate(self):
        args = soak.parse_args(["--site", "sh"])
        stages = soak.plan(args)
        self.assertEqual(len(stages), 20)
        self.assertEqual([s[1] for s in stages[-3:-1]], [21600, 86400])
        args.quick = True
        self.assertTrue(all(s[1] == 3 for s in soak.plan(args)))
        runs = [("阶梯 {}M".format(r), {"config": {"mbps": r}, "issues": ["loss"] if r == 5 else []})
                for r in (1, 2, 5, 10)]
        self.assertEqual(soak.stable_rate(runs), 2)

    def test_hour_profile(self):
        base = soak.plan(soak.parse_args(["--site", "wh"]))
        wh = soak.parse_args(["--site", "wh", "--hour"])
        stages = soak.plan(wh)
        self.assertEqual(stages, soak.plan(soak.parse_args(["--site", "sh", "--hour"])))
        self.assertEqual([(s[0], s[2:]) for s in stages], [(s[0], s[2:]) for s in base])
        self.assertEqual([s[1] for s in stages[-3:]], [600, 1320, 60])
        load = sum(s[1] for s in stages)
        self.assertEqual(load, 3390)
        # 60 seconds of silence plus one second per stage for normal coordination.
        self.assertLessEqual(abs(load + len(stages) * (wh.warmup + wh.drain + 1) + 60 - 3600), 15)

    def test_trend_and_image_bundle(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            endpoint = {"rtt": {"p99_ms": 7.2}, "rx": {"unique": 1}, "tx": {"sent": 1},
                        "series": {"step": 300, "points": [[0, 0, None, None, None], [1, 1, None, 7.2, 8.6]]}}
            cfg = {"duration": 600, "direction": "both", "mbps": 2, "size": 1200}
            data = {"endpoints": {"wh": endpoint, "sh": endpoint}, "config": cfg,
                    "flows": [{"direction": "wh-sh", "rx": {"mbps": 1.2, "loss_pct": 0,
                               "variation": {"p99_ms": 0.01}, "max_gap_ms": 17}}]}
            lines, files = soak.charts(folder, [("持续负载", data), ("耐久", data)])
            self.assertEqual(len(files), 8)
            self.assertEqual([p.name for p in files if p.name.startswith("stage-")],
                             ["stage-01.png", "stage-02.png"])
            self.assertFalse(any(p.name.startswith("time-") for p in files))
            self.assertNotEqual(files[0].read_bytes(), files[1].read_bytes())
            self.assertEqual(sum(line.startswith("![") for line in lines), 8)
            (folder / "report.md").write_text("\n".join(lines), encoding="utf-8")
            soak.bundle(folder, files)
            with zipfile.ZipFile(str(folder / "report.zip")) as archive:
                self.assertIsNone(archive.testzip())
                md = archive.read("report.md").decode("utf-8")
                for path in files:
                    key = "charts/" + path.name
                    self.assertIn("](" + key + ")", md)
                    self.assertTrue(archive.read(key).startswith(b"\x89PNG\r\n\x1a\n"))

    def test_stage_local_time_and_missing_samples(self):
        def endpoint(start, pts):
            return dict(offset_ms=start, tx=dict(sent=sum(p[0] for p in pts)),
                        rx=dict(unique=sum(p[1] for p in pts)), series=dict(step=1, points=pts))
        def stage(start):
            wh = endpoint(start, [[100, 0, None, 5, 10], [0, 0, None, 2, 4]])
            sh = endpoint(start+500, [[0, 97, 1.5, 3, 7], [0, 0, None, 6, 9]])
            return dict(config=dict(duration=2, size=1000), endpoints=dict(wh=wh, sh=sh))
        rows = soak.stage_series(stage(3000))
        self.assertEqual(rows, soak.stage_series(stage(65000)))
        self.assertEqual([p[0] for p in rows], [0, 1])
        a, b = rows[0][2]
        self.assertAlmostEqual(a[0], 0.776)
        self.assertEqual(a[1:], (3, 1.5, 5, 10))
        self.assertEqual(b, (None, None, None, 3, 7))
        self.assertIsNone(rows[1][2][0][1])
        self.assertEqual(soak.short_stage("包长 1425"), ("包长", "1425B"))
        self.assertEqual(soak.short_stage("武汉单发"), ("武汉", "单发"))

    def test_frame(self):
        for size in (32, 1200, 4096, 65499):
            packet = soak.encode(1, soak.DATA, 20, 15, 2**33, 568, bytes(size - 32))
            self.assertEqual(len(packet), size)
            self.assertEqual(soak.decode(packet), (1, soak.DATA, 20, 15, 2**33, 568))
            with self.assertRaises(ValueError):
                soak.decode(packet[:-1] + bytes([packet[-1] ^ 1]))
        self.assertIsNone(soak.decode(b"unrelated"))


# Simulate data and metadata loss *after* successful application sends.
INJECT = """
import udp_soak as s
orig = s.Soak.send
def send(self, kind, seq, stamp, *args, **kwargs):
    if self.a.site == 'wh':
        if kind == s.FIN or (kind == s.DATA and (seq < 3 or 50 <= seq < 75 or seq == 199)):
            return True
        if kind == s.DATA and seq == 10:
            orig(self, kind, seq, stamp, *args, **kwargs)
    return orig(self, kind, seq, stamp, *args, **kwargs)
s.Soak.send = send
# Force the summary exchange to retry, including one fragment that needs two retries.
original = s.encode
drops = [0, 1, 0]
def encode(site, kind, tag, instance, seq, stamp, *args):
    if kind == s.RESULT and drops and seq == drops[0]:
        drops.pop(0)
        return b""
    return original(site, kind, tag, instance, seq, stamp, *args)
s.encode = encode
raise SystemExit(s.main())
"""


@unittest.skipUnless(os.getenv("UDP_SOAK_LOOPBACK") == "1", "set UDP_SOAK_LOOPBACK=1 for UDP sockets")
class LocalPair(unittest.TestCase):
    @contextmanager
    def run_pair(self, script, *options):
        with tempfile.TemporaryDirectory() as tmp, socket.socket(type=socket.SOCK_DGRAM) as one, \
                socket.socket(type=socket.SOCK_DGRAM) as two:
            one.bind((soak.LOCAL, 0))
            two.bind((soak.LOCAL, 0))
            ports = [str(sock.getsockname()[1]) for sock in (one, two)]
            one.close()
            two.close()
            base = Path(tmp)
            processes = []
            try:
                for i, site in enumerate(("wh", "sh")):
                    args = [sys.executable, "-B", "-c", script, "--site", site, "--listen", ports[i],
                            "--forward", ports[1-i], *options,
                            "--warmup", "1", "--drain", "1", "--wait", "6", "--loss-pct", "1",
                            "--gap-ms", "300", "--out", str(base / site)]
                    processes.append(subprocess.Popen(args, cwd=str(Path(__file__).resolve().parent)))
                codes = [p.wait(timeout=30) for p in processes]
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.terminate()
                        process.wait(timeout=5)
            yield base, codes

    def test_silent_recovery_keeps_sender_port(self):
        script = """
import udp_soak as s
plan = s.plan
s.plan = lambda args: plan(args)[-2:]
raise SystemExit(s.main())
"""
        with self.run_pair(script, "--quick") as (base, codes):
            for site in ("wh", "sh"):
                before, after = [json.loads((base / site / stage / "summary.json").read_text())
                                 for stage in ("01", "02")]
                self.assertEqual(before["sender_port"], after["sender_port"])
                self.assertGreater(after["rx"]["unique"], 0)
            self.assertEqual(codes, [0, 0])

    def test_injected_loss_and_missing_final(self):
        with self.run_pair(INJECT, "--duration", "4s", "--mbps", "0.4", "--size", "1000") as (base, codes):
            self.assertEqual(codes, [1, 1])
            reports = [(base / site / "report.md").read_text(encoding="utf-8") for site in ("wh", "sh")]
            self.assertEqual(reports[0], reports[1])
            self.assertIn("往返时延 RTT", reports[0])
            self.assertEqual(reports[0].count("](charts/"), 7)
            self.assertIn("](charts/stage-01.png)", reports[0])
            for png in (base / "wh" / "charts").glob("*.png"):
                self.assertEqual(png.read_bytes(), (base / "sh" / "charts" / png.name).read_bytes())
            self.assertIn("29 / 14.50000", reports[0])
            auto = json.loads((base / "sh" / "combined.json").read_text())
            self.assertEqual(auto["flows"][0]["rx"]["longest_burst"], 25)
            rows = soak.stage_series(auto)
            self.assertEqual([round(p[2][0][1]) for p in rows], [6, 50, 0, 2])
            self.assertEqual([p[2][1][1] for p in rows], [0, 0, 0, 0])
            for endpoint in auto["endpoints"].values():
                self.assertGreater(endpoint["big_rtt"]["samples"], 0)
            dest = base / "pair"
            dest.mkdir()
            self.assertEqual(soak.join([base / "wh", base / "sh"], dest), 1)
            result = json.loads((dest / "combined.json").read_text())
            rx = result["flows"][0]["rx"]
            self.assertEqual(rx["lost"], 29)
            self.assertEqual(rx["duplicates"], 1)
            self.assertEqual(rx["longest_burst"], 25)
            self.assertEqual(rx["gaps"], 1)
            self.assertEqual(result["issues"], ["sh/loss_pct", "sh/max_gaps"])
            with (dest / "wh-sh.csv").open() as stream:
                self.assertEqual(sum(int(r["lost"]) for r in csv.DictReader(stream)), 29)
            self.assertTrue((dest / "report.md").is_file())


if __name__ == "__main__":
    unittest.main()
