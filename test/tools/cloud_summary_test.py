"""Regression tests for cloud_mix process and thread accounting, with no network or benchmarks."""

import csv
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark"))
import summarize


class CloudSummaryTest(unittest.TestCase):
    def summarize(self, name, cpu, threads, node_only=False):
        settings = dict(cloud="2,3", peer="0,1", split_udp="producer_udp" in cpu,
                        layout="node" if node_only else "shared", services=200, connections=100, flows=2,
                        packet=1400, opens=60, dtls_opens=0, datagram="udp", uplink=False, shaped_mbps=0,
                        slow_mib=0, worker_delay=False, loads=[[40, 60]])
        on_cloud = {"node"} if node_only else {"node", "producer", "proxy", "producer_udp"}
        affinity = {r: [2, 3] if r in on_cloud else [0, 1] for r in cpu if r != "driver"}
        memory = {r: dict(rss_kib=1024, pss_kib=512, socket_bytes=0) for r in affinity}
        flow = dict(sent=1, received=1, offered_mbps=1, goodput_mbps=1, lost=0, p95_ms=1, p99_ms=1, p100_ms=1)
        ready = dict(stage="ready", affinity=affinity)
        traffic = dict(stage="traffic", seconds=6, window_start=0, cpu_pct=cpu, threads_pct=threads,
                       tcp=flow, udp=flow, memory=memory, process_drops={}, socket_drops={},
                       closed_udp_inodes=[], mem_available_kib=1000)
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp) / name
            folder.mkdir()
            (folder / "args.json").write_text(json.dumps(settings))
            (folder / "results.jsonl").write_text(json.dumps(ready) + "\n" + json.dumps(traffic))
            out = Path(tmp) / "summary.csv"
            subprocess.run([sys.executable, "-B", summarize.__file__, tmp, "--expect-runs", "1", "--csv", out],
                           check=True, stdout=subprocess.DEVNULL)
            with out.open(newline="", encoding="utf-8") as stream:
                reader = csv.DictReader(stream)
                self.assertEqual(len(reader.fieldnames), len(set(reader.fieldnames)))
                row, = reader
            self.assertEqual(row["name"], name)
            return row

    def test_single_process_two_workers(self):
        cpu = dict(node=11.61, proxy=2.92, producer=43.03, consumer=43.87, driver=17.13)
        threads = {"producer/agent-udp": 6.03, "consumer/agent-udp": 5.41, "producer/agent-tcp": 36.16}
        row = self.summarize("final-60-1", cpu, threads)
        self.assertEqual(row["cloud_cpu"], "57.56")
        self.assertEqual(row["thread_producer_udp_cpu"], "6.03")
        self.assertEqual(row["thread_consumer_udp_cpu"], "5.41")
        self.assertEqual(row["proc_producer_udp_cpu"], "")
        self.assertEqual(row["proc_consumer_udp_cpu"], "")

    def test_isolated_udp_processes(self):
        cpu = dict(node=11.25, proxy=2.87, producer=36.35, producer_udp=5.96, consumer=38.1, consumer_udp=5.29)
        row = self.summarize("isolated", cpu, {"producer/agent-transfer": 36.0})
        self.assertEqual(row["cloud_cpu"], "56.43")
        self.assertEqual(row["proc_producer_udp_cpu"], "5.96")
        self.assertEqual(row["proc_consumer_udp_cpu"], "5.29")
        self.assertEqual(row["thread_producer_udp_cpu"], "")
        self.assertEqual(row["thread_consumer_udp_cpu"], "")

    def test_node_only(self):
        cpu = dict(node=12.3, proxy=2, producer=40, consumer=39)
        row = self.summarize("node-only", cpu, {}, node_only=True)
        self.assertEqual(row["cloud_cpu"], "12.3")
        self.assertEqual(row["cloud_rss_mib"], "1.0")

    def test_missing_server_cpu_is_not_zero(self):
        with self.assertRaises(KeyError):
            summarize.cpu_columns({"cpu_pct": {"node": 4}, "threads_pct": {}}, ["node", "producer"])


if __name__ == "__main__":
    unittest.main()
