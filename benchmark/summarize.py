#!/usr/bin/env python3
"""Summarize cloud_mix run directories, including an unpacked raw archive."""

import argparse
import csv
import io
import json
import re
import statistics
from collections import defaultdict
from pathlib import Path


PROCESSES = ("node", "producer", "consumer", "proxy", "driver", "edge", "producer_udp", "consumer_udp")
MEMORY = (("rss_kib", "rss_mib", 1024), ("pss_kib", "pss_mib", 1024), ("socket_bytes", "socket_mib", 1048576))


def cloud_roles(settings, affinity):
    """Use observed process placement, including any dedicated UDP worker processes."""
    cloud = set(map(int, settings["cloud"].split(",")))
    peer = set(map(int, settings["peer"].split(",")))
    if cloud & peer:
        raise ValueError("overlapping cloud and peer CPU sets")
    required = {"node", "producer", "consumer", "proxy"}
    if settings["split_udp"]:
        required.update(("producer_udp", "consumer_udp"))
    if settings["layout"] == "dual":
        required.add("edge")
    if missing := required.difference(affinity):
        raise ValueError(f"missing process affinity for {sorted(missing)}")
    roles = []
    for role, cores in affinity.items():
        mask = set(cores or ())
        on_cloud = mask <= cloud
        if not mask or not (on_cloud or mask <= peer):
            raise ValueError(f"ambiguous placement for {role}: {cores}")
        if on_cloud:
            roles.append(role)
    if "node" not in roles:
        raise ValueError("Node is not on the server CPU set")
    return roles


def cpu_columns(row, roles):
    cpu = row["cpu_pct"]
    threads = row["threads_pct"]
    columns = {f"proc_{role}_cpu": cpu.get(role) for role in PROCESSES}
    for agent in ("producer", "consumer"):
        for worker in ("control", "tcp", "udp", "transfer"):
            columns[f"thread_{agent}_{worker}_cpu"] = threads.get(f"{agent}/agent-{worker}")
    # Process totals already include all threads. Missing server measurements must fail loudly.
    columns["cloud_cpu"] = round(sum(cpu[role] for role in roles), 2)
    return columns


def summarize_window(name, settings, roles, row, timers, stalled):
    result = dict(name=name)
    for key in ("services", "connections", "flows", "packet", "opens", "dtls_opens", "layout", "datagram"):
        result[key] = settings[key]
    result.update(direction="up" if settings["uplink"] else "down", shaped=settings["shaped_mbps"],
                  seconds=row["seconds"])
    for protocol in ("tcp", "udp"):
        for field in ("sent", "received", "offered_mbps", "goodput_mbps", "lost", "p95_ms", "p99_ms", "p100_ms"):
            result[f"{protocol}_{field}"] = row[protocol][field]
    for field in ("planned", "attempted", "in_window", "late", "failed", "p95_ms", "p99_ms"):
        result[f"churn_{field}"] = row.get("churn", {}).get(field, None if field.endswith("ms") else 0)
    result.update(cpu_columns(row, roles))
    for role in PROCESSES:
        result[f"{role}_drops"] = row["process_drops"].get(role)
        if role == "driver":
            continue
        peaks = (row["udp_rx_sampled_peak_bytes"].get(inode, 0)
                 for inode, stats in row["socket_drops"].items() if stats["role"] == role)
        result[f"{role}_rx_peak"] = max(peaks, default=None)
        for field in ("pss_kib", "rss_kib", "socket_bytes", "fds"):
            result[f"{role}_{field}"] = row["memory"].get(role, {}).get(field)
    for agent in ("producer", "consumer"):
        for worker in ("control", "tcp", "udp"):
            timer = timers.get(f"{agent}-agent-{worker}", {})
            for field in ("p95_ms", "p99_ms", "p100_ms"):
                result[f"{agent}_{worker}_{field}"] = timer.get(field)
    for field, label, scale in MEMORY:
        result[f"cloud_{label}"] = round(sum(row["memory"][r][field] for r in roles) / scale, 3)
    result["mem_available_kib"] = row["mem_available_kib"]
    result["udp_inodes_retired"] = len(row["closed_udp_inodes"])
    drop = re.search(r"dropped (\d+)", row.get("qdisc", ""))
    result["qdisc_drops"] = int(drop[1]) if drop else None
    result["stalled_clients"] = stalled.get("slow_readers")
    result["stalled_sent_bytes"] = stalled.get("offered_bytes")
    for field, label, scale in (*MEMORY, ("fds", "fds", 1)):
        result[f"stalled_{label}"] = (round(sum(stalled["memory"][r][field] for r in roles) / scale, 3)
                                      if stalled else None)
    return result


def summarize_run(folder):
    settings = json.loads((folder / "args.json").read_text(encoding="utf-8"))
    stages = defaultdict(list)
    for line in (folder / "results.jsonl").read_text(encoding="utf-8").splitlines():
        record = json.loads(line)
        stages[record["stage"]].append(record)
    windows = stages["traffic"]
    if len(stages["ready"]) != 1 or not windows or len(windows) != len(settings["loads"]):
        raise ValueError("missing or duplicate ready/traffic stages")
    if len(stages["stalled"]) != int(bool(settings["slow_mib"])):
        raise ValueError("unexpected number of stalled stages")
    roles = cloud_roles(settings, stages["ready"][0]["affinity"])
    timers = {item["window_start"]: item["timers"] for item in stages["worker_delay"]}
    if settings["worker_delay"] and (len(timers) != len(windows) or len(stages["worker_delay"]) != len(windows)):
        raise ValueError("incomplete worker delay measurements")
    for index, row in enumerate(windows, 1):
        name = folder.name if len(windows) == 1 else f"{folder.name}/window-{index}"
        delay = timers[row["window_start"]] if settings["worker_delay"] else {}
        stalled = stages["stalled"][0] if stages["stalled"] and index == len(windows) else {}
        yield summarize_window(name, settings, roles, row, delay, stalled)


def input_arguments(parser):
    parser.add_argument("root", type=Path, help="parent of run directories containing args.json and results.jsonl")
    parser.add_argument("--exclude", action="append", default=[], metavar="RUN", help="omit a named run (repeatable)")
    parser.add_argument("--expect-runs", type=int, help="require this many run directories")


def load_runs(args):
    folders = sorted(p for p in args.root.iterdir() if p.is_dir() and p.name not in args.exclude
                     and ((p / "results.jsonl").exists() or (p / "args.json").exists()))
    if not folders or (args.expect_runs is not None and len(folders) != args.expect_runs):
        raise ValueError(f"found {len(folders)} runs in {args.root}, expected {args.expect_runs or 'at least one'}")
    rows = []
    for folder in folders:
        try:
            rows.extend(summarize_run(folder))
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise ValueError(f"{folder}: {error}") from error
    return folders, rows


def csv_bytes(rows):
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, fieldnames=rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue().encode("utf-8")


def print_groups(rows):
    groups = defaultdict(list)
    for row in rows:
        run, separator, window = row["name"].partition("/")
        groups[re.sub(r"-[1-5]$", "", run) + separator + window].append(row)
    fields = ("udp_lost", "udp_goodput_mbps", "udp_p95_ms", "udp_p99_ms", "tcp_p95_ms",
              "churn_p95_ms", "churn_in_window", "cloud_cpu", "cloud_pss_mib")
    print("group runs", *fields, "(median/worst)")
    for name, samples in groups.items():
        cells = []
        for field in fields:
            values = [r[field] for r in samples if r[field] is not None]
            worst = min if field in ("udp_goodput_mbps", "churn_in_window") else max
            cells.append(f"{statistics.median(values)}/{worst(values)}" if values else "-")
        print(name, len(samples), *cells)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    input_arguments(parser)
    parser.add_argument("--csv", type=Path, help="write per-window CSV")
    args = parser.parse_args()
    _, rows = load_runs(args)
    if args.csv:
        args.csv.write_bytes(csv_bytes(rows))
    print_groups(rows)


if __name__ == "__main__":
    main()
