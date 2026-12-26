#!/usr/bin/env python3
"""Run business and channel benchmarks and preserve measurements, logs and host information."""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import time

try:
    import resource
except ImportError:
    resource = None


CASES = ("business", "tcp_relay", "tls_relay", "udp_relay", "flow", "congestion")


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=Path("build-flow-perf"))
    parser.add_argument("--output", type=Path, help="Default: <build-dir>/benchmark/results/<UTC timestamp>")
    parser.add_argument("--cases", nargs="+", choices=CASES, default=CASES)
    parser.add_argument("--quick", action="store_true", help="One repeat, smaller payload counts and short Flow/congestion runs")
    parser.add_argument("--timeout-seconds", type=int, default=120, help="Maximum runtime of each executable")
    args = parser.parse_args()
    if len(set(args.cases)) != len(args.cases):
        parser.error("duplicate cases would overwrite measurements")
    if not 1 <= args.timeout_seconds <= 600:
        parser.error("timeout must be in [1, 600]")
    args.build_dir = args.build_dir.resolve()
    args.output = (args.output or args.build_dir / "benchmark/results" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")).resolve()
    return args


def usage():
    return resource.getrusage(resource.RUSAGE_CHILDREN) if resource else None


def check_business(grouped, iterations):
    # Count application payload only. Setup probes, EOF and UDP fragments are separate.
    expected = {f"business/{protocol}/first_reply": (1, 128) for protocol in ("tcp", "tls", "udp")}
    for protocol in ("tcp", "tls"):
        expected[f"business/{protocol}/duplex"] = (2 * iterations, 2 * iterations * 32768)
        expected[f"business/{protocol}/application_eof"] = (1, 0)
    for size in (1400, 4096):
        expected[f"business/udp/roundtrip/{size}"] = (iterations, 2 * iterations * size)
    if grouped.keys() != expected.keys():
        raise ValueError("unexpected or missing business stages")
    for name, samples in grouped.items():
        for sample in samples:
            if (sample["operations"], sample["payload_bytes"]) != expected[name]:
                raise ValueError(f"incorrect operation or payload count for {name}")


def check_flow(directory, rates, pause_ms):
    summary = json.loads((directory / "summary.json").read_text())
    if summary["status"] != "passed" or not summary["pool_resources_released_after_cleanup"]:
        raise ValueError("flow benchmark or cleanup failed")
    if summary["rates_mbps"] != rates or summary["pause_flow_ms"] != pause_ms:
        raise ValueError("flow rates or pause differ from the requested workload")
    with (directory / "timeline.csv").open() as stream:
        timeline = list(csv.DictReader(stream))
    with (directory / "flows.csv").open() as stream:
        flows = list(csv.DictReader(stream))
    for phase in range(len(summary["rates_mbps"])):
        samples = [row for row in timeline if int(row["phase"]) == phase]
        pairs = [row for row in flows if int(row["phase"]) == phase]
        if not samples or len(pairs) != summary["flows"] * summary["directions"]:
            raise ValueError(f"incomplete flow samples for phase {phase}")
        if sum(int(r["received_bytes"]) for r in samples) != sum(int(r["received_bytes"]) for r in pairs):
            raise ValueError(f"timeline and per-flow byte totals differ for phase {phase}")


def relay_rows(path, case, repeats):
    data = json.loads(path.read_text())
    if not data["passed"] or data["target"] != case or data["repeats"] != repeats or not data["samples"]:
        raise ValueError("incomplete benchmark result")
    grouped = {}
    for sample in data["samples"]:
        grouped.setdefault(sample["case"], []).append(sample)
    if case == "business":
        check_business(grouped, data["iterations"])
    rows = []
    for name, samples in grouped.items():
        if len(samples) != repeats:
            raise ValueError(f"incomplete repeats for {name}")
        row = {"target": case, "case": name, "repeats": len(samples),
               "median_ns_per_operation": statistics.median(s["ns_per_operation"] for s in samples),
               "median_operations_per_second": statistics.median(s["operations_per_second"] for s in samples),
               "median_payload_mbps": statistics.median(s["payload_mbps"] for s in samples),
               "median_cpu_seconds": statistics.median(s["cpu_seconds"] for s in samples),
               "min_seconds": min(s["seconds"] for s in samples), "max_seconds": max(s["seconds"] for s in samples)}
        for key in ("rtt_p50_us", "rtt_p95_us", "rtt_p99_us", "offered_pps", "loss_pct"):
            row["median_" + key] = (statistics.median(s["details"][key] for s in samples)
                                    if key in samples[0]["details"] else None)
        rows.append(row)
    return rows


def main():
    args = arguments()
    args.output.mkdir(parents=True, exist_ok=False)  # Never overwrite recorded measurements.
    environment = {"started_utc": datetime.now(timezone.utc).isoformat(), "platform": platform.platform(),
                   "machine": platform.machine(), "processor": platform.processor(), "python": sys.version,
                   "build_dir": str(args.build_dir), "quick": args.quick, "runs": []}
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.exists():
        (args.output / "cpuinfo.txt").write_text(cpuinfo.read_text())
    cache = args.build_dir / "CMakeCache.txt"
    if cache.exists():
        environment["cmake"] = [line for line in cache.read_text().splitlines()
                                if line.startswith(("CMAKE_BUILD_TYPE:", "CMAKE_CXX_COMPILER:", "CMAKE_CXX_FLAGS",
                                                    "ENABLE_IO_URING:", "BUILD_TESTING:", "BUILD_BENCHMARKS:"))]
    source = Path(__file__).resolve().parent.parent
    environment["benchmark_sha256"] = {str(path.relative_to(source)): hashlib.sha256(path.read_bytes()).hexdigest()
                                       for path in sorted(source.joinpath("benchmark").iterdir())
                                       if path.suffix in (".cpp", ".h", ".py")}
    git = subprocess.run(["git", "rev-parse", "HEAD"], cwd=source, text=True, capture_output=True)
    if git.returncode == 0:
        environment["git_head"] = git.stdout.strip()
        state = subprocess.run(["git", "status", "--short"], cwd=source, text=True, capture_output=True)
        environment["git_status"] = state.stdout
    rows = []
    failed = False
    workloads = list(args.cases)
    if "congestion" in workloads:
        workloads.append("slow-flow")
    phase = 1 if args.quick else 5
    # Rates per direction (Mbps), single-flow pause (ms), phase duration (s).
    flow_cases = {
        "flow": ([0], 0, phase),
        "congestion": ([1000, 100, 500, 1000], 0, phase),
        "slow-flow": ([0], 1000 if args.quick else 3000, 3 if args.quick else 8),
    }
    for case in workloads:
        target = "flow" if case in flow_cases else case
        executable = args.build_dir / "benchmark" / ("benchmark_" + target)
        command = [str(executable)]
        if target == "flow":
            rates, pause_ms, phase_seconds = flow_cases[case]
            command += ["--flows", "100", "--nodes", "3", "--warmup-seconds", "0" if args.quick else "2",
                        "--rates-mbps", ",".join(map(str, rates)), "--pause-flow-ms", str(pause_ms),
                        "--phase-seconds", str(phase_seconds), "--output", str(args.output / case)]
        else:
            command += ["--repeats", "1" if args.quick else "3", "--output", str(args.output / (case + ".json"))]
            if args.quick:
                command += ["--iterations", "1024" if target == "udp_relay" else "256"]
        before = usage()
        started = time.monotonic()
        run = {"case": case, "command": command, "started_utc": datetime.now(timezone.utc).isoformat()}
        log = args.output / (case + ".log")
        print(f"Running {case} -> {log}", flush=True)
        try:
            with log.open("w") as output:
                result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, timeout=args.timeout_seconds, cwd=source)
            run["returncode"] = result.returncode
        except subprocess.TimeoutExpired:
            run["error"] = "timeout"
            run["returncode"] = -1
        except OSError as error:
            run["error"] = str(error)
            run["returncode"] = -1
        run["seconds"] = time.monotonic() - started
        after = usage()
        if after:
            run["cpu_seconds"] = after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
            # ru_maxrss is a high-water mark across children; label it as suite peak, not per-case RSS.
            run["suite_peak_rss_mib"] = after.ru_maxrss / (1024 * 1024 if sys.platform == "darwin" else 1024)
        if run["returncode"] == 0:
            try:
                if target == "flow":
                    check_flow(args.output / case, rates, pause_ms)
                else:
                    rows.extend(relay_rows(args.output / (case + ".json"), case, 1 if args.quick else 3))
            except (OSError, ValueError, KeyError, TypeError) as error:
                run["error"] = f"invalid measurement: {error}"
                print(f"{case}: {run['error']}", file=sys.stderr)
        run["passed"] = run["returncode"] == 0 and "error" not in run
        failed |= not run["passed"]
        environment["runs"].append(run)
        (args.output / "environment.json").write_text(json.dumps(environment, indent=2, ensure_ascii=False) + "\n")
    if rows:
        with (args.output / "relays.csv").open("w", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    lines = ["# 业务流程与通道性能记录", "", f"开始时间（UTC）：{environment['started_utc']}",
             f"运行环境：{environment['platform']}，{environment['machine']}",
             f"模式：{'短时验证，单次采样' if args.quick else '业务与 Relay 重复三次，Flow 单次连续采样'}", "",
             "| 用例 | 状态 | 总耗时 s | 进程 CPU s | 累计子进程峰值 RSS MiB |", "|---|---|---:|---:|---:|"]
    for run in environment["runs"]:
        lines.append(f"| {run['case']} | {'通过' if run['passed'] else '失败'} | {run['seconds']:.3f} | "
                     f"{run.get('cpu_seconds', 0):.3f} | {run.get('suite_peak_rss_mib', 0):.2f} |")
    lines += ["", "RSS 为本轮已退出子进程的累计峰值。命令、错误和环境见 environment.json。"]
    business = [row for row in rows if row["target"] == "business"]
    if business:
        lines += ["", "## 真实单节点业务", "",
                  "首次往返从本地连接或首包开始，包含建流和 64 字节请求及应答。控制面注册与发现已完成。",
                  "双向吞吐仅含稳定传输。应用 EOF 从双方半关闭开始计时，另行检查会话排空。", "",
                  "| 协议 | 首次往返 ms | 双向吞吐 Mbps | 应用 EOF ms |", "|---|---:|---:|---:|"]
        by_name = {row["case"]: row for row in business}
        for protocol in ("tcp", "tls", "udp"):
            prefix = f"business/{protocol}/"
            first = by_name[prefix + "first_reply"]["median_ns_per_operation"] / 1e6
            duplex = by_name.get(prefix + "duplex")
            close = by_name.get(prefix + "application_eof")
            rate = f"{duplex['median_payload_mbps']:.2f}" if duplex else "—"
            eof = f"{close['median_ns_per_operation'] / 1e6:.3f}" if close else "—"
            lines.append(f"| {protocol.upper()} | {first:.3f} | {rate} | {eof} |")
    latency = [row for row in rows if row["median_rtt_p50_us"] is not None]
    if latency:
        lines += ["", "## UDP 单在途往返", "", "各列为每轮分位数的中位数。", "",
                  "| 用例 | p50 μs | p95 μs | p99 μs |", "|---|---:|---:|---:|"]
        for row in latency:
            lines.append(f"| {row['case']} | {row['median_rtt_p50_us']:.1f} | "
                         f"{row['median_rtt_p95_us']:.1f} | {row['median_rtt_p99_us']:.1f} |")
    channels = [row for row in rows if row["target"] != "business"]
    if channels:
        lines += ["", "## 通道微基准", "",
                  "| 用例 | 次数 | 中位耗时 ns/操作 | 中位操作/秒 | 中位载荷 Mbps | 丢包率 |",
                  "|---|---:|---:|---:|---:|---:|"]
        for row in channels:
            loss = row["median_loss_pct"]
            loss_text = f"{loss:.3f}%" if loss is not None else "—"
            lines.append(f"| {row['case']} | {row['repeats']} | {row['median_ns_per_operation']:.1f} | "
                         f"{row['median_operations_per_second']:.0f} | {row['median_payload_mbps']:.2f} | {loss_text} |")
    if rows:
        lines += ["", "业务和通道原始记录见各自的 JSON，汇总见 relays.csv。吞吐只计入成功交付的业务载荷，包含数据校验耗时。"]
    if any((args.output / case / "summary.json").exists() for case in ("flow", "congestion", "slow-flow")):
        flow_report = Path(__file__).with_name("flow_report.py")
        result = subprocess.run([sys.executable, str(flow_report), str(args.output)], cwd=source)
        failed |= result.returncode != 0
        lines += ["", "多跳吞吐、调速收敛、流间公平性与缓存记录见 [Flow 报告](flow-report.md)。"]
    (args.output / "报告.md").write_text("\n".join(lines) + "\n")
    print(f"Saved report: {args.output / '报告.md'}", flush=True)
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
