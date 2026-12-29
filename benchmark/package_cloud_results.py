#!/usr/bin/env python3
"""Archive cloud_mix measurements and offline tools without copying live configs or complete logs."""

import argparse
import json
import tempfile
import zipfile
from pathlib import Path

import summarize


def portable_args(folder):
    settings = json.loads((folder / "args.json").read_text(encoding="utf-8"))
    for field in ("build_dir", "output", "producer_binary", "consumer_binary"):
        if settings.get(field):
            path = Path(settings[field])
            if path.is_absolute():
                settings[field] = str(path.relative_to(Path.cwd()) if path.is_relative_to(Path.cwd()) else path.name)
    return json.dumps(settings, indent=2)


def add_run(archive, folder):
    prefix = folder.name + "/"
    archive.writestr(prefix + "args.json", portable_args(folder))
    archive.write(folder / "results.jsonl", prefix + "results.jsonl")
    for trace in sorted(folder.glob("*.delay")):
        archive.write(trace, prefix + trace.name)
    if (folder / "buffers.log").is_file():
        archive.write(folder / "buffers.log", prefix + "buffers.log")
    else:
        lines = [f"{log.stem} {line}" for log in sorted(folder.glob("*.log"))
                 for line in log.read_text(encoding="utf-8").splitlines() if "SO_RCVBUF" in line]
        if lines:
            archive.writestr(prefix + "buffers.log", "\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    summarize.input_arguments(parser)
    parser.add_argument("--output", type=Path, required=True, help="destination ZIP")
    parser.add_argument("--report", type=Path, help="Markdown report alongside a matching per-window CSV")
    args = parser.parse_args()
    folders, rows = summarize.load_runs(args)
    data = summarize.csv_bytes(rows)
    if args.report and args.report.with_suffix(".csv").read_bytes() != data:
        parser.error("report CSV is out of date, rebuild it with summarize.py first")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output.parent) as temp:
        path = Path(temp) / "archive.zip"
        with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=5) as archive:
            for folder in folders:
                add_run(archive, folder)
            for script in (Path(summarize.__file__), Path(__file__)):
                archive.write(script, script.name)
            for name in ("compare.sh", "dtls-compare.sh", "business-final.json"):
                if (args.root / name).is_file():
                    archive.write(args.root / name, name)
            if args.report:
                archive.write(args.report, "docs/" + args.report.name)
                archive.writestr("docs/" + args.report.with_suffix(".csv").name, data)
            else:
                archive.writestr("summary.csv", data)
        with zipfile.ZipFile(path) as archive:
            if invalid := archive.testzip():
                raise ValueError(f"ZIP integrity check failed: {invalid}")
        path.replace(args.output)
    print(f"{args.output}: {len(folders)} runs, {len(rows)} windows")


if __name__ == "__main__":
    main()
