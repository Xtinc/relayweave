#!/usr/bin/env python3
"""Build a streaming release with a SHA-256 inventory."""

import argparse
import io
from pathlib import Path
import re
import sys
import tarfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
import deploy_shared as wire


def check_version(version):
    upstream, _, revision = version.partition("-")
    wire.require(
        re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", upstream)
        and wire.NAME.fullmatch(revision)
        and wire.NAME.fullmatch(version),
        "expected a complete Deb version including the revision",
    )


def build(output, packages, versions, script):
    for version in versions:
        check_version(version)
    paths = {"release.py": script}
    rows = []
    target = None
    for path in packages:
        fields = wire.deb_fields(wire.regular(path))
        component = fields["Package"].removeprefix("relayweave-")
        version, arch = fields["Version"], fields["Architecture"]
        check_version(version)
        wire.require(
            fields["Package"] in {"relayweave-node", "relayweave-agent", "relayweave-dashboard"}
            and wire.ID.fullmatch(arch),
            "unexpected Deb",
        )
        wire.require(target in (None, version), "mixed release versions")
        target = version
        name = f"{component}-{arch}.deb"
        wire.require(name not in paths, f"duplicate {name}")
        paths[name] = path
        rows.append(dict(path=name, component=component, arch=arch))
    rows.append({"path": "release.py"})
    wire.regular(script)
    for row in rows:
        path = paths[row["path"]]
        row.update(size=path.stat().st_size, sha256=wire.digest(path))
    workflow = []
    for step, role in wire.STEPS.items():
        item = {"id": step}
        if role:
            item.update(target=role, script="release.py")
        if step == "upgrade":
            item["mode"] = "disconnect"
        workflow.append(item)
    obj = dict(
        schema_version=1,
        protocol_version=wire.PROTOCOL,
        version=target,
        # Installed schema-1 readers require a nonempty list. The bundled release.py enforces it.
        from_versions=versions or ["older"],
        files=rows,
        workflow=workflow,
        rollback="release.py",
    )
    arches = {r["arch"] for r in rows if r.get("component") in ("node", "agent")}
    wire.require(arches, "no Node or Agent packages")
    for arch in arches:
        wire.selected(obj, arch, "master")
    data = wire.encode(obj)
    wire.require(
        sum(row["size"] for row in rows) + len(data) + 1024 * 1024 <= wire.MAX_BYTES,
        "bundle exceeds Dashboard upload limit",
    )
    with output.open("xb") as f, tarfile.open(fileobj=f, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        info = tarfile.TarInfo("manifest.json")
        info.size = len(data)
        tar.addfile(info, io.BytesIO(data))
        for name, path in paths.items():
            tar.add(path, arcname=name, recursive=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--from-version", action="append", default=[], help="optionally restrict source versions")
    parser.add_argument("--script", type=Path, default=ROOT / "deploy/release.py")
    parser.add_argument("packages", nargs="+", type=Path)
    args = parser.parse_args()
    build(args.output, args.packages, args.from_version, args.script)
