"""RelayWeave v1 release script. Runs in a private per-run directory, never in Dashboard."""

from __future__ import annotations

from contextlib import closing
import hashlib
import json
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, "/usr/lib/relayweave/deploy")
import deploy_shared as wire
from deploy_shared import require
from deploy_host import installed, prop, protect, run, start, unit, validate

ETC = Path("/etc/relayweave")
DB = Path("/var/lib/relayweave-dashboard")
BOOT_ID = Path("/proc/sys/kernel/random/boot_id")


def state(path):
    return wire.decode(wire.regular(path).read_bytes())


def migrate_config(component: str, source_version: str, target_version: str, original: bytes) -> bytes:
    """Return the config to install. 1.1.0 and 1.1.1 share the format, including relative paths."""
    return original


def permissions(path):
    st = wire.regular(path).stat()
    return dict(uid=st.st_uid, gid=st.st_gid, mode=st.st_mode & 0o777)


def check_upgrade_version(source, manifest):
    allowed = manifest["from_versions"]
    require(allowed == ["older"] or source in allowed, "unsupported source version")
    require(
        subprocess.run(["dpkg", "--compare-versions", source, "lt", manifest["version"]]).returncode == 0,
        f"upgrade requires a higher version than {source}",
    )


def snapshot_check(stage, work, name):
    # Exercise the target release's validators on consistent copies, including WAL data.
    source = DB / (name + ".sqlite3")
    copy = work / (name + ".check")
    with (
        closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src,
        closing(sqlite3.connect(copy)) as dst,
    ):
        src.backup(dst)
    code = "import sys,sqlite3; sys.path.insert(0,sys.argv[1]); " + (
        "from history_store import HistoryStore; HistoryStore(sys.argv[2]).close()"
        if name == "history"
        else "from upgrade import check_database; check_database(sqlite3.connect(sys.argv[2]))"
    )
    run("/usr/bin/python3", "-I", "-B", "-c", code, stage / "usr/lib/relayweave/dashboard", copy)


def agent_id(config):
    path = ETC / config["certificate"]["certificate_chain"]
    san = wire.openssl("x509", "-in", path, "-noout", "-ext", "subjectAltName").decode()
    matches = re.findall(r"URI:urn:relayweave:(?:agent|producer):([a-zA-Z0-9._-]+)", san)
    require(len(matches) == 1, "expected one deployment Agent")
    return matches[0]


def baseline(root, arch, role, versions):
    path = root / "releases.json"
    if not path.exists():
        return None
    package = state(path)["current"]
    require(wire.HASH.fullmatch(package), "invalid baseline ID")
    folder = root / "packages" / package
    obj, actual = wire.manifest(folder)
    require(actual == package, "wrong baseline")
    wire.check_files(folder, wire.selected(obj, arch, role))
    return package if set(versions.values()) == {obj["version"]} else None


class Release:
    def __init__(self, context):
        self.ctx = context
        self.root, self.work, self.package = [Path(context[k]) for k in ("root", "work", "package")]
        self.stage = self.work / "stage"
        self.opts = state(Path(context["config"]))
        self.master = context["role"] == "master"
        self.obj = state(self.package / "manifest.json")
        self.debs = self.packages(self.package, self.obj)
        self.metadata = self.work / "preflight.json"

    def packages(self, folder, obj):
        rows = wire.selected(obj, self.ctx["arch"], self.ctx["role"])
        return {f["component"]: folder / name for name, f in rows.items() if "component" in f}

    def config_path(self, component):
        if component == "node":
            return Path(self.ctx["config"]).parent / self.opts.get("node_config", "node.json")
        return ETC / (component + ".json")

    def inspect(self):
        node_path = self.config_path("node")
        node, role, *_ = wire.node_identity(node_path)
        require((node, role) == (self.ctx["node"], self.ctx["role"]), "identity drift")
        agent = state(ETC / "agent.json")
        if self.master:
            require(
                any(
                    s["name"] == wire.SERVICE and s["protocol"] == "tls" and s["target_host"] == "127.0.0.1"
                    for s in agent["services"]
                ),
                "missing deploy service",
            )
        else:
            (forward,) = [f for f in agent["forwards"] if f["service"] == wire.SERVICE]
            require(
                forward["protocol"] == "tls"
                and forward["listen_address"] == "127.0.0.1"
                and forward["listen_port"] == self.opts.get("port", 19091),
                "invalid local deployment forward",
            )
        versions, configs, hashes, starts = {}, {}, {}, {}
        config_paths = {self.config_path(c).resolve() for c in self.debs}
        for path in (Path(self.ctx["config"]), ETC / "upgrade.json"):
            if path.exists():
                hashes[str(path)] = wire.digest(path)
        for component in self.debs:
            source = installed(component)
            # The first installation may already have bootstrapped the target Dashboard.
            if source == self.obj["version"]:
                require(component == "dashboard", "target version already installed")
            elif source not in versions.values():
                check_upgrade_version(source, self.obj)
            versions[component] = source
            path = self.config_path(component)
            configs[component] = permissions(path)
            hashes[str(path)] = wire.digest(path)
            for name, value in state(path)["certificate"].items():
                if name == "server_name":
                    continue
                file = path.parent / value
                require(file.resolve() not in config_paths, "certificate or policy aliases configuration")
                hashes[str(file)] = (
                    "missing" if name == "revoked_file" and not file.exists() else wire.digest(file)
                )
            fields = ["ActiveState", "ExecMainStartTimestampMonotonic"]
            if component != "dashboard":
                fields.extend(("CapabilityBoundingSet", "AmbientCapabilities"))
            output = run("systemctl", "show", unit(component), "--property=" + ",".join(fields))
            props = dict(line.split("=", 1) for line in output.splitlines())
            require(props["ActiveState"] == "active", "component not running")
            starts[component] = props["ExecMainStartTimestampMonotonic"]
            for field in fields[2:]:
                require("cap_net_raw" in props[field].lower().split(), "CAP_NET_RAW missing")
        base = baseline(self.root, self.ctx["arch"], role, versions)
        return dict(
            boot=BOOT_ID.read_text().strip(),
            baseline=base,
            versions=versions,
            configs=configs,
            hashes=hashes,
            starts=starts,
            agent=agent_id(agent),
        )

    def preflight(self, recheck):
        info = self.inspect()
        if recheck:
            previous = state(self.metadata)
            # Deploy rechecks the file digests before launching this script.
            info["installed_size"] = previous["installed_size"]
            info["candidates"] = previous["candidates"]
            require(info == previous, "environment changed since preparation")
        else:
            info["candidates"] = {}
            info["installed_size"] = sum(
                wire.check_deb(path, c, self.obj["version"], self.ctx["arch"])
                for c, path in self.debs.items()
            )
        need = 64 * 1024**2 + info["installed_size"]
        for directory in (self.work, Path("/usr"), ETC):
            require(shutil.disk_usage(directory).free > need * 2, "insufficient disk space")
        require(not run("dpkg", "--audit"), "incomplete dpkg transaction")
        simulation = run("apt-get", "-s", "--no-remove", "--no-download", "install", *self.debs.values())
        for line in simulation.splitlines():
            if line.startswith(("Inst ", "Remv ", "Conf ")):
                require(
                    line.split()[1].split(":")[0] in {unit(c) for c in self.debs},
                    "unplanned dependency change",
                )
        for c, path in self.debs.items():
            source = self.config_path(c)
            backup = self.work / (c + ".old")
            candidate = self.work / (c + ".new")
            if not recheck:
                run("dpkg-deb", "-x", path, self.stage)
                original = wire.regular(source).read_bytes()
                wire.atomic(backup, original)
                migrated = migrate_config(c, info["versions"][c], self.obj["version"], original)
                wire.atomic(candidate, migrated)
                info["candidates"][c] = hashlib.sha256(migrated).hexdigest()
            self.saved_config(c, info, restoring=True)
            # Resolve paths only for the staged validator. Never install the check copy.
            check = wire.decode(self.saved_config(c, info))
            for name, value in check["certificate"].items():
                if name != "server_name":
                    check["certificate"][name] = str(source.parent / value)
            with tempfile.TemporaryDirectory(dir=self.work, prefix=".check-") as tmp:
                check_path = Path(tmp) / (c + ".check.json")
                check_path.write_bytes(wire.encode(check))
                if c == "dashboard":
                    py = self.stage / "usr/lib/relayweave/dashboard/dashboard.py"
                    run(
                        "/usr/bin/python3",
                        "-B",
                        py,
                        "--check-config",
                        "--upgrade-config",
                        ETC / "upgrade.json",
                        check_path,
                    )
                    for db in ("history", "workflow"):
                        snapshot_check(self.stage, Path(tmp), db)
                else:
                    run(self.stage / "usr/bin" / unit(c), "--check-config", check_path)
        if not recheck:
            wire.atomic(self.metadata, wire.encode(info))
        return {"baseline": bool(info["baseline"]), "agent": info["agent"]}

    def saved_config(self, component, info, restoring=False):
        name = component + (".old" if restoring else ".new")
        expected = (
            info["hashes"][str(self.config_path(component))] if restoring else info["candidates"][component]
        )
        data = wire.regular(self.work / name).read_bytes()
        require(hashlib.sha256(data).hexdigest() == expected, f"saved config changed: {name}")
        return data

    def phase(self, step, component):
        wire.atomic(self.work / "phase.json", wire.encode({"action": step, "component": component}))

    def stop(self, component):
        self.phase("stopping", component)
        protect(component, self.root, True)
        run("systemctl", "stop", unit(component))
        require(prop(component, "ActiveState") == "inactive", "service did not stop")

    def install(self, component, path, restoring=False):
        self.phase("installing", component)
        require(prop(component, "ActiveState") == "inactive", "service is running")
        info = state(self.metadata)
        live = self.config_path(component)
        if not restoring:
            require(wire.digest(wire.regular(live)) == info["hashes"][str(live)], "live config changed")
        data = self.saved_config(component, info, restoring)
        run("dpkg", "--force-confold", "--install", path, timeout=300)
        # Only the component JSON is replaced. Certificates and revocation files are never restored.
        require(not live.is_symlink(), "config symlink")
        meta = info["configs"][component]
        if not live.exists() or permissions(live) != meta or live.read_bytes() != data:
            wire.atomic(live, data, meta)
        validate(component, info["versions"][component] if restoring else self.obj["version"], live)

    def start(self, component):
        self.phase("starting", component)
        start(component, self.root)

    def check(self, c):
        require(installed(c) == self.obj["version"], "package version mismatch")
        info = state(self.metadata)
        started = int(prop(c, "ExecMainStartTimestampMonotonic"))
        require(
            prop(c, "ActiveState") == "active"
            and started > 0
            and (BOOT_ID.read_text().strip() != info["boot"] or started > int(info["starts"][c])),
            "old process still running",
        )
        if c != "dashboard":
            pid = int(prop(c, "MainPID"))
            require(
                pid > 1
                and wire.digest(Path(f"/proc/{pid}/exe")) == wire.digest(self.stage / "usr/bin" / unit(c)),
                "running executable mismatch",
            )
            return
        folder = self.stage / "usr/lib/relayweave/dashboard"
        build = wire.digest(folder / "dashboard.py")
        version = (folder / "VERSION").read_text().strip()
        port = self.opts.get("dashboard_port", 5000)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        for _ in range(60):
            try:
                with opener.open(f"http://127.0.0.1:{port}/api/upgrade", timeout=2) as response:
                    data = json.load(response)
                if (
                    data.get("dashboard_build") == build
                    and data.get("dashboard_version") == version
                    and data.get("control_ready")
                    and self.ctx["node"] in data["online"]
                ):
                    return
            except (OSError, ValueError):
                pass
            time.sleep(1)
        raise ValueError("Dashboard deployment endpoint not ready")

    @property
    def components(self):
        return ("node", "agent", "dashboard") if self.master else ("node", "agent")

    def rollback(self):
        info = state(self.metadata)
        errors = {}
        restored = []
        for c in self.components:
            try:
                expected = info["versions"][c]
                try:
                    current = installed(c)
                except (ValueError, subprocess.CalledProcessError):
                    current = None
                if current != expected:
                    # The preflight digest pins the old inventory. Only require the Deb being restored.
                    package = info["baseline"]
                    require(package and wire.HASH.fullmatch(package), "manual recovery required: no baseline")
                    folder = self.root / "packages" / package
                    obj, actual = wire.manifest(folder)
                    require(actual == package and obj["version"] == expected, "wrong rollback baseline")
                    old = self.packages(folder, obj)[c]
                    files = wire.selected(obj, self.ctx["arch"], self.ctx["role"])
                    wire.check_files(folder, files, entry=old.name)
                    wire.check_deb(old, c, expected, self.ctx["arch"])
                    self.stop(c)
                    self.install(c, old, restoring=True)
                    require(installed(c) == expected, "rollback version mismatch")
                else:
                    path = self.config_path(c)
                    require(wire.digest(wire.regular(path)) == info["hashes"][str(path)], "config changed")
                    validate(c, expected, path)
            except Exception as exc:
                errors[c] = str(exc)[:180]
                try:
                    protect(c, self.root, True)
                except Exception as guard:
                    errors[c] += f"; hold failed: {guard}"
        for c in self.components:
            if c in errors:
                continue
            try:
                if prop(c, "ActiveState") == "active":
                    protect(c, self.root, False)
                else:
                    self.start(c)
                restored.append(c)
            except Exception as exc:
                errors[c] = str(exc)[:180]
        self.recovery = {"restored": restored, "errors": errors}
        require(not errors, "rollback incomplete: " + ", ".join(errors))
        self.phase("restored", "all")

    def execute(self):
        step = self.ctx["step"]
        if step in ("prepare", "recheck"):
            return self.preflight(step == "recheck")
        if step == "rollback":
            self.rollback()
        elif step == "upgrade":
            # The worker must finish without a control connection or a reachable Master.
            try:
                for c in reversed(self.components):
                    self.stop(c)
                for c in self.components:
                    self.install(c, self.debs[c])
                for c in self.components:
                    self.start(c)
                if not self.master:
                    # Allow a Type=simple process to fail during local initialization.
                    time.sleep(2)
                for c in self.components:
                    self.check(c)
                self.phase("upgraded", "all")
            except Exception as cause:
                try:
                    self.rollback()
                except Exception as recovery:
                    raise ValueError(f"{str(cause)[:240]}; {recovery}") from cause
                raise
        elif step == "verify":
            for c in self.debs:
                self.check(c)
        else:
            raise ValueError("unexpected action")
        return {}


if __name__ == "__main__":
    job = Release(json.load(sys.stdin))
    try:
        result = job.execute()
    except Exception as exc:
        result = {"error": str(exc)[:400], "recovery": getattr(job, "recovery", {})}
        wire.atomic(job.work / (job.ctx["step"] + ".json"), wire.encode(result))
        raise
    wire.atomic(job.work / (job.ctx["step"] + ".json"), wire.encode(result))
