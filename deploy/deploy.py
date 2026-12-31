"""Outbound Deploy client. Only declared release entry points can start local jobs."""

from __future__ import annotations

import argparse
import asyncio
import base64
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE if (HERE / "deploy_shared.py").exists() else HERE.parent / "dashboard"))
import deploy_shared as wire
import deploy_host as host

TASKS = (set(wire.STEPS) - {"confirm"}) | {"recheck", "rollback", "commit", "cancel"}
FINAL = ("commit", "cancel", "rollback")
PREVIOUS = {
    "recheck": "prepare",
    "upgrade": "recheck",
    "verify": "upgrade",
}


class Store:
    def __init__(self, root, role, arch, node, config, *, readonly=False):
        self.root, self.role, self.arch = root, role, arch
        self.node, self.config = node, config
        self.tasks = root / "tasks"
        self.packages = root / "packages"
        if readonly:
            return
        for path in (root, self.tasks, self.packages, root / "runs"):
            path.mkdir(mode=0o700, parents=True, exist_ok=True)
            wire.require(not path.is_symlink(), "unsafe state directory")

    def verify(self, folder, package, *, step=None):
        obj, actual = wire.manifest(folder)
        wire.require(actual == package, "package mismatch")
        files = wire.selected(obj, self.arch, self.role)
        wire.check_files(
            folder,
            files,
            entry=obj["rollback"] if step == "rollback" else None,
            scripts_only=step == "verify",
        )
        return obj

    def import_baseline(self, source):
        active = self.root / "active.json"
        wire.require(
            not active.exists() or wire.decode(active.read_bytes()).get("closed"),
            "cancel preparation before changing the baseline",
        )
        obj, package = wire.manifest(source)
        files = wire.selected(obj, self.arch, self.role)
        dest = self.packages / package
        with tempfile.TemporaryDirectory(dir=self.packages) as tmp:
            folder = Path(tmp) / "payload"
            folder.mkdir()
            for name in [*files, "manifest.json"]:
                with wire.regular(source / name).open("rb") as src, (folder / name).open("xb") as dst:
                    shutil.copyfileobj(src, dst, wire.BLOCK)
                    dst.flush()
                    os.fsync(dst.fileno())
            self.verify(folder, package)
            for name, row in files.items():
                if "component" in row:
                    component = row["component"]
                    version = subprocess.check_output(
                        ["dpkg-query", "-W", "-f=${Version}", "relayweave-" + component], text=True
                    ).strip()
                    wire.check_deb(folder / name, component, version, self.arch)
                    wire.require(version == obj["version"], "baseline does not match installed version")
            if dest.exists():
                self.verify(dest, package)
            else:
                wire.sync_dir(folder)
                folder.rename(dest)
                wire.sync_dir(self.packages)
        wire.atomic(self.root / "releases.json", wire.encode({"current": package, "previous": None}))

    async def accept_package(self, msg, reader, writer):
        package = msg["package"]
        wire.require(wire.HASH.fullmatch(package), "invalid package ID")
        dest = self.packages / package
        wire.require(not dest.is_symlink(), "unsafe package path")
        if dest.exists():
            await asyncio.to_thread(self.verify, dest, package)
            return
        with tempfile.TemporaryDirectory(dir=self.packages, prefix=".receive-") as work:
            folder = Path(work) / "payload"
            folder.mkdir()
            wire.atomic(folder / "manifest.json", base64.b64decode(msg["manifest.json"], validate=True))
            obj, actual = await asyncio.to_thread(wire.manifest, folder)
            wire.require(actual == package, "wrong manifest")
            files = wire.selected(obj, self.arch, self.role)
            names = sorted(files)
            wire.require(names == msg["files"], "wrong file set")
            await wire.send(writer, {"status": "send"})
            for name in names:
                left = files[name]["size"]
                digest = hashlib.sha256()
                with (folder / name).open("xb") as f:
                    while left:
                        part = await asyncio.wait_for(reader.readexactly(min(wire.BLOCK, left)), 60)
                        digest.update(part)
                        f.write(part)
                        left -= len(part)
                    wire.require(digest.hexdigest() == files[name]["sha256"], f"corrupt file: {name}")
                    f.flush()
                    os.fsync(f.fileno())
            wire.sync_dir(folder)
            folder.rename(dest)
            wire.sync_dir(self.packages)

    def read(self, task):
        path = self.tasks / task / "state.json"
        wire.require(wire.NAME.fullmatch(task) and not path.parent.is_symlink(), "unsafe task path")
        return wire.decode(wire.regular(path).read_bytes()) if path.exists() else {}

    def save(self, state):
        folder = self.tasks / state["task"]
        folder.mkdir(mode=0o700, exist_ok=True)
        wire.require(not folder.is_symlink(), "unsafe task path")
        wire.sync_dir(self.tasks)
        wire.atomic(folder / "state.json", wire.encode(state))

    def recover(self):
        # A lost transient unit is not evidence that its script did nothing.
        for path in self.packages.glob(".receive-*"):
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
        active = self.root / "active.json"
        if active.exists():
            current = wire.decode(active.read_bytes())
            if not current.get("closed") and current.get("busy"):
                self.reconcile(self.read(current["busy"]))

    def cleanup(self, state):
        # Called only after the local run is closed. Keep task receipts valid for retries.
        try:
            cache = self.root / "releases.json"
            releases = wire.decode(wire.regular(cache).read_bytes()) if cache.exists() else {}
            wire.prune_packages(self.packages, (releases.get("current"), releases.get("previous")))
            work = self.root / "runs" / state["run"]
            if state["step"] == "commit" and work.exists() and not work.is_symlink():
                for path in work.iterdir():
                    if path.name in ("node.old", "agent.old", "dashboard.old", "preflight.json"):
                        continue
                    if path.is_dir() and not path.is_symlink():
                        shutil.rmtree(path)
                    else:
                        path.unlink()
                if not any(work.iterdir()):
                    work.rmdir()
            elif work.exists() and state["run"] != releases.get("backup_run"):
                shutil.rmtree(work)
            # Forget only expired, finished runs. Unresolved runs are never aged out.
            finished = sorted(
                (p for step in FINAL for p in self.tasks.glob(f"*-{step}/state.json")),
                key=lambda p: p.stat().st_mtime_ns,
                reverse=True,
            )
            for path in finished[2:]:
                receipt = self.read(path.parent.name)
                run = receipt["run"]
                if (
                    receipt["status"] != "succeeded"
                    or receipt["expires"] > time.time()
                    or run == state["run"]
                    or not wire.ID.fullmatch(run)
                ):
                    continue
                old = self.root / "runs" / run
                if old.exists() and run != releases.get("backup_run"):
                    shutil.rmtree(old)
                for step in TASKS:
                    folder = self.tasks / (run + "-" + step)
                    if folder.exists() and folder != path.parent:
                        shutil.rmtree(folder)
                shutil.rmtree(path.parent)
        except (OSError, ValueError, KeyError):
            logging.exception("could not clean completed deployment files")

    def reconcile(self, state):
        if state.get("status") != "running":
            return state
        rc = subprocess.run(["systemctl", "is-active", "--quiet", state["unit"]], timeout=15).returncode
        if rc:
            state = self.read(state["task"])
            if state["status"] == "running":
                state.update(status="interrupted", error="check local installation before recovery")
                self.save(state)
        return state

    def launch(self, state):
        subprocess.run(
            [
                "systemd-run",
                "--quiet",
                "--collect",
                "--unit",
                state["unit"],
                "--property=RuntimeMaxSec=1800",
                sys.executable,
                "-I",
                str(Path(__file__).resolve()),
                "--config",
                str(self.config),
                "--worker",
                state["task"],
            ],
            check=True,
            timeout=30,
        )

    @property
    def components(self):
        return ("node", "agent", "dashboard") if self.role == "master" else ("node", "agent")

    def status(self):
        # Read-only, even when the service is stopped or a worker is interrupted.
        path = self.root / "active.json"
        current = wire.decode(path.read_bytes()) if path.exists() else {}
        result = {"node": self.node, "active": current, "components": {}}
        if current.get("busy"):
            result["task"] = self.read(current["busy"])
            phase = self.root / "runs" / current["run"] / "phase.json"
            if phase.exists():
                result["phase"] = wire.decode(phase.read_bytes())
        for c in self.components:
            info = result["components"][c] = {"held": (self.root / ("hold-" + c)).exists()}
            try:
                info["service"] = host.prop(c, "ActiveState")
                info["version"] = host.installed(c)
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                info["error"] = str(exc)
        return result

    def resolve(self, run, package):
        active = self.root / "active.json"
        with (self.root / "execution.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("worker still active") from exc
            current = wire.decode(active.read_bytes()) if active.exists() else {}
            if not current or (current.get("closed") and not self.read(run + "-prepare")):
                # Package delivered, but no prepare task was ever accepted.
                return
            wire.require(current["run"] == run and current["package"] == package, "different active run")
            if current.get("closed"):
                return
            task = self.read(current["busy"])
            if task.get("unit"):
                status = host.run("systemctl", "show", task["unit"], "--property=ActiveState", "--value")
                wire.require(status in ("inactive", "failed"), "worker still active")
            wire.require(not host.run("dpkg", "--audit"), "incomplete dpkg transaction")
            opts = wire.decode(self.config.read_bytes())
            for c in self.components:
                version = host.installed(c)
                path = self.config.parent / (
                    opts.get("node_config", "node.json") if c == "node" else c + ".json"
                )
                host.validate(c, version, path)
                if (self.root / ("hold-" + c)).exists():
                    host.start(c, self.root)
                wire.require(host.prop(c, "ActiveState") == "active", f"{c} is not running")
                if c != "dashboard":
                    pid = int(host.prop(c, "MainPID"))
                    wire.require(
                        pid > 0
                        and wire.digest(Path(f"/proc/{pid}/exe"))
                        == wire.digest(Path("/usr/bin") / host.unit(c)),
                        f"{c} process mismatch",
                    )
            # Preserve all receipts, original errors, backups and the previous baseline.
            wire.atomic(active, wire.encode(dict(current, closed=True, resolved=True)))

    def request(self, msg):
        # Serialize CLI recovery with incoming commands. Workers own execution.lock separately.
        with (self.root / "request.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            return self.dispatch(msg)

    def dispatch(self, msg):
        run, step, package = msg["run"], msg["step"], msg["package"]
        wire.require(wire.HASH.fullmatch(package) and wire.ID.fullmatch(run), "invalid task")
        task = run + "-" + step
        wire.require(msg["task"] == task and msg["node"] == self.node, "wrong task or target")
        command = msg["command"]
        if command == step == "resolve":
            self.resolve(run, package)
            return dict(status="succeeded", task=task, node=self.node, package=package)
        wire.require(step in TASKS, "invalid step")
        state = self.reconcile(self.read(task))
        if command == "status":
            return state or dict(status="missing", task=task, node=self.node, package=package)
        wire.require(
            command in ("arm", "go") if step == "upgrade" else command == "execute",
            "invalid task command",
        )
        identity = hashlib.sha256(wire.encode({k: v for k, v in msg.items() if k != "command"})).hexdigest()
        if state:
            wire.require(state["digest"] == identity, "task ID conflict")
            retry_commit = step == "commit" and state["status"] in ("interrupted", "failed")
            if not retry_commit and (command != "go" or state["status"] != "armed"):
                return state
        wire.require(command != "go" or state.get("status") == "armed", "Go without Arm")
        if step in ("prepare", "recheck", "upgrade"):
            wire.require(time.time() < msg["expires"], "expired task")
        active = self.root / "active.json"
        current = wire.decode(active.read_bytes()) if active.exists() else {}
        if step == "commit":
            # Metadata only. The same request can finish after any interrupted write,
            # including a crash between closing active.json and saving the receipt.
            wire.require(
                current.get("run") == run
                and current["package"] == package
                and not current.get("rollback")
                and not current.get("resolved")
                and current.get("busy") in (run + "-verify", task),
                "inactive commit",
            )
            verified = self.read(run + "-verify")
            wire.require(
                verified.get("status") == "succeeded" and verified["package"] == package,
                "verification incomplete",
            )
            state = dict(msg, digest=identity, status="succeeded")
            self.execute(state)
            wire.atomic(active, wire.encode(dict(current, busy=task, closed=True)))
            self.cleanup(state)
            self.save(state)
            return state
        if step == "prepare":
            wire.require(not current or current.get("closed"), "previous run still active")
            current = {"run": run, "package": package}
        if step == "cancel" and (not current or current.get("closed")):
            state = dict(msg, digest=identity, status="succeeded")
            self.save(state)
            cache = self.root / "releases.json"
            releases = wire.decode(cache.read_bytes()) if cache.exists() else {}
            if package not in (releases.get("current"), releases.get("previous")):
                shutil.rmtree(self.packages / package, ignore_errors=True)
            return state
        wire.require(
            current.get("run") == run and current.get("package") == package and not current.get("closed"),
            "inactive run",
        )
        if current.get("rollback"):
            raise ValueError("rollback started")
        prev = PREVIOUS.get(step)
        busy = current.get("busy")
        last = state
        if busy:
            if busy != task:
                last = self.reconcile(self.read(busy))
            wire.require(last and last["status"] != "running", "another local job is running")
        if prev:
            wire.require(
                busy == run + "-" + prev and last.get("status") == "succeeded", "previous step incomplete"
            )
        if command == "arm":
            self.verify(self.packages / package, package)
        if command == "go":
            current["switching"] = True
        if step == "cancel":
            wire.require(not current.get("switching"), "already switching")
        if step in ("cancel", "rollback"):
            current["rollback"] = True
        state = dict(
            msg,
            digest=identity,
            status="armed" if command == "arm" else "running",
            unit="rw-deploy-" + identity[:32] + ".service",
        )
        self.save(state)
        if command == "arm":
            # Arm commits one file. Only Go advances the last executed step.
            return state
        current["busy"] = task
        wire.atomic(active, wire.encode(current))
        try:
            self.launch(state)
        except (OSError, subprocess.SubprocessError) as exc:
            # Never resend a launch whose outcome is unknown.
            if self.read(task)["status"] == "running":
                self.save(dict(state, status="interrupted", error=str(exc)[:300]))
        return self.read(task)

    def worker(self, task):
        with (self.root / "execution.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = self.read(task)
            wire.require(state["status"] == "running", "job is not pending")
            active = self.root / "active.json"
            current = wire.decode(active.read_bytes())
            wire.require(not current.get("closed") and current["busy"] == task, "stale job")
            try:
                state.update(result=self.execute(state), status="succeeded")
                if state["step"] in FINAL:
                    wire.atomic(active, wire.encode(dict(current, closed=True)))
                    self.cleanup(state)
            except Exception as exc:
                state.update(status="failed", error=str(exc)[:400])
            self.save(state)

    def execute(self, state):
        step, run = state["step"], state["run"]
        work = self.root / "runs" / run
        work.mkdir(mode=0o700, exist_ok=True)
        wire.require(not work.is_symlink(), "unsafe task directory")
        wire.sync_dir(work.parent)
        if step == "cancel":
            return {}
        if step == "commit":
            cache = self.root / "releases.json"
            old = wire.decode(cache.read_bytes()) if cache.exists() else {}
            if old.get("backup_run") == run:
                wire.require(old["current"] == state["package"], "commit package mismatch")
                return {}
            wire.atomic(
                cache,
                wire.encode({"current": state["package"], "previous": old.get("current"), "backup_run": run}),
            )
            prior = old.get("backup_run")
            if prior and prior != run and wire.ID.fullmatch(prior):
                shutil.rmtree(self.root / "runs" / prior, ignore_errors=True)
            return {}
        folder = self.packages / state["package"]
        # Post-upgrade checks inspect live processes, not the cached install archives.
        obj = self.verify(folder, state["package"], step=step)
        scripts = {s["id"]: s.get("script") for s in obj["workflow"]}
        entry = obj["rollback"] if step == "rollback" else scripts["prepare" if step == "recheck" else step]
        cmd = (
            [sys.executable, "-I", str(folder / entry)]
            if entry.endswith(".py")
            else ["/bin/sh", str(folder / entry)]
        )
        context = {
            "step": step,
            "node": self.node,
            "role": self.role,
            "master": state["master"],
            "package": str(folder),
            "config": str(self.config),
            "work": str(work),
            "arch": self.arch,
            "root": str(self.root),
        }
        with (self.tasks / state["task"] / "output.log").open("ab") as log:
            result = subprocess.run(
                cmd, cwd=work, input=wire.encode(context), stdout=log, stderr=log, timeout=1700
            )
        report = work / (step + ".json")
        data = wire.decode(wire.regular(report).read_bytes()) if report.exists() else {}
        if result.returncode:
            state["recovery"] = data.get("recovery", {})
            raise ValueError(
                data.get("error") or f"{step} failed ({result.returncode}), see {state['task']}/output.log"
            )
        return data


async def session(store, config, identity):
    node, role, pem, key = identity
    if role == "master":
        reader, writer = await asyncio.open_unix_connection(config.get("socket", wire.SOCKET))
    else:
        reader, writer = await asyncio.open_connection("127.0.0.1", config.get("port", 19091))
    try:
        await wire.send(
            writer,
            dict(
                node_id=node,
                arch=store.arch,
                deploy_version=wire.DEPLOY_VERSION,
                protocol_version=wire.PROTOCOL,
            ),
        )
        if role == "slave":
            query = await asyncio.wait_for(wire.receive(reader), 20)
            wire.require(query["protocol_version"] == wire.PROTOCOL, "protocol mismatch")
            proof = wire.prove(key, bytes.fromhex(query["nonce"]), node)
            await wire.send(writer, {"signature": proof, "chain": pem.decode("ascii")})
        while True:
            msg = await asyncio.wait_for(wire.receive(reader), 90)
            if msg["command"] == "ping":
                reply = {"status": "pong"}
            elif msg["command"] == "package":
                await store.accept_package(msg, reader, writer)
                reply = {"status": "ready"}
            else:
                reply = await asyncio.to_thread(store.request, msg)
            await wire.send(writer, reply)
    except (ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        await wire.send(writer, {"status": "failed", "error": str(exc)[:300]})
        raise
    finally:
        writer.close()


async def serve(store, config, path, identity):
    store.recover()
    delay = 1
    while True:
        start = time.monotonic()
        try:
            if identity is None:
                identity = wire.node_identity(path)
            wire.require(identity[:2] == (store.node, store.role), "local identity changed")
            await session(store, config, identity)
        except Exception as exc:
            logging.warning("Deploy disconnected: %s", exc)
        identity = None
        delay = 1 if time.monotonic() - start > 15 else min(15, delay * 2)
        await asyncio.sleep(delay)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=Path("/etc/relayweave/deploy.json"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--status", action="store_true", help="show local deployment and component state")
    mode.add_argument(
        "--resolve", metavar="RUN", help="validate repaired services and close the matching run"
    )
    mode.add_argument("--worker")
    mode.add_argument("--check-config", action="store_true")
    mode.add_argument("--baseline", type=Path, help="import a release directory matching the installed Debs")
    args = parser.parse_args()
    path = args.config.absolute()
    config = wire.decode(path.read_bytes())
    node_config = path.parent / config.get("node_config", "node.json")
    if args.status:
        cluster = wire.decode(node_config.read_bytes())["cluster"]
        node, role = cluster["node_id"], cluster["role"]
    else:
        identity = wire.node_identity(node_config)
        node, role = identity[:2]
    wire.require(role in ("master", "slave"), "invalid role")
    if args.check_config:
        return
    store = Store(
        Path(config.get("state", "/var/lib/relayweave-deploy")),
        role,
        subprocess.check_output(["dpkg", "--print-architecture"], text=True).strip(),
        node,
        path,
        readonly=args.status,
    )
    if args.status:
        print(json.dumps(store.status(), indent=2, allow_nan=False))
    elif args.resolve:
        current = wire.decode((store.root / "active.json").read_bytes())
        wire.require(current["run"] == args.resolve, "wrong run ID")
        store.request(
            dict(
                command="resolve",
                step="resolve",
                node=node,
                run=args.resolve,
                task=args.resolve + "-resolve",
                package=current["package"],
            )
        )
        print("Resolved", args.resolve)
    elif args.baseline:
        store.import_baseline(args.baseline)
    elif args.worker:
        store.worker(args.worker)
    else:
        asyncio.run(serve(store, config, node_config, identity))


if __name__ == "__main__":
    main()
