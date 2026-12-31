"""Dashboard-owned upgrade scheduler. One asyncio thread owns sessions and durable transitions."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import logging
import os
from pathlib import Path
import secrets
import shutil
import sqlite3
import tarfile
import tempfile
import threading
import time

import deploy_shared as wire
from deploy_shared import require

END = ("completed", "cancelled", "rolled_back", "resolved")
DISCONNECT = ("go", "rollback")


class ReleaseFile(tarfile.TarInfo):
    @classmethod
    def frombuf(cls, *args):
        member = super().frombuf(*args)
        # Reject links, sparse files and extended headers before tarfile reads their payload.
        require(member.type in (tarfile.REGTYPE, tarfile.AREGTYPE), "expected a plain file")
        return member


def unpack(archive, root):
    """Accept a flat release, with the inventory before the payload."""
    require(wire.regular(archive).stat().st_size <= wire.MAX_BYTES, "archive too large")
    with (
        tempfile.TemporaryDirectory(dir=root, prefix=".unpack-") as work,
        tarfile.open(archive, "r|", tarinfo=ReleaseFile) as tar,
    ):
        folder = Path(work) / "bundle"
        folder.mkdir()
        expected = {"manifest.json": wire.MAX_JSON // 2}
        obj, files = None, {}
        for member in tar:
            name = member.name
            require(name in expected, "unsafe, duplicate or undeclared archive entry")
            limit = expected.pop(name)
            require(
                0 < member.size <= limit and (obj is None or member.size == limit), "invalid archive size"
            )
            digest = hashlib.sha256()
            with tar.extractfile(member) as source, (folder / name).open("xb") as target:
                while block := source.read(wire.BLOCK):
                    digest.update(block)
                    target.write(block)
                target.flush()
                os.fsync(target.fileno())
            if obj is not None:
                require(digest.hexdigest() == files[name]["sha256"], f"corrupt file: {name}")
            elif not expected:
                obj, package = wire.manifest(folder)
                files = {row["path"]: row for row in obj["files"]}
                expected = {name: row["size"] for name, row in files.items()}
        require(obj and not expected, "missing files")
        dest = root / package
        require(not dest.is_symlink(), "unsafe release directory")
        if dest.exists():
            wire.check_files(dest, files)
            require(wire.manifest(dest)[1] == package, "cached release changed")
        else:
            wire.sync_dir(folder)
            folder.rename(dest)
            wire.sync_dir(root)
        return obj, package


class Session:
    def __init__(self, reader, writer, hello):
        self.reader, self.writer, self.arch = reader, writer, hello["arch"]
        self.lock = asyncio.Lock()

    def connected(self):
        return not self.reader.at_eof() and not self.writer.is_closing()

    async def exchange(self, msg, folder=None):
        async with self.lock:
            try:
                await asyncio.wait_for(wire.send(self.writer, msg), 15)
                reply = await asyncio.wait_for(wire.receive(self.reader), 90)
                if folder and reply["status"] == "send":
                    for name in msg["files"]:
                        with wire.regular(folder / name).open("rb") as src:
                            while block := await asyncio.to_thread(src.read, wire.BLOCK):
                                self.writer.write(block)
                                await asyncio.wait_for(self.writer.drain(), 60)
                    reply = await asyncio.wait_for(wire.receive(self.reader), 120)
                return reply
            except BaseException:
                self.writer.close()
                raise


def check_database(db):
    (version,) = db.execute("PRAGMA user_version").fetchone()
    if version == 0 and not db.execute("SELECT 1 FROM sqlite_master").fetchone():
        db.executescript(
            "BEGIN; CREATE TABLE workflow(id INTEGER PRIMARY KEY, body BLOB NOT NULL);"
            "PRAGMA user_version=1; COMMIT;"
        )
    else:
        require(version == 1, "Unknown workflow schema. Scheduling paused.")
    return db.execute("SELECT body FROM workflow WHERE id=1").fetchone()


class Workflow:
    def __init__(self, root, master, view):
        self.root, self.master, self.view = root, master, view
        self.peers = {}
        self.bundles = root / "bundles"
        self.bundles.mkdir(mode=0o700, parents=True, exist_ok=True)
        require(not self.bundles.is_symlink(), "unsafe bundle directory")
        self.db = sqlite3.connect(root / "workflow.sqlite3")
        try:
            row = check_database(self.db)
            self.run = wire.decode(row[0]) if row else {"phase": "idle", "members": []}
        except Exception:
            self.db.close()
            raise
        self.busy = False
        self.header = None
        self.cleanup(startup=True)

    def cleanup(self, startup=False):
        try:
            if startup:
                for path in self.root.glob(".upgrade-upload-*"):
                    if path.is_file():
                        path.unlink()
                for path in self.bundles.glob(".unpack-*"):
                    if path.is_dir() and not path.is_symlink():
                        shutil.rmtree(path)
            phase = self.run["phase"]
            if phase == "paused":
                phase = self.run["resume"]
            if phase != "prepare":
                self.header = self.manifest = None
            wire.prune_packages(self.bundles, [self.run["package"]] if phase == "prepare" else ())
        except OSError:
            logging.exception("could not clean Dashboard staging files")

    def load_bundle(self, obj, package):
        self.manifest = obj
        header = {"command": "package", "package": package}
        path = self.bundles / package / "manifest.json"
        header["manifest.json"] = base64.b64encode(wire.regular(path).read_bytes()).decode()
        self.header = header

    def save(self, **changes):
        self.run.update(changes)
        try:
            with self.db:
                self.db.execute("INSERT OR REPLACE INTO workflow VALUES(1,?)", (wire.encode(self.run),))
        except sqlite3.Error:
            # Never dispatch from a transition that was not committed.
            self.busy = True
            raise

    def transition(self, phase):
        results = self.run.get("results", {}) if phase in ("confirm", *END) else {}
        self.save(phase=phase, deadline=time.time() + 1800, results=results, error="")
        if phase in ("confirm", "cancelled", "resolved"):
            self.cleanup()

    def status(self):
        r = self.run
        view = self.view()
        return {
            k: r[k]
            for k in (
                "run",
                "phase",
                "version",
                "targets",
                "error",
                "results",
                "failures",
                "missing_baseline",
                "resume",
            )
            if k in r
        } | {
            "members": r["members"],
            "removable": self.removable(view),
            "online": sorted(n for n, p in self.peers.items() if p.connected()),
            "master": self.master,
            "admin": view["admin"],
            "busy": self.busy,
            "control_ready": view["published"] and view["master"] == self.master,
        }

    def removable(self, v):
        if self.run["phase"] not in ("idle", *END) or not v["ready"] or v["master"] != self.master:
            return []
        return sorted(set(self.run["members"]) - set(v["members"]) - self.peers.keys() - {self.master})

    def healthy(self, v, targets):
        return (
            v["master"] == self.master
            and v["ready"]
            and set(v["members"]) == set(targets)
            and v["published"]
            and set(targets) == set(self.peers)
            and all(peer.connected() for peer in self.peers.values())
        )

    def registered(self, v):
        # Preserve the original attachment of each Agent, including local Slave Nodes.
        return all(
            info["agent"] in v["agents"].get(info["entry"], ()) for info in self.run["prepared"].values()
        )

    def preflight(self, v):
        require(self.healthy(v, self.run["targets"]), "membership or deployment connection changed")
        require(v["revocations"] == self.run["revocations"], "revocation policy changed")
        require(self.registered(v), "Agent or service registration changed")

    async def action(self, action, operator, run="", archive=None, acknowledge=False, node=None):
        r = self.run
        view = self.view()
        require(not self.busy and view["admin"], "live administrator required")
        if action == "remove":
            require(node in self.removable(view), "member is not eligible for removal")
            self.save(
                members=[n for n in r["members"] if n != node],
                removal=dict(node=node, operator=operator, at=time.time()),
            )
            return
        if action == "prepare":
            require(r["phase"] in ("idle", *END), "another run is active")
            members = sorted(set(r["members"]) | set(view["members"]))
            require(self.master in members and self.healthy(view, members), "check members and deploy.master")
            self.busy = True
            try:
                obj, package = await asyncio.to_thread(unpack, archive, self.bundles)
                view = self.view()
                require(view["admin"] and self.healthy(view, members), "control state changed")
                self.load_bundle(obj, package)
                for arch, role in {(self.peers[n].arch, self.role(n)) for n in members}:
                    wire.selected(obj, arch, role)
                self.run = dict(
                    run=secrets.token_hex(16),
                    package=package,
                    version=obj["version"],
                    members=members,
                    targets=members,
                    revocations=view["revocations"],
                    created_by=operator,
                    created=time.time(),
                    expires=time.time() + 86400,
                    prepared={},
                    delivered=[],
                )
                self.transition("prepare")
            except Exception:
                self.cleanup()
                raise
            finally:
                self.busy = False
            return
        require(run and run == r.get("run"), "stale request")
        phase = r["phase"]
        if action == "confirm":
            require(phase == "confirm" and time.time() < r["expires"], "not awaiting confirmation")
            require(not r["missing_baseline"] or acknowledge, "acknowledge missing rollback baseline")
            self.preflight(view)
            r["approval"] = {
                "operator": operator,
                "at": time.time(),
                "run": run,
                "package": r["package"],
                "targets": r["targets"],
            }
            # No recheck or Arm tasks exist yet. Never change this deadline on resume.
            r["expires"] = time.time() + 86400
            self.transition("recheck")
        elif action == "cancel":
            require(
                phase == "confirm" or (phase == "paused" and r["resume"] in ("prepare", "recheck", "arm")),
                "cannot cancel after switching",
            )
            self.transition("cancel")
        elif action == "rollback":
            require(
                phase == "paused" and r.get("go") and r["resume"] in ("go", "verify"),
                "rollback unavailable",
            )
            r["rollback_by"] = operator
            self.transition("rollback")
        elif action == "resolve":
            require(phase == "paused" and r["resume"] != "resolve", "not awaiting recovery")
            require(self.healthy(view, r["targets"]), "restore all target connections first")
            r["recovery"] = dict(operator=operator, at=time.time(), phase=r["resume"], error=r["error"])
            self.transition("resolve")
        elif action == "resume":
            require(phase == "paused", "not paused")
            self.save(phase=r["resume"], deadline=time.time() + 1800, error="")
        else:
            raise ValueError("unknown operation")

    def role(self, node):
        return "master" if node == self.master else "slave"

    async def command(self, node, phase):
        r = self.run
        peer = self.peers.get(node)
        if not peer:
            return

        async def exchange(msg, *args):
            reply = await peer.exchange(msg, *args)
            if self.peers.get(node) is not peer:
                raise ConnectionError("session replaced")
            return reply

        if phase == "prepare" and node not in r["delivered"]:
            files = sorted(wire.selected(self.manifest, peer.arch, self.role(node)))
            reply = await exchange(dict(self.header, files=files), self.bundles / r["package"])
            require(reply["status"] == "ready", reply.get("error", "package rejected"))
            r["delivered"].append(node)
            self.save()
        op = phase if phase in ("arm", "go", "resolve") else "execute"
        step = "upgrade" if phase in ("arm", "go") else phase
        msg = dict(
            node=node,
            run=r["run"],
            task=r["run"] + "-" + step,
            package=r["package"],
            step=step,
            master=self.master,
            expires=r["expires"],
            command=op,
        )
        previous = r["results"].get(node)
        if previous in ("running", "unconfirmed") or (
            phase in DISCONNECT and previous in ("failed", "interrupted")
        ):
            msg["command"] = "status"
        elif phase in DISCONNECT:
            # An upgrade or rollback can close its own connection before the receipt arrives.
            # Save intent first so a restarted Dashboard asks the same task for its state.
            r["results"][node] = "unconfirmed"
            self.save()
        reply = await exchange(msg)

        def check_receipt(receipt):
            require(
                all(receipt.get(k) == msg[k] for k in ("task", "package", "node")),
                receipt.get("error", "incorrect task receipt"),
            )

        check_receipt(reply)
        if phase == "go" and previous == "unconfirmed" and reply["status"] == "armed":
            reply = await exchange(dict(msg, command="go"))
            check_receipt(reply)
        elif phase == "rollback" and previous == "unconfirmed" and reply["status"] == "missing":
            reply = await exchange(dict(msg, command="execute"))
            check_receipt(reply)
        elif phase == "commit" and msg["command"] == "status" and reply["status"] == "interrupted":
            reply = await exchange(dict(msg, command="execute"))
            check_receipt(reply)
        status = reply["status"]
        if status in ("failed", "interrupted"):
            r.setdefault("failures", {})[node] = dict(
                step=step, error=reply.get("error", status), recovery=reply.get("recovery", {})
            )
            r["results"][node] = status
            self.save()
        require(
            status == "armed" if phase == "arm" else status in ("running", "succeeded"),
            reply.get("error", status),
        )
        if phase == "prepare" and status == "succeeded":
            report = reply["result"]
            r["prepared"][node] = {k: report[k] for k in ("agent", "baseline")}
        if phase == "verify" and status == "succeeded" and node != self.master:
            # Exercise the TLS service across both Agents, not just the control plane.
            require((await exchange({"command": "ping"}))["status"] == "pong", "deployment probe failed")
        if previous != status:
            r["results"][node] = status
            self.save()

    async def tick(self):
        r = self.run
        phase = r["phase"]
        if self.busy:
            return
        if phase in ("idle", *END):
            v = self.view()
            if v["ready"] and v["master"] == self.master:
                known = sorted(set(r["members"]) | set(v["members"]))
                if known != r["members"]:
                    self.save(members=known)
            return
        if phase in ("paused", "confirm"):
            return
        require(time.time() < r["deadline"], "step timed out, reconcile before resuming")
        if phase == "resolve":
            require(r.get("recovery"), "missing recovery authorization")
            if not self.healthy(self.view(), r["targets"]):
                return
        elif phase not in ("prepare", "cancel"):
            auth = r["approval"]
            require(all(auth[k] == r[k] for k in ("run", "targets", "package")), "invalid saved approval")
        targets = r["delivered"] if phase in ("cancel", "resolve") else r["targets"]
        if phase == "prepare" and self.header is None and len(r["delivered"]) < len(targets):
            obj, digest = await asyncio.to_thread(wire.manifest, self.bundles / r["package"])
            require(digest == r["package"], "changed package")
            self.load_bundle(obj, digest)
        if phase == "arm" and not self.healthy(self.view(), targets):
            return
        if phase == "go":
            require(r.get("go") and r["armed"] == targets, "no committed Go")
            if not r["results"]:
                require(time.time() < r["expires"], "upgrade authorization expired")
                v = self.view()
                if not self.healthy(v, targets):
                    return
                self.preflight(v)
        if phase == "verify":
            v = self.view()
            if not self.healthy(v, targets) or not self.registered(v):
                return
        done = "armed" if phase == "arm" else "succeeded"
        pending = [n for n in targets if r["results"].get(n) != done]
        if phase in DISCONNECT and any(n != self.master and n not in r["results"] for n in pending):
            # Fan out to Slaves first. Do not wait for a new Slave to join the old Master.
            pending = [n for n in pending if n != self.master]
        replies = await asyncio.gather(*(self.command(n, phase) for n in pending), return_exceptions=True)
        for node, reply in zip(pending, replies):
            if isinstance(reply, (ConnectionError, asyncio.IncompleteReadError, asyncio.TimeoutError)):
                continue
            if isinstance(reply, BaseException):
                raise ValueError(f"{node}: {reply}") from reply
        if any(r["results"].get(n) != done for n in targets):
            return
        if phase == "prepare":
            agents = self.view()["agents"]
            require(
                len({info["agent"] for info in r["prepared"].values()}) == len(targets), "duplicate Agent"
            )
            for info in r["prepared"].values():
                entries = [n for n in targets if info["agent"] in agents.get(n, ())]
                require(len(entries) == 1, "missing or ambiguous Agent registration")
                info["entry"] = entries[0]
            r["missing_baseline"] = [n for n in targets if not r["prepared"][n]["baseline"]]
        if phase in ("prepare", "recheck", "arm", "verify"):
            self.preflight(self.view())
        if phase == "arm":
            require(time.time() < r["expires"], "upgrade authorization expired")
            r.update(armed=sorted(r["results"]), go=time.time())
        self.transition(
            {
                "prepare": "confirm",
                "recheck": "arm",
                "arm": "go",
                "go": "verify",
                "verify": "commit",
                "commit": "completed",
                "cancel": "cancelled",
                "rollback": "rolled_back",
                "resolve": "resolved",
            }[phase]
        )

    async def drive(self):
        while True:
            try:
                await self.tick()
            except Exception as exc:
                logging.exception("upgrade paused")
                self.save(resume=self.run["phase"], phase="paused", error=str(exc)[:400])
            await asyncio.sleep(1)


class Manager:
    def __init__(self, settings, ca, root, view, uid=0):
        self.settings, self.ca, self.root, self.view = settings, ca, root, view
        self.master = settings["master"]
        self.uid = uid
        self.path = Path(settings.get("socket", wire.SOCKET))
        self.port = settings.get("port", 19090)
        self.thread = threading.Thread(target=self.run, name="deployment", daemon=True)
        self.ready = threading.Event()
        self.error = ""
        self.upload_error = ""

    def start(self):
        self.thread.start()
        self.ready.wait(10)
        return self

    def run(self):
        try:
            asyncio.run(self.serve())
        except Exception as exc:
            logging.exception("deployment scheduling disabled")
            self.error = str(exc)
            self.ready.set()

    async def serve(self):
        self.loop = asyncio.get_running_loop()
        self.finish = asyncio.Event()
        self.workflow = Workflow(self.root, self.master, self.view)
        try:
            if self.path.is_socket():
                self.path.unlink()
            local = await asyncio.start_unix_server(lambda r, w: self.client(r, w, True), str(self.path))
            os.chmod(self.path, 0o600)
            async with local, await asyncio.start_server(self.client, "127.0.0.1", self.port) as remote:
                self.port = remote.sockets[0].getsockname()[1]
                self.ready.set()
                drive = asyncio.create_task(self.workflow.drive())
                drive.add_done_callback(lambda t: self.finish.set())
                await self.finish.wait()
                drive.cancel()
                await asyncio.gather(drive, return_exceptions=True)
                if not drive.cancelled():
                    drive.result()
        finally:
            self.workflow.db.close()
            if self.path.is_socket():
                self.path.unlink()

    async def client(self, reader, writer, local=False):
        peers = self.workflow.peers
        peer = None
        try:
            hello = await asyncio.wait_for(
                wire.challenge(reader, writer, self.ca, self.master, local, self.uid), 15
            )
            node = hello["node_id"]
            current = self.workflow.run
            if current["phase"] not in ("idle", *END):
                require(node in current["targets"], "not a member of this deployment")
            previous = peers.get(node)
            peer = Session(reader, writer, hello)
            peers[node] = peer
            if previous:
                logging.info("Replacing authenticated Deploy session for %s", node)
                previous.writer.close()
            while peer.connected():
                if not peer.lock.locked():
                    reply = await asyncio.wait_for(peer.exchange({"command": "ping"}), 20)
                    require(reply.get("status") == "pong", "bad heartbeat")
                await asyncio.sleep(15)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except Exception as exc:
            logging.warning("Deploy connection rejected: %s", exc)
        finally:
            if peer and peers.get(node) is peer:
                del peers[node]
            writer.close()

    def close(self):
        if self.thread.is_alive():
            self.loop.call_soon_threadsafe(self.finish.set)
            self.thread.join(10)

    def status(self):
        if self.error or not self.ready.is_set():
            return {"phase": "disabled", "error": self.error or "Starting", "online": []}

        async def snapshot():
            return wire.decode(wire.encode(self.workflow.status() | {"upload_error": self.upload_error}))

        return asyncio.run_coroutine_threadsafe(snapshot(), self.loop).result(3)

    def submit(self, action, operator, run, archive, acknowledge, node=None):
        async def dispatch():
            try:
                if archive:
                    self.upload_error = ""
                await self.workflow.action(action, operator, run, archive, acknowledge, node)
                self.upload_error = ""
            except Exception as exc:
                if archive:
                    self.upload_error = str(exc)[:300]
                raise
            finally:
                if archive:
                    archive.unlink(missing_ok=True)

        return asyncio.run_coroutine_threadsafe(dispatch(), self.loop)


def load_settings(path):
    config = wire.decode(path.read_bytes())
    require(wire.ID.fullmatch(config["master"]), "invalid Master ID")
    port = config.get("port", 19090)
    require(type(port) is int and 1 <= port <= 65535, "invalid deployment port")
    sock = config.get("socket", wire.SOCKET)
    require(isinstance(sock, str) and Path(sock).is_absolute() and "\0" not in sock, "invalid socket path")
    require(
        isinstance(config["operators"], dict)
        and config["operators"]
        and all(
            wire.ID.fullmatch(name) and wire.HASH.fullmatch(value)
            for name, value in config["operators"].items()
        ),
        "configure operator token hashes",
    )
    return config
