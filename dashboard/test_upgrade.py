"""No service manager or host install. Exercise protocol, state, privilege and release boundaries."""

import asyncio
import base64
import hashlib
import io
import os
from pathlib import Path
import sqlite3
import sys
import tarfile
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

import dashboard
import deploy_shared as wire
import upgrade

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "deploy"))
sys.path.insert(0, str(ROOT / "scripts"))
import build_upgrade
import deploy
import release
import deploy_host as host


def keypair(folder, name):
    key = folder / (name + ".key")
    wire.openssl("genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-out", key)
    return key


def make_ca(folder):
    ca = folder / "ca.pem"
    wire.openssl(
        "req",
        "-new",
        "-x509",
        "-key",
        keypair(folder, "ca"),
        "-days",
        "5",
        "-subj",
        "/CN=Test",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-out",
        ca,
    )
    return ca


def issue(folder, name, purpose="clientAuth,serverAuth", days=3):
    key = keypair(folder, name)
    csr = wire.openssl("req", "-new", "-key", key, "-subj", "/CN=" + name)
    ext = folder / "extensions"
    ext.write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=" + purpose + "\n")
    pem = wire.openssl(
        "x509",
        "-req",
        "-CA",
        folder / "ca.pem",
        "-CAkey",
        folder / "ca.key",
        "-set_serial",
        str(time.time_ns()),
        "-days",
        str(days),
        "-extfile",
        ext,
        data=csr,
    )
    (folder / (name + ".pem")).write_bytes(pem)
    return pem, key


def bundle(folder, script=b"pass", missing=None):
    workflow = []
    for op, target in wire.STEPS.items():
        item = {"id": op}
        if target:
            item.update(target=target, script="job.py")
        if op == "upgrade":
            item["mode"] = "disconnect"
        workflow.append(item)
    payload = {"job.py": script}
    rows = [{"path": "job.py"}]
    for c, a in (
        ("node", "arm64"),
        ("agent", "arm64"),
        ("dashboard", "all"),
        ("node", "amd64"),
        ("agent", "amd64"),
    ):
        name = c + "-" + a + ".deb"
        if name != missing:
            rows.append(dict(component=c, arch=a, path=name))
            payload[name] = name.encode()
    for row in rows:
        data = payload[row["path"]]
        row.update(size=len(data), sha256=hashlib.sha256(data).hexdigest())
    data = wire.encode(
        dict(
            workflow=workflow,
            rollback="job.py",
            schema_version=1,
            protocol_version=1,
            version="2-3",
            from_versions=["1.1.0-1"],
            files=rows,
        )
    )
    return {"manifest.json": data} | payload


def archive(folder, entries):
    path = folder / "release.tar"
    with tarfile.open(path, "w") as tar:
        for name, data in entries.items():
            item = tarfile.TarInfo(name)
            if data is None:
                item.type = tarfile.SYMTYPE
                item.linkname = "/dev/null"
                tar.addfile(item)
            else:
                item.size = len(data)
                tar.addfile(item, io.BytesIO(data))
    return path


def view():
    return dict(
        master="master",
        members=["master", "slave"],
        ready=True,
        published=True,
        services={"deploy.master": "tls"},
        revocations={"master": 1, "slave": 1},
        agents={"master": ["local"], "slave": ["remote"]},
        admin=True,
    )


class Files(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)

    def test_release_version_needs_no_hardcoded_window(self):
        for version in ("1.1.0-1", "1.1.1-10", "2.0.0-1"):
            build_upgrade.check_version(version)
        for version in ("1.1.1-", "invalid-1", "1.1.1", "1.1.1-1/2"):
            with self.assertRaises(ValueError):
                build_upgrade.check_version(version)

    def test_only_upgrade_to_a_higher_deb_version(self):
        manifest = dict(version="1.1.1-10", from_versions=["older"])
        for source in ("1.0.8-42", "1.1.0-99", "1.1.1-9"):
            release.check_upgrade_version(source, manifest)
        for source in ("1.1.1-10", "1.1.1-11", "1.1.2-1"):
            with self.assertRaisesRegex(ValueError, "higher version"):
                release.check_upgrade_version(source, manifest)
        manifest["from_versions"] = ["1.1.1-9"]
        release.check_upgrade_version("1.1.1-9", manifest)
        with self.assertRaisesRegex(ValueError, "unsupported source"):
            release.check_upgrade_version("1.1.1-8", manifest)

    def test_challenge_identity_and_replay(self):
        ca = make_ca(self.dir)
        pem, key = issue(self.dir, "slave")
        nonce = os.urandom(32)
        proof = dict(chain=pem.decode(), signature=wire.prove(key, nonce, "slave"))
        wire.authenticate(ca, "slave", nonce, proof)
        with self.assertRaises(ValueError):
            wire.authenticate(ca, "slave", os.urandom(32), proof)
        with self.assertRaisesRegex(ValueError, "CN"):
            wire.authenticate(ca, "other", nonce, proof)
        with self.assertRaises(ValueError):
            wire.certificate(ROOT / "test/data/tls_channel_test_ca.pem", pem, "slave")
        with self.assertRaises(ValueError):
            wire.certificate(ca, issue(self.dir, "wrong", "serverAuth")[0], "wrong")
        with self.assertRaises(ValueError):
            wire.certificate(ca, issue(self.dir, "expired", days=-1)[0], "expired")

    def test_relative_paths_and_cn(self):
        make_ca(self.dir)
        issue(self.dir, "local")
        valid = dict(
            cluster=dict(node_id="local", role="master"),
            certificate=dict(certificate_chain="local.pem", private_key="local.key", server_ca_file="ca.pem"),
        )
        cfg = self.dir / "node.json"
        cfg.write_bytes(wire.encode(valid))
        self.assertEqual(wire.node_identity(cfg)[:2], ("local", "master"))
        valid["cluster"]["node_id"] = "bad"
        cfg.write_bytes(wire.encode(valid))
        with self.assertRaisesRegex(ValueError, "CN"):
            wire.node_identity(cfg)

    def test_selective_and_independent_check(self):
        entries = bundle(self.dir)
        obj, pid = upgrade.unpack(archive(self.dir, entries), self.dir)
        selected = wire.selected(obj, "arm64", "slave")
        self.assertEqual(set(selected), {"node-arm64.deb", "agent-arm64.deb", "job.py"})
        store = deploy.Store(self.dir / "local", "slave", "arm64", "slave", self.dir / "config")
        target = store.packages / pid
        target.mkdir()
        for name in set(selected) | {"manifest.json"}:
            (target / name).write_bytes(entries[name])
        store.verify(target, pid)
        with patch.object(wire, "digest", wraps=wire.digest) as hashed:
            store.verify(target, pid, step="verify")
            hashed.assert_called_once_with(target / "job.py")
        (target / "job.py").write_bytes(b"evil")
        with self.assertRaises(ValueError):
            store.verify(target, pid, step="verify")
        with self.assertRaises(ValueError):
            store.verify(target, pid)
        (target / "job.py").unlink()
        with self.assertRaises(ValueError):
            store.verify(target, pid)
        (target / "job.py").symlink_to(self.dir / pid / "job.py")
        with self.assertRaises(ValueError):
            store.verify(target, pid)
        (target / "job.py").unlink()
        (target / "job.py").write_bytes(entries["job.py"])
        (target / "agent-arm64.deb").unlink()
        store.verify(target, pid, step="rollback")
        with self.assertRaises(ValueError):
            store.verify(target, pid)
        (target / "job.py").write_bytes(b"evil")
        with self.assertRaises(ValueError):
            store.verify(target, pid, step="rollback")
        (target / "manifest.json").write_bytes(entries["manifest.json"] + b" ")
        with self.assertRaisesRegex(ValueError, "package mismatch"):
            store.verify(target, pid, step="rollback")

    def test_upgrade_settings_are_validated_without_starting_manager(self):
        cfg = self.dir / "upgrade.json"
        valid = dict(master="master", operators={"ops": "0" * 64})
        cfg.write_bytes(wire.encode(valid))
        self.assertEqual(upgrade.load_settings(cfg), valid)
        for change in (
            dict(master=""),
            dict(operators={}),
            dict(port=True),
            dict(port=65536),
            dict(socket="relative"),
            dict(operators={"ops": "bad"}),
        ):
            cfg.write_bytes(wire.encode(valid | change))
            with self.assertRaises(ValueError):
                upgrade.load_settings(cfg)

    def test_missing_component(self):
        entries = bundle(self.dir, missing="node-arm64.deb")
        obj, _ = upgrade.unpack(archive(self.dir, entries), self.dir)
        with self.assertRaises(ValueError):
            wire.selected(obj, "arm64", "slave")

    def test_archive_rejection(self):
        entries = bundle(self.dir)
        for changes in (
            {"../escape": b"x"},
            {"/etc/hosts": b"x"},
            {"job.py": None},
            {"manifest.json": b"{}"},
            {"job.py": b"evil"},
            {"other": b"extra"},
        ):
            with self.subTest(name=next(iter(changes))), self.assertRaises(ValueError):
                upgrade.unpack(archive(self.dir, entries | changes), self.dir)
        del entries["job.py"]
        with self.assertRaises(ValueError):
            upgrade.unpack(archive(self.dir, entries), self.dir)

    def test_atomic_order(self):
        events = []
        replace = os.replace
        with (
            patch("os.fsync", side_effect=lambda fd: events.append("sync")),
            patch("os.replace", side_effect=lambda a, b: (events.append("replace"), replace(a, b))),
        ):
            wire.atomic(self.dir / "state.json", b"ok")
        self.assertEqual(events, ["sync", "replace", "sync"])

    def test_rollback_invalidates_armed_go(self):
        store = deploy.Store(self.dir, "slave", "arm64", "slave", None)
        store.launch = Mock()
        store.verify = Mock()

        def submit(step, command="execute"):
            return store.request(
                dict(
                    command=command,
                    node="slave",
                    master="master",
                    run="r",
                    step=step,
                    task="r-" + step,
                    package="a" * 64,
                    expires=9999999999,
                )
            )

        for step in ("prepare", "recheck"):
            store.save(dict(submit(step), status="succeeded"))
        submit("upgrade", "arm")
        store.save(dict(submit("rollback"), status="succeeded"))
        with self.assertRaisesRegex(ValueError, "rollback"):
            submit("upgrade", "go")
        self.assertEqual(store.launch.call_count, 3)

    def test_cleanup_retains_baselines_and_pending_receipts(self):
        store = deploy.Store(self.dir, "slave", "arm64", "slave", None)
        packages = [letter * 64 for letter in "abcd"]
        for package in packages:
            (store.packages / package).mkdir()
        wire.atomic(self.dir / "releases.json", wire.encode(dict(current=packages[1], previous=packages[0])))
        active = self.dir / "runs" / "active"
        active.mkdir()
        (active / "stage").mkdir()
        for name in ("node.old", "node.new", "node.check.json", "preflight.json", "phase.json"):
            (active / name).write_bytes(b"fixture")
        for i, run in enumerate(("expired", "retry", "pending", "last", "active")):
            step = "prepare" if run == "pending" else "commit"
            task = run + "-" + step
            store.save(
                dict(run=run, task=task, status="succeeded", expires=9999999999 if run == "retry" else 1)
            )
            os.utime(store.tasks / task / "state.json", (i + 1, i + 1))
        commit = dict(run="active", step="commit", package=packages[2])
        store.execute(commit)
        store.cleanup(commit)
        self.assertEqual({p.name for p in active.iterdir()}, {"node.old", "preflight.json"})
        self.assertEqual({p.name for p in store.packages.iterdir()}, set(packages[1:3]))
        self.assertFalse(store.read("expired-commit"))
        for task in ("retry-commit", "pending-prepare", "last-commit", "active-commit"):
            self.assertTrue(store.read(task))
        for step in ("cancel", "rollback"):
            work = self.dir / "runs" / step
            work.mkdir()
            (work / "node.new").write_bytes(b"temporary")
            (store.packages / packages[3]).mkdir()
            store.cleanup(dict(step=step, run=step))
            self.assertFalse(work.exists())
            self.assertTrue((active / "node.old").exists())
            self.assertEqual({p.name for p in store.packages.iterdir()}, set(packages[1:3]))

    def test_dashboard_cleanup_preserves_pending_bundle(self):
        w = upgrade.Workflow(self.dir, "master", view)
        package = "a" * 64
        bundle_dir = w.bundles / package
        bundle_dir.mkdir()
        (w.bundles / ".unpack-interrupted").mkdir()
        (self.dir / ".upgrade-upload-interrupted").touch()
        (self.dir / "unrelated").touch()
        w.save(phase="paused", resume="prepare", package=package)
        w.db.close()
        w = upgrade.Workflow(self.dir, "master", view)
        self.addCleanup(w.db.close)
        self.assertEqual(list(w.bundles.iterdir()), [bundle_dir])
        self.assertFalse((self.dir / ".upgrade-upload-interrupted").exists())
        self.assertTrue((self.dir / "unrelated").exists())
        w.transition("confirm")
        self.assertFalse(bundle_dir.exists())

    def test_rollback_only_restores_config(self):
        cfg = self.dir / "node.json"
        cfg.write_bytes(b"new")
        policy = self.dir / "revoked.json"
        policy.write_bytes(b'{"version":9}')
        old = self.dir / "node.old"
        old.write_bytes(b'{"certificate":{"revoked_file":"revoked.json"}}')
        candidate = self.dir / "node.new"
        candidate.write_bytes(old.read_bytes())
        job = release.Release.__new__(release.Release)
        job.work = self.dir
        job.obj = {"version": "1.1.1-3"}
        job.ctx, job.opts = {"config": self.dir / "deploy.json"}, {}
        job.metadata = self.dir / "preflight.json"
        job.metadata.write_bytes(
            wire.encode(
                dict(
                    hashes={str(cfg): wire.digest(old)},
                    candidates={"node": wire.digest(candidate)},
                    versions={"node": "1.1.0-1"},
                    configs={"node": dict(uid=os.getuid(), gid=os.getgid(), mode=0o640)},
                )
            )
        )
        with (
            patch.object(release, "prop", return_value="inactive"),
            patch.object(release, "run") as run,
            patch.object(host, "run") as check,
        ):
            job.install("node", "old.deb", restoring=True)
            self.assertIn("--force-confold", run.call_args_list[0].args)
            check.assert_called_with("relayweave-node", "--check-cluster-config", cfg)
        self.assertEqual(cfg.read_bytes(), old.read_bytes())
        self.assertEqual(cfg.stat().st_mode & 0o777, 0o640)
        self.assertEqual(policy.read_bytes(), b'{"version":9}')
        # A conffile already preserved by dpkg should keep its inode and metadata.
        inode = cfg.stat().st_ino
        with (
            patch.object(release, "prop", return_value="inactive"),
            patch.object(release, "run"),
            patch.object(host, "run"),
        ):
            job.install("node", "new.deb")
        self.assertEqual(cfg.stat().st_ino, inode)
        candidate.write_bytes(b"changed after confirmation")
        with (
            patch.object(release, "prop", return_value="inactive"),
            patch.object(release, "run") as run,
            patch.object(host, "run") as check,
        ):
            with self.assertRaisesRegex(ValueError, "node.new"):
                job.install("node", "new.deb")
            run.assert_not_called()
        self.assertEqual(cfg.read_bytes(), old.read_bytes())
        with patch.object(host, "SYSTEM", self.dir), patch.object(host, "run"):
            release.protect("node", self.dir, True)
            self.assertIn(
                "ConditionPathExists=!",
                (self.dir / "relayweave-node.service.d/90-deployment.conf").read_text(),
            )
            self.assertTrue((self.dir / "hold-node").exists())
            release.protect("node", self.dir, False)
            self.assertFalse((self.dir / "hold-node").exists())
            self.assertFalse((self.dir / "relayweave-node.service.d").exists())
            directory = self.dir / "relayweave-node.service.d"
            directory.mkdir()
            custom = directory / "90-deployment.conf"
            custom.write_text("operator override")
            with self.assertRaisesRegex(ValueError, "existing systemd override"):
                release.protect("node", self.dir, True)
            self.assertEqual(custom.read_text(), "operator override")

    @patch("deploy.subprocess.run", return_value=Mock(returncode=0))
    def test_local_sequence_and_restart(self, systemctl):
        store = deploy.Store(self.dir, "slave", "arm64", "slave", None)
        store.launch = Mock()
        store.verify = Mock()

        def submit(step, cmd="execute", **kw):
            req = dict(
                command=cmd,
                node="slave",
                master="master",
                run="r",
                step=step,
                task="r-" + step,
                package="a" * 64,
                expires=9999999999,
            )
            return store.request(req | kw)

        for step in ("prepare", "recheck"):
            st = submit(step)
            self.assertEqual(submit(step), st)
            store.save(dict(st, status="succeeded"))
        with self.assertRaises(ValueError):
            submit("upgrade", "go")
        with self.assertRaises(ValueError):
            submit("upgrade")
        with patch.object(wire, "atomic", wraps=wire.atomic) as write:
            self.assertEqual(submit("upgrade", "arm")["status"], "armed")
            self.assertEqual(submit("upgrade", "arm")["status"], "armed")
            write.assert_called_once()
        store.verify.assert_called_once()
        self.assertEqual(store.launch.call_count, 2)
        store = deploy.Store(self.dir, "slave", "arm64", "slave", None)
        store.launch = Mock()
        store.recover()
        self.assertEqual(submit("upgrade", "status")["status"], "armed")
        with self.assertRaises(ValueError):
            submit("upgrade", "go", package="b" * 64)
        for _ in range(2):
            submit("upgrade", "go")
        store.launch.assert_called_once()
        systemctl.return_value.returncode = 3
        store.recover()
        self.assertEqual(submit("upgrade", "go")["status"], "interrupted")

    @patch("release.time.sleep")
    def test_self_contained_upgrade_and_failure_rollback(self, sleep):
        events = []
        for master in (False, True):
            job = release.Release.__new__(release.Release)
            job.ctx, job.master, job.work = {"step": "upgrade"}, master, self.dir
            components = ["node", "agent"] + (["dashboard"] if master else [])
            events.clear()
            job.debs = {c: c + ".deb" for c in components}
            job.stop = lambda c: events.append(("stop", c))
            job.install = lambda c, path: events.append(("install", path))
            job.start = lambda c: events.append(("start", c))
            job.check = lambda c: events.append(("check", c))
            job.rollback = Mock()
            job.execute()
            self.assertEqual(
                events,
                [("stop", c) for c in reversed(components)]
                + [("install", c + ".deb") for c in components]
                + [("start", c) for c in components]
                + [("check", c) for c in components],
            )
            job.rollback.assert_not_called()
            self.assertEqual(release.state(self.dir / "phase.json")["action"], "upgraded")
            for operation in ("install", "check"):
                with patch.object(job, operation, side_effect=ValueError("local failure")):
                    with self.assertRaisesRegex(ValueError, "local failure"):
                        job.execute()
                    job.rollback.assert_called_once()
                    job.rollback.reset_mock()

    def test_unknown_db_never_reset(self):
        db = sqlite3.connect(self.dir / "workflow.sqlite3")
        db.execute("PRAGMA user_version=77")
        with self.assertRaises(ValueError):
            upgrade.check_database(db)
        self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (77,))
        db.close()

    def test_history_check_uses_copy(self):
        src = self.dir / "history.sqlite3"
        db = sqlite3.connect(src)
        db.execute("PRAGMA user_version=77")
        db.close()
        old = wire.digest(src)
        with patch.object(release, "DB", self.dir), patch.object(release, "run") as cmd:
            release.snapshot_check(self.dir, self.dir, "history")
            self.assertIn("HistoryStore", cmd.call_args.args[4])
        self.assertEqual(wire.digest(src), old)

    def test_status_admin_and_csrf(self):
        token = "k" * 40
        manager = Mock(error="", settings={"operators": {"op": hashlib.sha256(token.encode()).hexdigest()}})
        manager.view.return_value = view()
        client = dashboard.app.test_client()
        headers = {
            "Origin": "http://localhost",
            "Authorization": "Bearer " + token,
            "X-Upgrade-Operator": "op",
        }
        with patch.object(dashboard, "_upgrade", manager):
            self.assertIn(b"Prepare upgrade", client.get("/").data)
            for updates in (
                {"Origin": "http://other"},
                {"Authorization": "Bearer bad"},
                {"X-Upgrade-Operator": "x"},
            ):
                self.assertEqual(
                    client.post(
                        "/api/upgrade?action=confirm", headers=headers | updates, json={}
                    ).status_code,
                    403,
                )
            manager.view.return_value["admin"] = False
            self.assertEqual(
                client.post("/api/upgrade?action=confirm", headers=headers, json={}).status_code, 403
            )
            manager.submit.assert_not_called()
            manager.view.return_value["admin"] = True
            self.assertEqual(
                client.post("/api/upgrade?action=confirm", headers=headers, json={}).status_code, 202
            )


class Schedule(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.live = view()
        self.w = upgrade.Workflow(self.root, "master", lambda: self.live)
        self.addCleanup(lambda: self.w.db.close())
        self.w.run = dict(
            run="r",
            members=["master", "slave"],
            targets=["master", "slave"],
            delivered=["master", "slave"],
            revocations=view()["revocations"],
            prepared={
                "master": {"agent": "local", "entry": "master"},
                "slave": {"agent": "remote", "entry": "slave"},
            },
            package="a" * 64,
            missing_baseline=["slave"],
            expires=time.time() + 999,
        )
        self.w.transition("confirm")

    async def test_running_job_is_queried_without_another_write(self):
        w = self.w
        w.run["approval"] = {k: w.run[k] for k in ("package", "targets", "run")}
        w.transition("recheck")
        peer = Mock()
        peer.exchange = AsyncMock(side_effect=lambda msg: msg | {"status": "running"})
        w.peers["master"] = peer
        await w.tick()
        writes = w.db.total_changes
        await w.tick()
        self.assertEqual(
            [call.args[0]["command"] for call in peer.exchange.call_args_list], ["execute", "status"]
        )
        self.assertEqual(w.db.total_changes, writes)

    async def test_one_inventory_for_all_hosts_and_one_on_recovery(self):
        w = self.w
        entries = bundle(self.root)
        w.transition("completed")

        async def reply(msg, folder=None):
            return {"status": "ready"} if folder else msg | {"status": "running"}

        w.peers = {n: Mock(arch="arm64", exchange=AsyncMock(side_effect=reply)) for n in self.live["members"]}
        with patch.object(wire, "manifest", wraps=wire.manifest) as manifest:
            await w.action("prepare", "op", archive=archive(self.root, entries))
            await w.tick()
            self.assertEqual(manifest.call_count, 1)
            for n, peer in w.peers.items():
                files = peer.exchange.call_args_list[0].args[0]["files"]
                self.assertEqual("dashboard-all.deb" in files, n == "master")
            w.save(delivered=[], results={})
            w.db.close()
            self.w = upgrade.Workflow(self.root, "master", view)
            self.w.peers = w.peers
            await self.w.tick()
            self.assertEqual(manifest.call_count, 2)

    async def test_streamed_file_must_match_before_publication(self):
        entries = bundle(self.root)
        store = deploy.Store(self.root / "local", "slave", "arm64", "slave", None)
        files = sorted(wire.selected(wire.decode(entries["manifest.json"]), "arm64", "slave"))
        package = hashlib.sha256(entries["manifest.json"]).hexdigest()
        msg = {"manifest.json": base64.b64encode(entries["manifest.json"]).decode()}
        msg.update(package=package, files=files)
        payload = b"".join(entries[k] for k in files)
        writer = Mock(drain=AsyncMock())
        reader = asyncio.StreamReader()
        reader.feed_data(payload[:-1] + bytes([payload[-1] ^ 1]))
        with self.assertRaisesRegex(ValueError, "corrupt file"):
            await store.accept_package(msg, reader, writer)
        self.assertFalse((store.packages / package).exists())
        reader.feed_data(payload)
        with patch.object(wire, "manifest", wraps=wire.manifest) as manifest:
            await store.accept_package(msg, reader, writer)
            manifest.assert_called_once()
        store.verify(store.packages / package, package)

    async def test_bad_protocol_and_remote_master(self):
        for node, protocol in (("master", 1), ("slave", 2)):
            reader = asyncio.StreamReader()
            payload = wire.encode(
                dict(node_id=node, protocol_version=protocol, deploy_version="1.0", arch="arm64")
            )
            reader.feed_data(len(payload).to_bytes(4, "big") + payload)
            with self.assertRaises(ValueError):
                await wire.challenge(reader, None, None, "master", False)

    async def arm(self):
        w = self.w

        async def reply(msg):
            return msg | {"status": "armed" if msg["command"] == "arm" else "succeeded"}

        w.peers = {n: Mock(exchange=AsyncMock(side_effect=reply)) for n in self.live["members"]}
        with self.assertRaises(ValueError):
            await w.action("confirm", "op", "r")
        await w.action("confirm", "op", "r", acknowledge=True)
        self.live["admin"] = False
        await w.tick()
        self.assertEqual(w.run["phase"], "arm")

    async def test_go_decision_and_reconnect(self):
        await self.arm()
        w = self.w
        await w.tick()
        self.assertEqual(w.run["phase"], "go")
        self.assertEqual(w.run["armed"], ["master", "slave"])
        slave = w.peers.pop("slave")
        await w.tick()
        self.assertEqual(w.run["results"], {})
        w.peers["slave"] = slave
        slave.exchange.side_effect = ConnectionResetError
        await w.tick()
        self.assertEqual(w.run["results"], {"slave": "unconfirmed"})
        self.assertEqual(slave.exchange.call_args.args[0]["command"], "go")
        w.peers.pop("slave")
        self.live["members"] = ["master"]
        w.peers["master"].exchange.side_effect = ConnectionResetError
        await w.tick()
        self.assertEqual(w.peers["master"].exchange.call_args.args[0]["command"], "go")
        w.db.close()
        self.w = upgrade.Workflow(self.root, "master", lambda: self.live)
        w = self.w
        self.assertFalse(self.live["admin"])
        self.assertEqual(w.run["results"], {"master": "unconfirmed", "slave": "unconfirmed"})
        for n in w.run["targets"]:
            w.peers[n] = Mock(exchange=AsyncMock(side_effect=lambda msg: msg | {"status": "succeeded"}))
        await w.tick()
        for peer in w.peers.values():
            self.assertEqual(peer.exchange.call_args.args[0]["command"], "status")
        self.assertEqual(w.run["phase"], "verify")
        await w.tick()
        self.assertEqual(w.run["phase"], "verify")
        self.live["members"].append("slave")
        self.live["agents"] = {"master": ["local", "remote"]}
        await w.tick()
        self.assertEqual(w.run["phase"], "verify")
        self.live["agents"] = view()["agents"]
        w.peers["slave"].exchange.side_effect = lambda msg: (
            msg | {"status": "pong" if msg["command"] == "ping" else "succeeded"}
        )
        await w.tick()
        self.assertEqual(w.run["phase"], "commit")

    async def test_partial_arm_never_go(self):
        await self.arm()
        w = self.w
        w.peers["slave"].exchange.side_effect = ConnectionResetError
        await w.tick()
        self.assertEqual(w.run["results"], {"master": "armed"})
        self.assertNotIn("go", w.run)
        self.assertEqual(w.run["phase"], "arm")
        w.peers.pop("slave")
        await w.tick()
        self.assertNotIn("go", w.run)

    async def test_redeliver_only_to_still_armed_task(self):
        await self.arm()
        w = self.w
        await w.tick()
        slave = w.peers["slave"]
        slave.exchange.side_effect = ConnectionResetError
        await w.tick()
        original = slave.exchange.call_args.args[0]
        slave.exchange.side_effect = lambda msg: (
            msg | {"status": "armed" if msg["command"] == "status" else "running"}
        )
        await w.tick()
        calls = [c.args[0] for c in slave.exchange.call_args_list[-2:]]
        self.assertEqual(calls, [dict(original, command="status"), original])
        self.assertEqual(w.run["phase"], "go")
        slave.exchange.side_effect = lambda msg: msg | {"status": "interrupted"}
        with self.assertRaisesRegex(ValueError, "interrupted"):
            await w.tick()
        self.assertEqual(slave.exchange.call_args.args[0]["command"], "status")

    async def test_all_four_slaves_before_master_without_waiting_for_rejoin(self):
        w = self.w
        for node in ("slave2", "slave3", "slave4"):
            self.live["members"].append(node)
            self.live["agents"][node] = [node]
            w.run["targets"].append(node)
            w.run["prepared"][node] = dict(entry=node, agent=node)
        await self.arm()
        await w.tick()
        self.assertEqual(w.run["armed"], self.live["members"])
        calls = []

        async def disconnect(msg):
            calls.append(msg["node"])
            raise ConnectionResetError

        for peer in w.peers.values():
            peer.exchange.side_effect = disconnect
        await w.tick()
        self.assertCountEqual(calls, self.live["members"][1:])
        w.peers = {"master": w.peers["master"]}
        await w.tick()
        self.assertEqual(calls[-1], "master")
        self.assertEqual(w.run["phase"], "go")
        self.assertEqual(set(w.run["results"].values()), {"unconfirmed"})

    async def test_no_go_when_registration_changes_during_arm(self):
        await self.arm()

        def detach(msg):
            self.live["agents"]["slave"].clear()
            return msg | {"status": "armed"}

        self.w.peers["slave"].exchange.side_effect = detach
        with self.assertRaisesRegex(ValueError, "registration"):
            await self.w.tick()
        self.assertNotIn("go", self.w.run)

    async def test_policy_or_infrastructure_drift_stops_confirmation(self):
        w = self.w
        w.peers = {"master": Mock(), "slave": Mock()}
        self.live["published"] = False
        with self.assertRaisesRegex(ValueError, "membership"):
            await w.action("confirm", "op", "r", acknowledge=True)
        self.live["published"] = True
        self.live["revocations"]["master"] = 2
        with self.assertRaisesRegex(ValueError, "policy"):
            await w.action("confirm", "op", "r", acknowledge=True)
        self.assertNotIn("approval", w.run)

    async def test_rollback_fans_out_before_master_and_replays_only_missing_task(self):
        await self.arm()
        w = self.w
        await w.tick()
        w.save(phase="paused", resume="go")
        self.live["admin"] = True
        await w.action("rollback", "op", "r")
        slave, master = w.peers["slave"], w.peers["master"]
        master.exchange.reset_mock()
        slave.exchange.side_effect = ConnectionResetError
        await w.tick()
        first = slave.exchange.call_args.args[0]
        self.assertEqual(first["command"], "execute")
        master.exchange.assert_not_called()
        w.db.close()
        self.w = w = upgrade.Workflow(self.root, "master", lambda: self.live)
        self.assertEqual(w.run["results"], {"slave": "unconfirmed"})
        w.peers = {"master": master}
        await w.tick()
        self.assertEqual(master.exchange.call_args.args[0]["step"], "rollback")
        w.peers["slave"] = slave
        slave.exchange.side_effect = lambda msg: (
            msg | {"status": "missing" if msg["command"] == "status" else "succeeded"}
        )
        await w.tick()
        self.assertEqual(
            [c.args[0] for c in slave.exchange.call_args_list[-2:]], [dict(first, command="status"), first]
        )
        self.assertEqual(w.run["phase"], "rolled_back")

    async def test_external_services_and_prepare_deadline_are_not_switch_dependencies(self):
        w = self.w
        w.run["services"] = {"temporary": "tcp"}
        self.live["services"].clear()
        w.run["expires"] = time.time() + 10
        await self.arm()
        new_expiry = w.run["expires"]
        self.assertGreater(new_expiry, time.time() + 3600)
        await w.tick()
        w.save(phase="paused", resume="go")
        self.live["admin"] = True
        await w.action("resume", "op", "r")
        self.assertEqual(w.run["expires"], new_expiry)
        w.transition("verify")
        for peer in w.peers.values():
            peer.exchange.side_effect = lambda m: (
                m | {"status": "pong" if m["command"] == "ping" else "succeeded"}
            )
        await w.tick()
        self.assertEqual(w.run["phase"], "commit")

    async def test_remove_only_retired_nodes_between_runs(self):
        w = self.w
        self.live["members"] = ["master"]
        with self.assertRaises(ValueError):
            await w.action("remove", "op", node="slave")
        w.transition("completed")
        self.assertEqual(w.status()["members"], ["master", "slave"])
        self.assertEqual(w.status()["removable"], ["slave"])
        w.peers["slave"] = Mock()
        with self.assertRaises(ValueError):
            await w.action("remove", "op", node="slave")
        w.peers.clear()
        with self.assertRaises(ValueError):
            await w.action("remove", "op", node="master")
        for flag in ("admin", "ready"):
            self.live[flag] = False
            with self.assertRaises(ValueError):
                await w.action("remove", "op", node="slave")
            self.live[flag] = True
        await w.action("remove", "op", node="slave")
        self.assertEqual(w.run["members"], ["master"])
        self.assertEqual(w.run["targets"], ["master", "slave"])

    async def test_recovery_is_separately_authorized_and_not_a_successful_upgrade(self):
        w = self.w
        w.save(phase="paused", resume="rollback", error="manual recovery")
        with self.assertRaises(ValueError):
            await w.action("resolve", "op", "r")
        w.peers = {
            n: Mock(exchange=AsyncMock(side_effect=lambda m: m | {"status": "succeeded"}))
            for n in self.live["members"]
        }
        await w.action("resolve", "op", "r")
        self.live["admin"] = False
        await w.tick()
        self.assertEqual(w.run["phase"], "resolved")
        self.assertEqual(w.run["recovery"]["operator"], "op")
        self.assertEqual(w.run["recovery"]["error"], "manual recovery")
        for peer in w.peers.values():
            self.assertEqual(peer.exchange.call_args.args[0]["command"], "resolve")

    async def test_replaced_session_cannot_publish_a_late_receipt(self):
        w = self.w
        replacement = Mock()

        def replace(msg):
            w.peers["slave"] = replacement
            return msg | {"status": "succeeded"}

        w.peers["slave"] = Mock(exchange=AsyncMock(side_effect=replace))
        with self.assertRaises(ConnectionError):
            await w.command("slave", "verify")
        self.assertNotIn("slave", w.run["results"])

    async def test_new_authenticated_session_replaces_half_open_writer(self):
        manager = upgrade.Manager({"master": "master"}, None, self.root, view)
        manager.workflow = self.w
        previous = Mock()
        self.w.peers["slave"] = previous
        reader, writer = Mock(), Mock()
        reader.at_eof.return_value = False
        writer.is_closing.return_value = False
        entered = asyncio.Event()

        async def ping(msg):
            entered.set()
            await asyncio.Future()

        with (
            patch.object(wire, "challenge", AsyncMock(return_value=dict(node_id="slave", arch="arm64"))),
            patch.object(upgrade.Session, "exchange", side_effect=ping),
        ):
            client = asyncio.create_task(manager.client(reader, writer))
            await asyncio.wait_for(entered.wait(), 2)
            previous.writer.close.assert_called_once()
            self.assertIs(self.w.peers["slave"].writer, writer)
            newer = Mock()
            self.w.peers["slave"] = newer
            client.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await client
            self.assertIs(self.w.peers["slave"], newer)

    async def test_failure_keeps_recovery_details(self):
        recovery = dict(restored=["dashboard"], errors={"node": "manual recovery"})
        self.w.peers["slave"] = Mock(
            exchange=AsyncMock(
                side_effect=lambda m: (
                    m | dict(status="failed", error="agent installation failed", recovery=recovery)
                )
            )
        )
        with self.assertRaisesRegex(ValueError, "agent installation"):
            await self.w.command("slave", "go")
        self.assertEqual(self.w.status()["failures"]["slave"]["recovery"], recovery)

    async def test_success_clears_old_upload_error(self):
        manager = upgrade.Manager({"master": "master"}, None, self.root, view)
        manager.loop = asyncio.get_running_loop()
        manager.workflow = self.w
        manager.upload_error = "old"
        await asyncio.wrap_future(manager.submit("cancel", "op", "r", None, False))
        self.assertEqual(manager.upload_error, "")


class Recovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.config = self.root / "deploy.json"
        self.config.write_text("{}")
        self.store = deploy.Store(self.root, "slave", "arm64", "slave", self.config)
        self.store.launch = Mock()
        self.store.verify = Mock()
        self.package = "a" * 64

    def submit(self, step, command="execute", expires=1):
        return self.store.request(
            dict(
                run="r",
                task="r-" + step,
                step=step,
                command=command,
                node="slave",
                package=self.package,
                expires=expires,
                master="master",
            )
        )

    def active(self, step, **kwargs):
        wire.atomic(
            self.root / "active.json",
            wire.encode(dict(run="r", package=self.package, busy="r-" + step, **kwargs)),
        )

    def receipt(self, step, status="succeeded"):
        self.store.save(
            dict(
                run="r",
                task="r-" + step,
                step=step,
                node="slave",
                status=status,
                package=self.package,
                expires=1,
            )
        )

    def test_expiration_guards_switch_not_finalization(self):
        missing = self.submit("rollback", "status")
        self.assertEqual(
            missing, dict(task="r-rollback", node="slave", package=self.package, status="missing")
        )
        for step, cmd in (("prepare", "execute"), ("recheck", "execute"), ("upgrade", "arm")):
            with self.assertRaisesRegex(ValueError, "expired"):
                self.submit(step, cmd)
        self.active("recheck")
        self.receipt("recheck")
        with patch.object(deploy.time, "time", return_value=0):
            self.submit("upgrade", "arm")
        with self.assertRaisesRegex(ValueError, "expired"):
            self.submit("upgrade", "go")
        self.active("upgrade")
        self.receipt("upgrade")
        self.store.save(dict(self.submit("verify"), status="succeeded"))
        self.assertEqual(self.submit("commit")["status"], "succeeded")
        self.assertEqual(self.submit("cancel")["status"], "succeeded")

    def test_commit_recovers_after_rotation_and_after_close(self):
        self.active("verify")
        self.receipt("verify")
        cache = self.root / "releases.json"
        wire.atomic(cache, wire.encode({"current": "b" * 64}))
        self.store.execute(dict(step="commit", run="r", package=self.package))
        before = cache.read_bytes()
        with patch.object(self.store, "save", side_effect=OSError("power loss")):
            with self.assertRaisesRegex(OSError, "power loss"):
                self.submit("commit")
        self.assertTrue(release.state(self.root / "active.json")["closed"])
        completed = self.submit("commit")
        self.store.save(dict(completed, status="interrupted"))
        self.assertEqual(self.submit("commit"), completed)
        self.assertEqual(self.submit("commit"), completed)
        self.assertEqual(before, cache.read_bytes())
        self.assertEqual(release.state(cache)["previous"], "b" * 64)
        self.store.launch.assert_not_called()

    def test_status_cli_is_readable_json_and_does_not_initialize_the_store(self):
        state = self.root / "unused"
        self.config.write_bytes(wire.encode({"state": str(state)}))
        (self.root / "node.json").write_bytes(wire.encode({"cluster": {"node_id": "slave", "role": "slave"}}))
        with (
            patch.object(sys, "argv", ["relayweave-deploy", "--config", str(self.config), "--status"]),
            patch.object(sys, "stdout", new_callable=io.StringIO) as output,
            patch.object(os, "umask"),
            patch.object(deploy.subprocess, "check_output", return_value="arm64"),
            patch.object(host, "installed", return_value="1.1.1-3"),
            patch.object(host, "prop", return_value="active"),
        ):
            deploy.main()
        text = output.getvalue()
        self.assertIn('\n  "components": {', text)
        self.assertEqual(wire.decode(text)["components"]["agent"]["service"], "active")
        self.assertFalse(state.exists())

    def test_resolution_validates_services_and_keeps_original_receipt(self):
        self.active("upgrade")
        self.receipt("upgrade", "interrupted")
        old = self.store.read("r-upgrade")
        with (
            patch.object(host, "run", return_value=""),
            patch.object(host, "validate"),
            patch.object(host, "installed", return_value="1.1.1-3"),
            patch.object(host, "prop") as prop,
            patch.object(wire, "digest", return_value="abc"),
        ):
            prop.return_value = "inactive"
            self.assertEqual(self.store.status()["task"], old)
            with self.assertRaisesRegex(ValueError, "not running"):
                self.submit("resolve", "resolve")
            self.assertFalse(self.store.status()["active"].get("closed"))
            prop.side_effect = lambda c, field: "active" if field == "ActiveState" else "123"
            self.assertEqual(self.submit("resolve", "resolve")["status"], "succeeded")
            self.assertTrue(self.store.status()["active"]["resolved"])
            self.assertEqual(self.store.read("r-upgrade"), old)
            self.assertEqual(self.submit("resolve", "resolve")["status"], "succeeded")

    def test_missing_baseline_preserves_root_cause_and_recovers_other_components(self):
        job = release.Release.__new__(release.Release)
        job.ctx = dict(step="upgrade", config=self.config)
        job.master, job.root, job.work, job.opts = True, self.root, self.root, {}
        job.metadata = self.root / "preflight.json"
        job.debs = {c: c for c in job.components}
        for c in job.components:
            (self.root / (c + ".json")).write_text("{}")
        wire.atomic(
            job.metadata,
            wire.encode(
                dict(
                    baseline=None,
                    versions={c: "1.1.0-1" for c in job.components},
                    hashes={str(self.root / (c + ".json")): wire.digest(self.config) for c in job.components},
                )
            ),
        )
        job.stop = Mock()
        job.install = Mock(side_effect=ValueError("dpkg failure"))
        job.start = Mock(side_effect=[ValueError("agent failed"), None])
        with (
            patch.object(release, "ETC", self.root),
            patch.object(release, "validate"),
            patch.object(release, "prop", return_value="inactive"),
            patch.object(release, "protect") as protect,
            patch.object(release, "installed", side_effect=["1.1.1-3", "1.1.0-1", "1.1.0-1"]),
        ):
            with self.assertRaisesRegex(ValueError, "dpkg failure.*rollback incomplete"):
                job.execute()
            protect.assert_called_once_with("node", self.root, True)
            self.assertEqual(job.recovery["restored"], ["dashboard"])
            self.assertIn("no baseline", job.recovery["errors"]["node"])
            self.assertIn("agent failed", job.recovery["errors"]["agent"])

    def test_upload_reserves_disk_and_releases_lock(self):
        token = "k" * 40
        manager = Mock(
            root=self.root,
            error="",
            settings={"operators": {"op": hashlib.sha256(token.encode()).hexdigest()}},
        )
        manager.view.return_value = view()
        headers = {
            "Origin": "http://localhost",
            "Authorization": "Bearer " + token,
            "X-Upgrade-Operator": "op",
        }
        with (
            patch.object(dashboard, "_upgrade", manager),
            patch("dashboard.shutil.disk_usage", return_value=Mock(free=1)),
        ):
            for _ in range(2):
                response = dashboard.app.test_client().post(
                    "/api/upgrade?action=prepare",
                    data=b"test",
                    headers=headers,
                    content_type="application/octet-stream",
                )
                self.assertEqual(response.status_code, 507)
            manager.submit.assert_not_called()
            self.assertFalse(list(self.root.glob(".upgrade-upload-*")))
