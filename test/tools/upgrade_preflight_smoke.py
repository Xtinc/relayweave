"""Use real built Debs and staged binaries. No systemd, live files or package database changes."""

import argparse
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "test/data"
sys.path[:0] = [str(ROOT / "dashboard"), str(ROOT / "deploy"), str(ROOT / "scripts")]
from test_upgrade import make_ca, issue
import release
import deploy_host as host
import deploy
import upgrade
import deploy_shared as wire
import build_upgrade


def check(folder, packages):
    arch = subprocess.check_output(["dpkg", "--print-architecture"], text=True).strip()
    debs = [
        next(packages.glob(f"relayweave-{c}_*_{a}.deb"))
        for c, a in [("node", arch), ("agent", arch), ("dashboard", "all")]
    ]
    ca = make_ca(folder)
    issue(folder, "master-1")
    bundle = folder / "install.tar"
    build_upgrade.build(bundle, debs, [], ROOT / "deploy/release.py")
    obj, pkg = upgrade.unpack(bundle, folder)
    assert obj["from_versions"] == ["older"]
    assert {p.name for p in (folder / pkg).iterdir()} == {
        "manifest.json",
        *(row["path"] for row in obj["files"]),
    }
    local = deploy.Store(folder / "baseline", "slave", arch, "slave-1", folder / "deploy.json")
    query = subprocess.check_output

    def query_installed(args, **kwargs):
        if args[0] == "dpkg-query":
            return obj["version"]
        return query(args, **kwargs)

    with patch.object(subprocess, "check_output", query_installed):
        local.import_baseline(folder / pkg)
    assert release.baseline(local.root, arch, "slave", dict(node=obj["version"], agent=obj["version"])) == pkg
    assert not list(local.packages.rglob("dashboard-*.deb"))
    for component in ("node", "agent", "dashboard"):
        example = "agent.dashboard" if component == "agent" else component
        config = wire.decode((ROOT / f"examples/{example}.example.json").read_bytes())
        if component == "node":
            config["certificate"].update(
                server_ca_file=str(ca),
                ca_file=str(DATA / "tls_channel_test_client_ca.pem"),
                certificate_chain="master-1.pem",
                private_key="master-1.key",
            )
        else:
            identity = "producer" if component == "agent" else "dashboard"
            config["certificate"].update(
                ca_file=str(ca),
                certificate_chain=str(DATA / f"tls_channel_test_{identity}.pem"),
                private_key=str(DATA / f"tls_channel_test_{identity}.key"),
            )
            if component == "agent":
                config["certificate"]["business_ca_file"] = str(DATA / "tls_channel_test_client_ca.pem")
                config["services"].append(
                    dict(name="deploy.master", protocol="tls", target_host="127.0.0.1", target_port=19090)
                )
        (folder / f"{component}.json").write_bytes(wire.encode(config))
    (folder / "revoked.json").write_bytes((DATA / "revoked.json").read_bytes())
    (folder / "agent-revoked.json").write_bytes((DATA / "revoked.json").read_bytes())
    (folder / "deploy.json").write_bytes(b"{}")
    (folder / "upgrade.json").write_bytes(wire.encode(dict(master="master-1", operators={"op": "a" * 64})))
    for name in ("history", "workflow"):
        db = sqlite3.connect(folder / (name + ".sqlite3"))
        if name == "workflow":
            upgrade.check_database(db)
        db.close()
    work = folder / "work"
    work.mkdir()
    ctx = dict(
        root=folder,
        work=work,
        config=folder / "deploy.json",
        package=folder / pkg,
        role="master",
        master="master-1",
        node="master-1",
        step="prepare",
        arch=arch,
    )
    original = release.run
    checked = {}

    def fixture(*args, **kwargs):
        if "--check-config" in args:
            checked[args[-1].stem] = release.state(args[-1])
            if args[-1].stem == "dashboard.check":
                assert args[args.index("--upgrade-config") + 1] == folder / "upgrade.json"
        if args[0] == "systemctl":
            props = {"ActiveState": "active", "ExecMainStartTimestampMonotonic": "100"}
            return "\n".join(f"{k}={props.get(k, 'cap_net_raw')}" for k in args[-1].split("=")[1].split(","))
        if args[0] == "dpkg-query":
            return "1.1.0-1 installed"
        if args[0] in ("apt-get", "dpkg"):
            assert "-s" in args or "--audit" in args
            return ""
        if args[0] == "/usr/bin/python3":
            args = (sys.executable, *args[1:])
        return original(*args, **kwargs)

    live = {f: wire.digest(f) for f in folder.glob("*.json")}
    migrate = release.migrate_config

    def simulate_change(component, source_version, target_version, raw):
        assert (source_version, target_version) == ("1.1.0-1", obj["version"])
        assert migrate(component, source_version, target_version, raw) == raw
        if component == "node":
            return wire.encode(wire.decode(raw) | {"bandwidth_mbps": 123})
        return raw

    with (
        patch.object(release, "ETC", folder),
        patch.object(release, "DB", folder),
        patch.object(release, "run", fixture),
        patch.object(host, "run", fixture),
        patch.object(release, "migrate_config", side_effect=simulate_change) as migration,
    ):
        job = release.Release(ctx)
        with patch.object(wire, "check_deb", wraps=wire.check_deb) as check_deb:
            assert job.execute() == dict(baseline=False, agent="test-producer")
            assert live == {f: wire.digest(f) for f in folder.glob("*.json")}
            ctx["step"] = "recheck"
            job.execute()
            assert check_deb.call_count == len(debs)
            assert migration.call_count == len(debs)
        settings = folder / "upgrade.json"
        valid = settings.read_bytes()
        settings.write_bytes(b'{"operators":{}}')
        try:
            invalid = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    job.stage / "usr/lib/relayweave/dashboard/dashboard.py",
                    "--check-config",
                    "--upgrade-config",
                    settings,
                    folder / "dashboard.json",
                ],
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
            )
            assert invalid.returncode == 78 and "master" in invalid.stderr, invalid
        finally:
            settings.write_bytes(valid)
        node = folder / "node.json"
        candidate = (work / "node.new").read_bytes()
        assert not list(work.glob(".check-*"))
        assert checked["node.check"]["bandwidth_mbps"] == 123
        assert checked["node.check"]["certificate"]["certificate_chain"] == str(folder / "master-1.pem")
        assert wire.decode(candidate)["certificate"]["certificate_chain"] == "master-1.pem"
        assert (work / "node.old").read_bytes() == node.read_bytes()
        with (
            patch.object(release, "prop", return_value="inactive"),
            patch.object(release, "run"),
            patch.object(host, "run"),
        ):
            job.install("node", job.debs["node"])
            assert node.read_bytes() == candidate
            job.install("node", "old.deb", restoring=True)
            assert wire.digest(node) == live[node]
        (work / "node.new").write_bytes(candidate + b" ")
        try:
            job.execute()
        except ValueError as exc:
            assert "node.new" in str(exc)
        else:
            raise AssertionError("modified migration candidate accepted")
        (work / "node.new").write_bytes(candidate)
        policy = folder / "revoked.json"
        policy.write_bytes(policy.read_bytes() + b"\n")
        try:
            job.execute()
        except ValueError as exc:
            assert "changed" in str(exc)
        else:
            raise AssertionError("drift was not detected")
        policy.write_bytes(policy.read_bytes()[:-1])
        db = sqlite3.connect(folder / "history.sqlite3")
        db.execute("PRAGMA user_version=999")
        db.close()
        try:
            with patch.object(
                subprocess, "check_output", lambda *a, **kw: query(*a, **kw, stderr=subprocess.PIPE)
            ):
                job.execute()
        except subprocess.CalledProcessError as exc:
            assert "IncompatibleHistory" in exc.stderr
            assert not list(work.glob(".check-*"))
        else:
            raise AssertionError("unknown history schema")
    # The Slave keeps its local control connection. Only the forwarded service is remote.
    issue(folder, "slave-1")
    node_config = release.state(node)
    node_config["cluster"].update(role="slave", node_id="slave-1", address="203.0.113.9")
    node_config["certificate"].update(certificate_chain="slave-1.pem", private_key="slave-1.key")
    node.write_bytes(wire.encode(node_config))
    agent = release.state(folder / "agent.json")
    agent["server"]["host"] = "127.0.0.1"
    agent["certificate"].update(
        certificate_chain=str(DATA / "tls_channel_test_client.pem"),
        private_key=str(DATA / "tls_channel_test_client.key"),
    )
    agent["services"] = []
    agent["forwards"] = [
        dict(
            service="deploy.master",
            protocol="tls",
            listen_address="127.0.0.1",
            listen_port=19091,
            peer_id="test-producer",
            path=["master-1"],
        )
    ]
    original_agent = wire.encode(agent)
    (folder / "agent.json").write_bytes(original_agent)
    slave_work = folder / "slave"
    slave_work.mkdir()
    ctx.update(role="slave", node="slave-1", step="prepare", work=slave_work)
    with (
        patch.object(release, "ETC", folder),
        patch.object(release, "run", fixture),
        patch.object(host, "run", fixture),
    ):
        slave = release.Release(ctx)
        assert slave.execute()["agent"] == "test-agent"
        ctx["step"] = "recheck"
        slave.execute()
        assert (
            (slave_work / "agent.new").read_bytes() == (folder / "agent.json").read_bytes() == original_agent
        )
    print(
        "PASS:",
        obj["version"],
        "CPack bundle, staged config migration, rollback, history copy, drift and local Slave Agent",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("packages", type=Path)
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp), parser.parse_args().packages)
