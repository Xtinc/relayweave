"""Exercise a release through real Node/Agent/Waitress processes on loopback.
Only a harmless fixture runs. Unit management and dpkg installs are never invoked.
"""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from urllib import request, error

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "test/data"
sys.path[:0] = [str(ROOT / "dashboard"), str(ROOT / "test/node")]
from node_process_test import configuration, reserve
from test_upgrade import archive, bundle, issue, make_ca

HOST = "127.0.0.1"
JOB = b"""
import json, sys, time
from pathlib import Path
ctx = json.load(sys.stdin)
path = Path(ctx['work'])
step = ctx['step']
with (Path(ctx['root'])/'executions').open('a') as f:
    f.write(step + '\\n')
if step == 'upgrade':
    # The harness cuts the real channel before this worker can return its receipt.
    for _ in range(400):
        if (Path(ctx['root'])/'disconnected').exists():
            break
        time.sleep(0.1)
    else:
        raise RuntimeError('channel was not closed')
if step == 'prepare':
    (path/'prepare.json').write_text(json.dumps(dict(baseline=True,
        agent='test-producer' if ctx['role']=='master' else 'test-agent')))
"""
# In this unprivileged fixture the launcher runs the normal job locally in a worker thread.
WORKER = """
import sys
sys.path.insert(0,sys.argv.pop(1))
import deploy
deploy.Store.launch = lambda store,state: store.worker(state['task'])
if '--status' in sys.argv:
    deploy.host.prop = lambda *_: 'active'
    deploy.host.installed = lambda *_: 'fixture'
deploy.main()
"""
SERVER = """
import os,sys
sys.path.insert(0,sys.argv.pop(1))
import dashboard,upgrade
configure=upgrade.Manager
def fixture(*args):
    manager=configure(*args)
    manager.uid=os.getuid()
    return manager
upgrade.Manager=fixture
sys.exit(dashboard.main())
"""


def exercise(work, stack, build, source_debs):
    with ExitStack() as sockets:
        master, slave = [configuration(DATA, sockets) for _ in range(2)]
        http, tcp, forward = [reserve(sockets, socket.SOCK_STREAM).getsockname()[1] for _ in range(3)]
    ca = make_ca(work)
    master["control"]["dashboard_admin_id"] = "test-dashboard"
    slave["cluster"].update(role="slave", node_id="slave-1", control_port=master["cluster"]["control_port"])
    server = dict(host=HOST, port=master["control"]["port"])
    auth = {"Origin": f"http://{HOST}:{http}", "X-Upgrade-Operator": "operator"}
    token = secrets.token_hex(32)
    auth["Authorization"] = "Bearer " + token
    entries = bundle(work, JOB)
    release = archive(work, entries)
    sock = str(work / "deploy.sock")

    def write(name, obj):
        file = work / (name + ".json")
        file.write_text(json.dumps(obj))
        return file

    def policy(name):
        return str(write(name + "-revoked", json.loads((DATA / "revoked.json").read_bytes())))

    def client(name):
        return dict(
            ca_file=str(ca),
            certificate_chain=str(DATA / f"tls_channel_test_{name}.pem"),
            private_key=str(DATA / f"tls_channel_test_{name}.key"),
        )

    commands = {}
    for name, config in [("master", master), ("slave", slave)]:
        node = config["cluster"]["node_id"]
        issue(work, node)
        config["tcp"].update(rx_bytes_per_second=0, tx_bytes_per_second=0, setup_timeout_ms=5000)
        config["certificate"].update(
            revoked_file=policy(name),
            certificate_chain=str(work / (node + ".pem")),
            private_key=str(work / (node + ".key")),
            server_ca_file=str(ca),
        )
        node_path = write(name, config)
        commands[name] = [build / "node/relayweave-node", node_path]
        settings = dict(
            node_config=str(node_path),
            state=str(work / (name + "-data")),
            socket=sock,
            port=forward,
        )
        commands[name + "-deploy"] = [
            sys.executable,
            "-B",
            "-c",
            WORKER,
            ROOT / "deploy",
            "--config",
            write(name + "-deploy", settings),
        ]
    for name in ("client", "producer"):
        cert = dict(
            client(name),
            business_ca_file=str(DATA / "tls_channel_test_client_ca.pem"),
            revoked_file=policy(name),
        )
        obj = dict(server=server, certificate=cert, routing={"max_nodes": 1})
        if name == "producer":
            obj["services"] = [dict(name="deploy.master", protocol="tls", target_host=HOST, target_port=tcp)]
        else:
            obj["server"] = dict(host=HOST, port=slave["control"]["port"])
            obj["forwards"] = [
                dict(
                    service="deploy.master",
                    protocol="tls",
                    listen_address=HOST,
                    listen_port=forward,
                    peer_id="test-producer",
                    path=["master-1"],
                )
            ]
        commands[name] = [build / "agent/relayweave-agent", write(name, obj)]
    write(
        "upgrade",
        dict(
            master="master-1",
            port=tcp,
            socket=sock,
            operators={"operator": hashlib.sha256(token.encode()).hexdigest()},
        ),
    )
    dashboard = write("dashboard", dict(server=server, certificate=client("dashboard")))
    commands["dashboard"] = [
        sys.executable,
        "-B",
        "-c",
        SERVER,
        ROOT / "dashboard",
        dashboard,
        "--database",
        work / "history.sqlite3",
        "--http-port",
        str(http),
        "--poll-interval",
        "0.5",
        "--disable-ip-lookup",
    ]
    initial = {}
    if source_debs:
        for component, names in (("node", ("master", "slave")), ("agent", ("producer", "client"))):
            (package,) = source_debs.glob(f"relayweave-{component}_1.1.0-*_*.deb")
            subprocess.run(["dpkg-deb", "-x", package, work / "old"], check=True)
            for name in names:
                initial[name] = [work / "old/usr/bin" / ("relayweave-" + component), *commands[name][1:]]
    procs = {}

    def stop(name):
        p = procs[name]
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=8)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    def start(name):
        log = stack.enter_context((work / (name + ".log")).open("ab"))
        procs[name] = subprocess.Popen(initial.pop(name, commands[name]), stdout=log, stderr=log)
        stack.callback(stop, name)

    opener = request.build_opener(request.ProxyHandler({}))

    def api(action="", data=None):
        with opener.open(
            request.Request(
                auth["Origin"] + "/api/upgrade" + action,
                data=data,
                headers=auth
                | {
                    "Content-Type": "application/octet-stream"
                    if data and len(data) > 2
                    else "application/json"
                },
            ),
            timeout=3,
        ) as r:
            return json.load(r)

    for name in ("master", "slave", "producer", "client", "dashboard", "master-deploy", "slave-deploy"):
        start(name)
    handled = set()
    last = None
    status = None

    def executions(name):
        log = work / (name + "-data") / "executions"
        return log.read_text().splitlines() if log.exists() else []

    until = time.monotonic() + 130
    while time.monotonic() < until:
        time.sleep(0.2)
        for host, services in (
            ("slave", ("slave", "client")),
            ("master", ("master", "producer", "dashboard")),
        ):
            if host in handled or "upgrade" not in executions(host):
                continue
            if host == "master":
                assert "slave" in handled
            handled.add(host)
            for name in reversed(services):
                stop(name)
            (work / (host + "-data") / "disconnected").touch()
            for name in services:
                start(name)
        try:
            status = api()
        except error.HTTPError as exc:
            raise AssertionError(exc.read()) from exc
        except (error.URLError, TimeoutError, ConnectionError):
            continue
        phase = status["phase"]
        if phase != last:
            print("Dashboard", phase, flush=True)
            last = phase
        if status.get("upload_error") or phase in ("paused", "disabled"):
            raise AssertionError(status)
        if (
            phase == "idle"
            and status["control_ready"]
            and len(status["online"]) == 2
            and "prepare" not in handled
        ):
            if not status["admin"]:
                continue
            with opener.open(auth["Origin"] + "/api/health") as response:
                health = json.load(response)
            if not health["ok"] or health["total_nodes"] != 2:
                continue
            api("?action=prepare", release.read_bytes())
            handled.add("prepare")
        if phase == "confirm" and "confirm" not in handled:
            api("?action=confirm&run=" + status["run"], b"{}")
            handled.add("confirm")
        if phase == "completed":
            assert {"slave", "master"} <= handled
            assert executions("slave") == executions("master") == ["prepare", "recheck", "upgrade", "verify"]
            assert not list((work / "slave-data").rglob("dashboard-all.deb"))
            assert not any((work / "bundles").iterdir())
            for name in ("master", "slave"):
                root = work / (name + "-data")
                assert not list((root / "runs").glob("*/*"))
                assert len(list((root / "packages").iterdir())) == 1
                active = json.loads((root / "active.json").read_bytes())
                assert active["closed"] and active["run"] == status["run"]
                assert json.loads((root / "releases.json").read_bytes())["backup_run"] == status["run"]
                # Read back the real CLI receipt without touching local systemd.
                local = json.loads(
                    subprocess.check_output(
                        [
                            sys.executable,
                            "-B",
                            "-c",
                            WORKER,
                            ROOT / "deploy",
                            "--config",
                            work / (name + "-deploy.json"),
                            "--status",
                        ],
                        timeout=10,
                    )
                )
                assert local["active"] == active and local["task"]["status"] == "succeeded"
            print(
                "PASS: authenticated transfer, real Node/Agent restarts, Dashboard recovery, exactly one invocation per step"
            )
            return
    raise AssertionError(status)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build")
    parser.add_argument("--source-debs", type=Path, help="start with extracted 1.1.0 Node and Agent")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="rw-upgrade-") as directory, ExitStack() as stack:
        try:
            exercise(Path(directory), stack, args.build_dir, args.source_debs)
        except BaseException:
            for log in Path(directory).glob("*.log"):
                print(log.name, log.read_text(errors="replace")[-1200:])
            raise
