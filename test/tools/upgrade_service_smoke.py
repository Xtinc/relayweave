"""Stage a test payload through an ops service on loopback. Never install or execute it."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "test/data"
HOST = "127.0.0.1"
HEADER = struct.Struct("!Q32s")
MAX_BYTES = 64 * 1024 * 1024
sys.path.insert(0, str(ROOT / "test/node"))
from node_process_test import configuration, reserve


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise


def transfer(target, port, payload, directory, *, damaged=False):
    directory.mkdir()
    staged = directory / "package.deb"
    partial = directory / "package.part"
    expected = hashlib.sha256(payload).digest()
    # Authenticate the application at both loopback endpoints as well as the Agents.
    client = ssl.create_default_context(cafile=DATA / "tls_channel_test_ca.pem")
    dashboard_cert = DATA / "tls_channel_test_dashboard.pem"
    client.load_cert_chain(dashboard_cert, DATA / "tls_channel_test_dashboard.key")
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(DATA / "tls_channel_test_server.pem", DATA / "tls_channel_test_server.key")
    server.load_verify_locations(cafile=DATA / "tls_channel_test_client_ca.pem")
    server.verify_mode = ssl.CERT_REQUIRED

    # A forward can accept local sockets before its Agent has rejoined the Master.
    # Retry only until the remote endpoint responds, never after sending the payload.
    @contextmanager
    def connect():
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            try:
                stream = socket.create_connection((HOST, port), timeout=15)
            except ConnectionRefusedError:
                time.sleep(0.1)
                continue
            with ExitStack() as sockets:
                sockets.enter_context(stream)
                try:
                    secure = sockets.enter_context(client.wrap_socket(stream, server_hostname=HOST))
                    ready = secure.recv(1) == b"R"
                except (ConnectionResetError, ssl.SSLEOFError):
                    ready = False
                if ready:
                    yield secure
                    return
            time.sleep(0.1)
        raise TimeoutError("ops.slave-1 did not become ready")

    # A real host must get the expected size and digest from the release manifest.
    def receive():
        raw, _ = target.accept()
        raw.settimeout(15)
        with raw, server.wrap_socket(raw, server_side=True) as connection, connection.makefile("rb") as source:
            if connection.getpeercert(binary_form=True) != ssl.PEM_cert_to_DER_cert(dashboard_cert.read_text()):
                raise AssertionError("Unexpected Dashboard certificate")
            connection.sendall(b"R")
            remaining, advertised = HEADER.unpack(source.read(HEADER.size))
            if not 0 < remaining <= MAX_BYTES:
                raise ValueError("Invalid payload size")
            digest = hashlib.sha256()
            try:
                with partial.open("xb") as output:
                    while remaining:
                        block = source.read(min(65536, remaining))
                        if not block:
                            raise EOFError(f"Missing {remaining} bytes")
                        output.write(block)
                        digest.update(block)
                        remaining -= len(block)
                    if digest.digest() != advertised:
                        connection.sendall(b"N")
                        return
                    output.flush()
                    os.fsync(output.fileno())
                partial.replace(staged)
                connection.sendall(b"Y" + digest.digest())
            finally:
                partial.unlink(missing_ok=True)

    with ThreadPoolExecutor(max_workers=1) as pool:
        received = pool.submit(receive)
        with connect() as stream:
            stream.sendall(HEADER.pack(len(payload), expected))
            stream.sendall(bytes([payload[0] ^ 1]) + payload[1:] if damaged else payload)
            with stream.makefile("rb") as reply:
                receipt = b"N" if damaged else b"Y" + expected
                if reply.read(len(receipt)) != receipt:
                    raise AssertionError("Unexpected transfer receipt")
        received.result()
    if partial.exists() or staged.exists() == damaged:
        raise AssertionError("Unexpected staged files")
    if not damaged and staged.read_bytes() != payload:
        raise AssertionError("Unexpected staged files or content")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=ROOT / "build")
    parser.add_argument("--package", type=Path, help="Optional test payload, never unpacked or executed")
    args = parser.parse_args()
    payload = args.package.read_bytes() if args.package else bytes(range(256)) * 16384
    if not 0 < len(payload) <= MAX_BYTES:
        parser.error("Use a non-empty payload up to 64 MiB")

    with tempfile.TemporaryDirectory(prefix="relayweave-ops-") as directory, ExitStack() as cleanup:
        work = Path(directory)
        with ExitStack() as reservations:
            master = configuration(DATA, reservations)
            master["tcp"].update(rx_bytes_per_second=0, tx_bytes_per_second=0)
            slave = configuration(DATA, reservations)
            slave["cluster"].update(role="slave", node_id="slave-1", control_port=master["cluster"]["control_port"])
            port = reserve(reservations, socket.SOCK_STREAM).getsockname()[1]
            target = reserve(cleanup, socket.SOCK_STREAM)
            target.listen()
            target.settimeout(15)

        def agent(identity):
            return {
                "server": {"host": HOST, "port": master["control"]["port"]},
                "routing": {"max_nodes": 1},
                "certificate": {
                    "business_ca_file": str(DATA / "tls_channel_test_client_ca.pem"),
                    "ca_file": str(DATA / "tls_channel_test_ca.pem"),
                    "certificate_chain": str(DATA / f"tls_channel_test_{identity}.pem"),
                    "private_key": str(DATA / f"tls_channel_test_{identity}.key"),
                },
            }

        publisher = agent("producer")
        publisher["services"] = [dict(name="ops.slave-1", protocol="tls", target_host=HOST,
                                      target_port=target.getsockname()[1], allowed_peer_ids=["test-agent"])]
        local = agent("client")
        local["services"] = [dict(name="dashboard", protocol="tls", target_host=HOST,
                                  target_port=target.getsockname()[1], allowed_peer_ids=["admin-laptop"])]
        local["forwards"] = [dict(service="ops.slave-1", protocol="tls", listen_address=HOST,
                                  listen_port=port, peer_id="test-producer")]

        def launch(name, component, config):
            policy = work / f"{name}-revoked.json"
            policy.write_bytes((DATA / "revoked.json").read_bytes())
            config["certificate"]["revoked_file"] = str(policy)
            path = work / f"{name}.json"
            path.write_text(json.dumps(config))
            log = cleanup.enter_context((work / f"{name}.log").open("wb"))
            binary = args.build_dir / component / f"relayweave-{component}"
            process = subprocess.Popen([binary, path], stderr=subprocess.STDOUT, stdout=log)
            cleanup.callback(stop, process)
            return process

        def wait_for(name, *events):
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                log = (work / f"{name}.log").read_text(errors="replace")
                if all(event in log for event in events):
                    return
                time.sleep(0.05)
            for path in work.glob("*.log"):
                print(path.name, path.read_text(errors="replace")[-1600:], file=sys.stderr)
            raise TimeoutError(f"{name} missing events {events}")

        registrations = ("Service registered service=ops.slave-1/tls", "Service registered service=dashboard/tls")
        primary = launch("master", "node", master)
        wait_for("master", "Node listening")
        remote = launch("slave", "node", slave)
        wait_for("master", "Cluster [+] node=slave-1 ")
        launch("publisher", "agent", publisher)
        launch("local", "agent", local)
        wait_for("master", *registrations)
        transfer(target, port, payload, work / "damaged", damaged=True)
        transfer(target, port, payload, work / "normal")
        stop(remote)
        wait_for("master", "Cluster [x] node=slave-1 ")
        transfer(target, port, payload, work / "slave-down")
        stop(primary)
        launch("restarted", "node", master)
        wait_for("restarted", *registrations)
        transfer(target, port, payload, work / "master-restarted")
        print(f"PASS: rejected damaged payload, staged {len(payload)} bytes via ops.slave-1 "
              "before and after Slave stop and after Master restart")


if __name__ == "__main__":
    main()
