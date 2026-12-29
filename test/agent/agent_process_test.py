"""Exercise the Agent executable's blocking signal shutdown and failed-start cleanup."""

import contextlib
import json
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time


def reserve(stack):
    sock = stack.enter_context(socket.socket())
    sock.bind(("127.0.0.1", 0))
    return sock.getsockname()[1]


def run(binary, data, directory, stop_signal=None, producer_only=False):
    with contextlib.ExitStack() as reservations:
        server_port, forward_port, occupied_port = [reserve(reservations) for _ in range(3)]
    if stop_signal == signal.SIGTERM and not producer_only:
        (directory / "certs").mkdir()
        for name in ("revoked.json", "tls_channel_test_client_ca.pem", "tls_channel_test_ca.pem", "tls_channel_test_client.pem", "tls_channel_test_client.key"):
            shutil.copyfile(data / name, directory / "certs" / name)
        data = Path("certs")
    config = {
        "server": {"host": "127.0.0.1", "port": server_port, "connect_timeout_ms": 200},
        "certificate": {
            "revoked_file": str(data / "revoked.json"),
            "business_ca_file": str(data / "tls_channel_test_client_ca.pem"),
            "ca_file": str(data / "tls_channel_test_ca.pem"),
            "certificate_chain": str(data / "tls_channel_test_client.pem"),
            "private_key": str(data / "tls_channel_test_client.key"),
        },
        "forwards": [{"service": "echo", "listen_address": "127.0.0.1",
                      "listen_port": forward_port, "protocol": "tcp"}],
    }
    with contextlib.ExitStack() as sockets:
        occupied = sockets.enter_context(socket.socket())
        if producer_only:
            del config["forwards"]
            config["services"] = [{"name": "echo", "target_host": "127.0.0.1",
                                   "target_port": forward_port, "protocol": "tcp"}]
            occupied.bind(("127.0.0.1", server_port))
            occupied.listen()
            occupied.settimeout(5)
        elif stop_signal is None:
            occupied.bind(("127.0.0.1", occupied_port))
            occupied.listen()
            config["forwards"].append({"service": "blocked", "listen_address": "127.0.0.1",
                                       "listen_port": occupied_port, "protocol": "tcp"})
        path = directory / "agent.json"
        path.write_text(json.dumps(config))
        process = subprocess.Popen([binary, str(path)], stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, text=True)
        try:
            if producer_only:
                # Keep the TLS handshake pending while neither worker has a listener.
                peer = sockets.enter_context(occupied.accept()[0])
                peer.settimeout(5)
                if not peer.recv(1):
                    raise RuntimeError("Agent closed before starting its handshake")
            elif stop_signal is not None:
                deadline = time.monotonic() + 5
                while True:
                    try:
                        with socket.create_connection(("127.0.0.1", forward_port), timeout=0.1):
                            break
                    except OSError:
                        if process.poll() is not None or time.monotonic() >= deadline:
                            raise RuntimeError("Agent did not open its local listener")
                        time.sleep(0.01)
            if stop_signal is not None:
                tasks = Path("/proc") / str(process.pid) / "task"
                if sys.platform.startswith("linux") and tasks.is_dir():
                    deadline = time.monotonic() + 2
                    while True:
                        names = []
                        for comm in tasks.glob("*/comm"):
                            with contextlib.suppress(FileNotFoundError):
                                names.append(comm.read_text().strip())
                        # Asio's resolver can start a helper that inherits its creator's Linux comm.
                        if {"agent-control", "agent-tcp", "agent-udp"}.issubset(names):
                            break
                        if process.poll() is not None or time.monotonic() >= deadline:
                            raise RuntimeError(f"Missing Agent worker: {names}")
                        time.sleep(.01)
                process.send_signal(stop_signal)
            output, _ = process.communicate(timeout=5)
            expected = 0 if stop_signal is not None else 1
            if process.returncode != expected or "Agent stopped" not in output:
                raise RuntimeError(f"Agent did not join its workers cleanly ({process.returncode}):\n{output}")
            if stop_signal is None and "Address already in use" not in output:
                raise RuntimeError(f"Failed startup lost its original error:\n{output}")
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                probe.bind(("127.0.0.1", forward_port))
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        for stop_signal in (signal.SIGTERM, signal.SIGINT, None):
            run(sys.argv[1], Path(sys.argv[2]).resolve(), Path(directory), stop_signal)
        run(sys.argv[1], Path(sys.argv[2]).resolve(), Path(directory), signal.SIGTERM, producer_only=True)
    print("[PASS] Agent blocking signal shutdown, listener release and failed-start worker cleanup")
