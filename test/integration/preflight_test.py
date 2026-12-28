"""Exercise real command lines using the repository's test PKI, without any network access."""
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "test/data"


def prepare(work, role, identity):
    certs = work / ("dashboard-certs" if role == "dashboard" else "certs")
    certs.mkdir(exist_ok=True)
    names = {"server-ca.pem": "ca.pem", "client-ca.pem": "client_ca.pem"}
    if role == "dashboard":
        del names["client-ca.pem"]
    for suffix in (".pem", ".key"):
        names[("server" if role == "node" else "client") + suffix] = identity + suffix
    for target, original in names.items():
        shutil.copy(DATA / ("tls_channel_test_" + original), certs / target)


def exercise(work, role, command):
    path = work / f"{role}.json"

    def check(value, expected=0, *options):
        path.write_text(json.dumps(value))
        result = subprocess.run([*command, *options, path], capture_output=True, text=True, cwd=work, timeout=8)
        assert result.returncode == expected, (path, result)
        return result.stdout + result.stderr

    def validate(value, expected=0):
        return check(value, expected, "--check-config")

    assert subprocess.run([*command, "--check-config"], capture_output=True).returncode == 2
    assert subprocess.run([*command, "--version"], capture_output=True, check=True).stdout.startswith(b"RelayWeave")
    for option in ("-h", "--help"):
        help_result = subprocess.run([*command, option], capture_output=True, check=True)
        assert b"--check-config" in help_result.stdout + help_result.stderr
    check({}, 78)
    examples = {path.name: json.loads(path.read_text()) for path in (ROOT / "examples").glob(f"{role}*.example.json")}
    for name, value in examples.items():
        if role != "proxy":
            identity = {"node": "server", "dashboard": "dashboard"}.get(role)
            prepare(work, role, identity or ("consumer" if "consumer" in name else "producer"))
            if policy := value["certificate"].get("revoked_file"):
                shutil.copy(DATA / "revoked.json", work / policy)
        result = validate(value)
        if role in ("agent", "node"):
            identity_line, details = result.splitlines()[:2]
            assert identity_line.startswith(f"{role.title()} role="), result
            assert details.startswith("leaf_days=") and " revocations=" in details, result
        if role == "agent" and "revoked_file" not in value["certificate"]:
            assert "cache" in result
            assert not Path(str(path) + ".revoked.json").exists()

    value = examples[f"{role}.example.json"]
    validate(dict(value, unknown=True), 78)
    path.write_text('{"items":[{"port":1,"port":2}]}')
    duplicate = subprocess.run([*command, "--check-config", path], capture_output=True, text=True)
    assert duplicate.returncode == 78 and "Duplicate JSON key" in duplicate.stderr, duplicate
    path.write_text("{")
    assert subprocess.run([*command, "--check-config", path], capture_output=True).returncode == 78

    if role == "dashboard":
        assert validate(dict(value, tls={}), 78).strip().endswith("unknown field root.tls")
        issuer = work / "dashboard-certs/client-ca.pem"
        shutil.copy(DATA / "tls_channel_test_client_ca.pem", issuer)
        assert "client_chain=verified" in validate(value)
        shutil.copy(DATA / "tls_channel_test_ca.pem", issuer)
        assert "distinct" in validate(value, 78)
        issuer.unlink()
        prepare(work, role, "consumer")
        validate(value, 78)
        prepare(work, role, "dashboard")
        check(value, 0, "--check-config", "--database", "test.sqlite3")
        assert not (work / "test.sqlite3").exists()
        database = work / "legacy.sqlite3"
        connection = sqlite3.connect(database)
        connection.execute("CREATE TABLE legacy (id INTEGER)")
        connection.close()
        original = database.read_bytes()
        check(value, 0, "--check-config", "--database", database)
        assert "back up" in check(value, 78, "--database", database)
        assert database.read_bytes() == original
    elif role == "node":
        tiny = dict(value["udp"], rx_bytes_per_second=100, rx_max_burst_bytes=1)
        assert "Warning: udp.rx_max_burst_bytes" in validate(dict(value, udp=tiny))
        cert = value.pop("certificate")
        check(value, 0, "--check-cluster-config")
        value["certificate"] = cert
        validate(dict(value, certificate=dict(cert, ca_file=cert["server_ca_file"])), 78)
        validate(dict(value, control=dict(value["control"], address="invalid")), 78)
        assert validate(dict(value, tls={}), 78).strip().endswith("Unknown configuration field: root.tls")
        validate(dict(value, tcp=dict(value["tcp"], port=value["control"]["port"])), 78)
        cert["server_ca_file"], cert["ca_file"] = cert["ca_file"], cert["server_ca_file"]
        assert "swapped" in validate(value, 78)
    elif role == "agent":
        value = examples["agent.dashboard.example.json"]
        prepare(work, role, "producer")
        wrong = dict(value["certificate"], private_key=str(DATA / "tls_channel_test_dashboard.key"))
        validate(dict(value, certificate=wrong), 78)
        policy = work / value["certificate"]["revoked_file"]
        policy.unlink()
        assert "revoked_file" in validate(value, 78)
        policy.write_text('{"version":2,"version":1,"disabled_ids":[],"revoked_fingerprints":[]}')
        assert "Duplicate JSON key" in validate(value, 78)
        policy.write_text('{"version":1,"disabled_ids":["a","a"],"revoked_fingerprints":[]}')
        assert "Duplicate" in validate(value, 78)
        shutil.copy(DATA / "revoked.json", policy)
        prepare(work, role, "consumer")
        assert "Consumer credential" in validate(value, 78)
        value = examples["agent.consumer.example.json"]
        forward, = value["forwards"]
        validate(dict(value, forwards=[forward, dict(forward, listen_address="0.0.0.0")]), 78)
        validate(dict(value, forwards=[dict(forward, listen_address="bad")]), 78)
        validate(dict(value, forwards=[dict(forward, listen_address="0.0.0.0"), dict(forward, listen_address="::1")]))
        ca = value["certificate"]
        swapped = dict(ca, ca_file=ca["business_ca_file"], business_ca_file=ca["ca_file"])
        assert "swapped" in validate(dict(value, certificate=swapped), 78)
        prepare(work, role, "producer")
        assert "Producer credential" in validate(value, 78)
    elif role == "proxy":
        unknown = validate(dict(value, proxy={"auth_file": "old"}), 78)
        assert unknown.strip().endswith("Unknown configuration field: proxy.auth_file")


if __name__ == "__main__":
    for name, executable in zip(("node", "agent", "proxy"), sys.argv[1:4]):
        with tempfile.TemporaryDirectory() as directory:
            exercise(Path(directory), name, [str(Path(executable).resolve())])
    if "--dashboard" in sys.argv:
        with tempfile.TemporaryDirectory() as directory:
            exercise(Path(directory), "dashboard", [sys.executable, ROOT / "dashboard/dashboard.py"])
