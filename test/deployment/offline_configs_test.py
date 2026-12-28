"""Schema associations and offline cross-instance consistency with actual test leaves."""
import importlib.util
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "test/data"
CHECKER = ROOT / "scripts/check_cluster_configs.py"


class SchemaTest(unittest.TestCase):
    @unittest.skipUnless(importlib.util.find_spec("jsonschema"), "install python3-jsonschema")
    def test_all_examples(self):
        from jsonschema import Draft7Validator, FormatChecker

        associations = json.loads((ROOT / ".vscode/settings.json").read_text())["json.schemas"]
        self.assertTrue({"agent", "node", "dashboard", "proxy"} <= {Path(item["url"]).name.split(".")[0] for item in associations})
        for item in associations:
            schema = ROOT / item["url"]
            role = schema.name.split(".")[0]
            self.assertIn(f"/**/{role}.json", item["fileMatch"])
            self.assertIn(f"/**/{role}.*.example.json", item["fileMatch"])
            definition = json.loads(schema.read_text())
            Draft7Validator.check_schema(definition)
            validate = Draft7Validator(definition, format_checker=FormatChecker())
            examples = list((ROOT / "examples").glob(f"{role}*.example.json"))
            if role == "dashboard":
                examples.append(ROOT / "examples/agent.example.json")
            self.assertTrue(examples)
            for path in examples:
                with self.subTest(path=path):
                    config = json.loads(path.read_text())
                    self.assertNotIn("$schema", config)
                    validate.validate(config)
                    self.assertFalse(validate.is_valid(dict(config, bogus=True)))


@unittest.skipUnless(importlib.util.find_spec("cryptography"), "install python3-cryptography")
class CrossConfigTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)

        def fixture(name, file, leaf):
            values = json.loads((ROOT / file).read_text())
            values["certificate"]["certificate_chain"] = str(DATA / f"tls_channel_test_{leaf}.pem")
            self.configs[name] = values
            return values

        self.configs = {}
        self.master = fixture("master", "examples/node.example.json", "server")
        self.master["control"]["dashboard_admin_id"] = "test-dashboard"
        self.slave = fixture("slave", "examples/node.slave.example.json", "server")
        self.slave["cluster"]["address"] = "localhost"
        self.dashboard = fixture("dashboard", "examples/dashboard.example.json", "dashboard")
        self.producer = fixture("producer", "examples/agent.producer.example.json", "producer")
        self.consumer = fixture("consumer", "examples/agent.consumer.example.json", "consumer")
        self.producer["services"][0]["allowed_peer_ids"] = ["test-consumer"]
        self.consumer["forwards"][0]["peer_id"] = "test-producer"

    def run_check(self, *markers, policies=False):
        args = ["--check-revocations"] if policies else []
        for name, config in self.configs.items():
            file = self.work / f"{name}.json"
            file.write_text(json.dumps(config))
            role = {"master": "node", "slave": "node", "dashboard": "dashboard"}.get(name, "agent")
            args.extend(["--" + role, ("remote=" if name == "slave" else "") + str(file)])
        before = {path: path.read_bytes() for path in self.work.iterdir()}
        result = subprocess.run([sys.executable, CHECKER, *args], capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 78 if markers else 0, result.stderr)
        for marker in markers:
            self.assertIn(marker, result.stderr)
        self.assertEqual(before, {path: path.read_bytes() for path in self.work.iterdir()})

        return result

    def test_entry_san(self):
        self.slave["cluster"]["address"] = "no-match.example"
        self.consumer["server"]["host"] = "127.0.0.2"
        self.consumer["certificate"]["server_name"] = "localhost"
        self.run_check("cluster.address", "127.0.0.2 missing")
        self.slave["cluster"]["address"] = "127.0.0.1"
        self.consumer["server"]["host"] = "behind-nat.example"
        self.assertIn("cannot uniquely match", self.run_check().stderr)

    def test_policy_versions(self):
        master = self.work / "revoked.json"
        producer = self.work / "agent-revoked.json"
        data = dict(version=5, disabled_ids=["a", "b"], revoked_fingerprints=["a" * 64])
        master.write_text(json.dumps(dict(data, revoked_devices={"a"*64: "a"})))
        producer.write_text(json.dumps(dict(data, disabled_ids=["b", "a"])))
        self.run_check(policies=True)
        producer.write_text(json.dumps(dict(data, version=3)))
        self.assertIn("needs synchronization", self.run_check(policies=True).stderr)
        producer.write_text(json.dumps(dict(data, version=8)))
        self.run_check("ahead of Master", policies=True)
        producer.write_text(json.dumps(dict(data, revoked_fingerprints=[])))
        self.run_check("different rules", policies=True)
        producer.unlink()
        self.run_check("agent-revoked.json", policies=True)
        self.run_check()

    def test_consistency(self):
        self.run_check()
        self.slave["cluster"]["udp_port"] += 1
        self.producer["certificate"]["revoked_file"] = "revoked.json"
        self.consumer["forwards"][0]["peer_id"] = "incorrect"
        del self.producer["services"][0]["allowed_peer_ids"]
        self.run_check("cluster.udp_port", "share revoked_file", "peer_id", "not authorized")

    def test_duplicate_node_id(self):
        self.slave["cluster"]["node_id"] = self.master["cluster"]["node_id"]
        self.run_check("duplicate cluster.node_id", "master.json", "slave.json")

    def test_slave_control_port(self):
        self.slave["cluster"]["control_port"] += 1
        self.run_check("cluster.control_port", "slave.json")
        del self.configs["master"], self.configs["dashboard"]
        self.run_check()

    def test_service_and_authorization(self):
        self.producer["services"][0]["allowed_peer_ids"] = []
        self.run_check("not authorized")
        self.consumer["forwards"][0]["protocol"] = "dtls"
        self.run_check("protocol mismatch")
        self.consumer["forwards"][0]["service"] = "absent"
        self.run_check("no Producer")

    def test_service_name_reused_on_another_node(self):
        other = deepcopy(self.producer)
        other["server"]["host"] = "192.0.2.5"
        other["certificate"]["revoked_file"] = "other.json"
        other["certificate"]["certificate_chain"] = str(DATA / "tls_channel_test_client.pem")
        other["services"][0]["protocol"] = "dtls"
        self.configs["other"] = other
        self.run_check()
        other["services"][0]["protocol"] = "tls"
        self.run_check("peer_id")

    def test_dashboard(self):
        self.dashboard["server"]["host"] = "192.0.2.5"
        self.run_check("loopback", "Master SAN")
        self.dashboard["server"]["host"] = "127.0.0.1"
        self.dashboard["certificate"]["server_name"] = "not-covered.example"
        self.run_check("Master SAN")
        self.master["control"]["dashboard_admin_id"] = "another"
        self.run_check("dashboard_admin_id")


if __name__ == "__main__":
    unittest.main()
