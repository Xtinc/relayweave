#!/usr/bin/env python3
"""Compare already preflighted configurations and public leaf certificates offline."""

import argparse
from dataclasses import dataclass
from functools import cached_property
import ipaddress
import json
from pathlib import Path
import sys

from cryptography import x509


def read_json(path):
    def unique_fields(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"{path}: Duplicate JSON key {key!r}")
            result[key] = value
        return result

    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_fields)


@dataclass
class Instance:
    host: str
    path: Path
    config: dict

    @classmethod
    def read(cls, argument):
        host, separator, filename = argument.partition("=")
        if not separator or "/" in host or "\\" in host:
            host, filename = "local", argument
        path = Path(filename).absolute()
        return cls(host, path, read_json(path))

    @cached_property
    def san(self):
        path = self.path.parent / self.config["certificate"]["certificate_chain"]
        leaf = x509.load_pem_x509_certificate(path.read_bytes())
        return leaf.extensions.get_extension_for_class(x509.SubjectAlternativeName).value

    def identity(self):
        uri, = self.san.get_values_for_type(x509.UniformResourceIdentifier)
        _, role, device = uri.rsplit(":", 2)
        return role, device

    def policy(self):
        name = self.config["certificate"].get("revoked_file", self.path.name + ".revoked.json")
        return (self.path.parent / name).resolve()

    def __str__(self):
        return f"{self.host}={self.path}"


def check_agents(agents, errors):
    published = {}
    consumers = []
    for instance in agents:
        role, device = instance.identity()
        for service in instance.config.get("services", []):
            name = service["name"]
            published.setdefault(name, {}).setdefault(service["protocol"], []).append((service, device))
        for forward in instance.config.get("forwards", []):
            consumers.append((instance, forward, role, device))

    for instance, forward, role, device in consumers:
        name = forward["service"]
        protocol = forward["protocol"]
        context = f"{instance}: {name}/{protocol}"
        if name not in published:
            errors.append(f"{context}: no Producer")
            continue
        if protocol not in published[name]:
            errors.append(f"{context}: protocol mismatch, published as {', '.join(sorted(published[name]))}")
            continue
        if protocol not in ("tls", "dtls"):
            continue
        # Names are unique per Node. Check every possible discovery result for this protocol.
        for service, producer in published[name][protocol]:
            if forward["peer_id"] != producer:
                errors.append(f"{context}: peer_id does not match Producer certificate {producer}")
            allowed = service.get("allowed_peer_ids")
            permitted = device in allowed if allowed is not None else role == "agent"
            if not permitted:
                errors.append(f"{context}: device {device} is not authorized by {producer}")


def matches_san(names, name):
    try:
        return ipaddress.ip_address(name) in names.get_values_for_type(x509.IPAddress)
    except ValueError:
        dns = name.encode("idna").decode("ascii").lower().rstrip(".")
        for pattern in names.get_values_for_type(x509.DNSName):
            pattern = pattern.lower().rstrip(".")
            if dns == pattern or (pattern.startswith("*.") and pattern.count(".") >= 2
                                  and dns.partition(".")[2] == pattern[2:]):
                return True
        return False


def check_dashboards(master, dashboards, errors):
    control = master.config["control"]
    admin = control.get("dashboard_admin_id")
    readers = []
    for instance in dashboards:
        _, device = instance.identity()
        if admin != device:
            readers.append(instance)
            print(f"{instance}: {device} is read-only")
            continue
        server = instance.config["server"]
        host = server["host"]
        address = "127.0.0.1" if host.lower() == "localhost" else host
        try:
            local = ipaddress.IPv4Address(address).is_loopback
        except ValueError:
            local = False
        if (instance.host != master.host or not local or server["port"] != control["port"]
                or control["address"] not in ("0.0.0.0", address)):
            errors.append(f"{instance}: Dashboard admin requires a local loopback connection to Master control")

        name = instance.config["certificate"].get("server_name") or host
        if not matches_san(master.san, name):
            errors.append(f"{instance}: {name} missing from Master SAN")
    if admin and dashboards and len(readers) == len(dashboards):
        errors.append(f"{master}: dashboard_admin_id does not match a supplied Dashboard certificate")
    return readers


def check_entries(nodes, clients, errors, *, dashboard=False):
    for client in clients:
        server = client.config["server"]
        host = server["host"]
        address = "127.0.0.1" if host.lower() == "localhost" else host
        try:
            local = ipaddress.ip_address(address).is_loopback
        except ValueError:
            local = False
        # Only infer direct listeners. An advertised address can be behind NAT.
        candidates = []
        for node in nodes:
            control = node.config["control"]
            if control["port"] != server["port"]:
                continue
            if local:
                if node.host == client.host and control["address"] in ("0.0.0.0", address):
                    candidates.append(node)
            elif address == control["address"] and address != "0.0.0.0":
                candidates.append(node)
        if len(candidates) != 1:
            print(f"Warning: {client}: cannot uniquely match {host}:{server['port']} to a Node. "
                  "Check the TLS name with --verify-host.", file=sys.stderr)
            continue
        node = candidates[0]
        # Agent server_name only sets SNI. Dashboard can override the verification name.
        name = client.config["certificate"].get("server_name") if dashboard else None
        if not matches_san(node.san, name or host):
            errors.append(f"{client}: {name or host} missing from {node} SAN")


def check_policies(master, instances, errors):
    def snapshot(instance):
        data = read_json(instance.policy())
        return data["version"], set(data["disabled_ids"]), set(data["revoked_fingerprints"])

    reference = snapshot(master)
    for instance in instances:
        if instance is master:
            continue
        if ("revoked_file" not in instance.config["certificate"] and "cluster" not in instance.config
                and not instance.config.get("services") and not instance.policy().exists()):
            continue
        current = snapshot(instance)
        context = f"{instance}: revocation version {current[0]} (Master {reference[0]})"
        if current[0] > reference[0]:
            errors.append(f"{context} is ahead of Master")
        elif current[0] < reference[0]:
            print(f"Warning: {context} needs synchronization", file=sys.stderr)
        elif current != reference:
            errors.append(f"{context} has different rules at the same version")


def check(nodes, agents, dashboards, check_revocations=False):
    errors = []
    policies = {}
    for instance in nodes + agents:
        path = instance.policy()
        key = (instance.host, path)
        if path.is_file():
            info = path.stat()
            key = (instance.host, info.st_dev, info.st_ino)
        if key in policies:
            errors.append(f"{instance} and {policies[key]} share revoked_file {path}")
        policies[key] = instance

    masters = [node for node in nodes if node.config["cluster"]["role"] == "master"]
    if len(masters) > 1 or (dashboards and not masters):
        errors.append("Supply exactly one Master for Dashboard checks and one cluster per run")
    if check_revocations:
        if len(masters) != 1:
            errors.append("--check-revocations requires one Master")
        else:
            check_policies(masters[0], nodes + agents, errors)
    if nodes:
        check_entries(nodes, agents, errors)
        reference = (masters or nodes)[0].config["cluster"]
        node_ids = {}
        for node in nodes:
            cluster = node.config["cluster"]
            node_id = cluster["node_id"]
            if node_id in node_ids:
                errors.append(f"{node} and {node_ids[node_id]}: duplicate cluster.node_id {node_id}")
            else:
                node_ids[node_id] = node
            if len(masters) == 1 and cluster["role"] == "slave":
                if cluster["control_port"] != reference["control_port"]:
                    errors.append(f"{node}: cluster.control_port differs from Master {reference['node_id']}")
                if not matches_san(masters[0].san, cluster["address"]):
                    errors.append(f"{node}: cluster.address {cluster['address']} missing from Master SAN")
            for key in ("tcp_port", "udp_port"):
                if cluster[key] != reference[key]:
                    errors.append(f"{node}: cluster.{key} differs from {reference['node_id']}")
    if dashboards and len(masters) == 1:
        readers = check_dashboards(masters[0], dashboards, errors)
        check_entries(nodes, readers, errors, dashboard=True)
    check_agents(agents, errors)
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("node", "agent", "dashboard"):
        parser.add_argument("--" + name, action="append", default=[], metavar="[HOST=]FILE",
                            help="repeat per instance, default host group is local")
    parser.add_argument("--check-revocations", action="store_true",
                        help="compare local revocation files with the supplied Master (read only)")
    args = parser.parse_args()
    if not (args.node or args.agent or args.dashboard):
        parser.error("supply at least one configuration")
    try:
        groups = [[Instance.read(arg) for arg in group] for group in (args.node, args.agent, args.dashboard)]
        errors = check(*groups, check_revocations=args.check_revocations)
    except (OSError, TypeError, AttributeError, ValueError, KeyError, x509.ExtensionNotFound, x509.DuplicateExtension) as exc:
        errors = [f"Cannot compare inputs: {exc}. Run each component with --check-config first."]
    for error in errors:
        print(error, file=sys.stderr)
    if errors:
        return 78
    print("Cross-check passed for supplied instances. Run --check-config separately for local trust and policy checks.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
