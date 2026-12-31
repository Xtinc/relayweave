"""Wire, identity and package rules shared by Dashboard and the standalone Deploy Deb."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import secrets
import shutil
import socket
import stat
import struct
import subprocess
import tempfile
from pathlib import Path

PROTOCOL = 1
DEPLOY_VERSION = "1.0"
SERVICE = "deploy.master"
SOCKET = "/run/relayweave-dashboard/deploy.sock"
MAX_JSON = 512 * 1024
MAX_BYTES = 1024**3
BLOCK = 128 * 1024
STEPS = {
    "prepare": "all",
    "confirm": None,
    "upgrade": "all",
    "verify": "all",
}
ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}")
NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._+-]{0,159}")
HASH = re.compile("[0-9a-f]{64}")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def encode(obj):
    return json.dumps(obj, allow_nan=False, sort_keys=True, separators=(",", ":")).encode()


def decode(data):
    def unique(items):
        obj = dict(items)
        require(len(obj) == len(items), "duplicate field")
        return obj

    obj = json.loads(data, object_pairs_hook=unique)
    require(isinstance(obj, dict), "expected object")
    return obj


def regular(path):
    require(stat.S_ISREG(path.lstat().st_mode), f"not a regular file: {path.name}")
    return path


def sync_dir(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def prune_packages(root, keep=()):
    """Only remove unreferenced package directories in our private cache."""
    for entry in root.iterdir():
        if (
            HASH.fullmatch(entry.name)
            and entry.name not in keep
            and not entry.is_symlink()
            and entry.is_dir()
        ):
            shutil.rmtree(entry)


def atomic(path, data, meta=None):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(data)
            f.flush()
            if meta:
                os.fchown(f.fileno(), meta["uid"], meta["gid"])
                os.fchmod(f.fileno(), meta["mode"])
            os.fsync(f.fileno())
            os.replace(tmp, path)
            sync_dir(path.parent)
        finally:
            tmp.unlink(missing_ok=True)


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as src:
        for block in iter(lambda: src.read(BLOCK), b""):
            h.update(block)
    return h.hexdigest()


def openssl(*args, data=None):
    result = subprocess.run(
        ["openssl", *args],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=12,
        check=False,
    )
    require(result.returncode == 0, f"OpenSSL {args[0]} failed")
    return result.stdout


def verify_signature(key, message, signature):
    with tempfile.TemporaryDirectory() as tmp:
        sig = Path(tmp) / "signature"
        sig.write_bytes(signature)
        openssl("dgst", "-sha256", "-verify", key, "-signature", sig, data=message)


def certificate(ca, pem, node):
    # The trust anchor is always local. Intermediates from the peer are untrusted.
    parts = re.findall(rb"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", pem, re.S)
    require(1 <= len(parts) <= 6 and len(pem) <= 65536, "invalid certificate chain")
    with tempfile.TemporaryDirectory() as tmp:
        leaf = Path(tmp) / "leaf"
        leaf.write_bytes(parts[0])
        args = ["verify", "-no-CApath", "-no-CAstore", "-CAfile", ca, "-purpose", "sslclient"]
        if len(parts) > 1:
            chain = Path(tmp) / "intermediates"
            chain.write_bytes(b"\n".join(parts[1:]))
            args.extend(["-untrusted", chain])
        openssl(*args, leaf)
        subject = openssl(
            "x509", "-in", leaf, "-noout", "-subject", "-nameopt", "sep_multiline,sname,esc_ctrl,esc_msb"
        ).decode()
        names = re.findall(r"^\s*CN\s*=\s*(.*)$", subject, re.M)
        require(names == [node] and "+" not in subject and ID.fullmatch(node), "Node CN mismatch")
        eku = openssl("x509", "-in", leaf, "-noout", "-ext", "extendedKeyUsage")
        require(b"TLS Web Client Authentication" in eku, "Node certificate lacks clientAuth")
        require(
            b"CA:TRUE" not in openssl("x509", "-in", leaf, "-noout", "-ext", "basicConstraints"),
            "expected leaf certificate",
        )
        return openssl("x509", "-in", leaf, "-pubkey", "-noout")


def node_identity(config):
    obj = decode(config.read_bytes())
    node = obj["cluster"]["node_id"]
    require(ID.fullmatch(node), "invalid node ID")
    cert = obj["certificate"]
    pem, key, ca = [config.parent / cert[k] for k in ("certificate_chain", "private_key", "server_ca_file")]
    chain = pem.read_bytes()
    pub = certificate(ca, chain, node)
    require(openssl("pkey", "-in", key, "-pubout", data=b"") == pub, "Node key mismatch")
    return node, obj["cluster"]["role"], chain, key


def context(nonce, node):
    require(len(nonce) == 32 and ID.fullmatch(node), "invalid challenge")
    return (
        b"relayweave/deploy.master/auth\0" + struct.pack("!I32sH", PROTOCOL, nonce, len(node)) + node.encode()
    )


def prove(key, nonce, node):
    signature = openssl("dgst", "-sha256", "-sign", key, data=context(nonce, node))
    return base64.b64encode(signature).decode()


def authenticate(ca, node, nonce, proof):
    pub = certificate(ca, proof["chain"].encode("ascii"), node)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "public.pem"
        path.write_bytes(pub)
        verify_signature(path, context(nonce, node), base64.b64decode(proof["signature"], validate=True))


def peer_uid(writer):
    sock = writer.get_extra_info("socket")
    return struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))[1]


async def send(writer, obj):
    data = encode(obj)
    require(0 < len(data) <= MAX_JSON, "message too large")
    writer.write(struct.pack("!I", len(data)) + data)
    await writer.drain()


async def receive(reader):
    (size,) = struct.unpack("!I", await reader.readexactly(4))
    require(0 < size <= MAX_JSON, "invalid frame size")
    return decode(await reader.readexactly(size))


async def challenge(reader, writer, ca, master, local, uid=0):
    hello = await receive(reader)
    node = hello["node_id"]
    require(
        type(hello["protocol_version"]) is int
        and hello["protocol_version"] == PROTOCOL
        and hello["deploy_version"] == DEPLOY_VERSION,
        "unsupported Deploy protocol/version",
    )
    require(ID.fullmatch(node) and ID.fullmatch(hello["arch"]), "invalid host")
    require(local == (node == master), "wrong Deploy endpoint")
    if local:
        require(peer_uid(writer) == uid, "unexpected local UID")
    else:
        nonce = secrets.token_bytes(32)
        await send(writer, {"nonce": nonce.hex(), "protocol_version": PROTOCOL})
        proof = await receive(reader)
        await asyncio.to_thread(authenticate, ca, node, nonce, proof)
    return hello


def manifest(folder):
    require(not folder.is_symlink(), "unsafe release directory")
    data = regular(folder / "manifest.json").read_bytes()
    require(len(data) <= MAX_JSON // 2, "oversized manifest")
    obj = decode(data)
    require(
        type(obj.get("schema_version")) is int
        and obj["schema_version"] == 1
        and type(obj.get("protocol_version")) is int
        and obj["protocol_version"] == PROTOCOL,
        "unsupported manifest",
    )
    require(
        NAME.fullmatch(obj["version"])
        and isinstance(obj["from_versions"], list)
        and obj["from_versions"]
        and all(NAME.fullmatch(v) for v in obj["from_versions"]),
        "invalid release version",
    )
    require([s["id"] for s in obj["workflow"]] == list(STEPS), "unexpected workflow")
    files = {}
    for row in obj["files"]:
        name = row["path"]
        require(
            NAME.fullmatch(name) and name not in files and name != "manifest.json",
            "unsafe or duplicate file",
        )
        require(
            type(row["size"]) is int and 0 < row["size"] <= MAX_BYTES and HASH.fullmatch(row["sha256"]),
            "invalid file metadata",
        )
        if "component" in row:
            require(
                row["component"] in ("agent", "node", "dashboard") and ID.fullmatch(row["arch"]),
                "invalid package",
            )
        files[name] = row
    require(len(files) <= 128 and sum(f["size"] for f in files.values()) <= MAX_BYTES, "oversized bundle")
    for step in obj["workflow"]:
        op = step["id"]
        require(step.get("target") == STEPS[op], "invalid step target")
        if op != "confirm":
            require("component" not in files[step["script"]], "bad entrypoint")
        require(step.get("mode") == ("disconnect" if op == "upgrade" else None), "invalid mode")
    require("component" not in files[obj["rollback"]], "invalid rollback")
    return obj, hashlib.sha256(data).hexdigest()


def selected(obj, arch, role):
    result = {f["path"]: f for f in obj["files"] if "component" not in f}
    for component in ("node", "agent", "dashboard") if role == "master" else ("node", "agent"):
        rows = [
            f
            for f in obj["files"]
            if f.get("component") == component and f["arch"] == ("all" if component == "dashboard" else arch)
        ]
        require(len(rows) == 1, f"missing/duplicate {component} for {arch}")
        result[rows[0]["path"]] = rows[0]
    return result


def check_files(folder, files, *, entry=None, scripts_only=False):
    if entry is None:
        require(
            {p.name for p in folder.iterdir()} == set(files) | {"manifest.json"},
            "incomplete or unexpected files",
        )
    for name in files if entry is None else (entry,):
        path = regular(folder / name)
        row = files[name]
        require(path.stat().st_size == row["size"], f"corrupt file: {name}")
        if not scripts_only or "component" not in row:
            require(digest(path) == row["sha256"], f"corrupt file: {name}")


def deb_fields(path):
    output = subprocess.check_output(
        ["dpkg-deb", "-f", path, "Package", "Version", "Architecture", "Installed-Size"],
        text=True,
        timeout=30,
    )
    return dict(line.split(": ", 1) for line in output.splitlines())


def check_deb(path, component, version, arch):
    fields = deb_fields(path)
    require(
        fields["Package"] == "relayweave-" + component
        and fields["Version"] == version
        and fields["Architecture"] == ("all" if component == "dashboard" else arch),
        "Deb does not match inventory",
    )
    # In particular, neither upgrade nor downgrade packages may own the live revocation lists.
    listing = subprocess.check_output(["dpkg-deb", "-c", path], text=True, timeout=90)
    for line in listing.splitlines():
        entry = line.split(maxsplit=5)[-1]
        if entry.startswith("./etc/") and not line.startswith("d"):
            require(
                line.startswith("-") and entry == f"./etc/relayweave/{component}.json",
                "unexpected configuration in Deb",
            )
    return int(fields["Installed-Size"]) * 1024
