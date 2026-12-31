"""Local package and systemd checks shared by release jobs and manual recovery."""

from pathlib import Path
import os
import subprocess

import deploy_shared as wire
from deploy_shared import require

SYSTEM = Path("/etc/systemd/system")


def run(*args, timeout=90):
    return subprocess.check_output(
        args,
        timeout=timeout,
        text=True,
        stdin=subprocess.DEVNULL,
        env={**os.environ, "LC_ALL": "C", "DEBIAN_FRONTEND": "noninteractive", "NEEDRESTART_MODE": "l"},
    ).strip()


def unit(component):
    return "relayweave-" + component


def prop(component, name):
    return run("systemctl", "show", unit(component), "--property=" + name, "--value")


def installed(component):
    version, status = run("dpkg-query", "-W", "-f=${Version} ${db:Status-Status}", unit(component)).split()
    require(status == "installed", f"{component}: incomplete installation ({status})")
    return version


def validate(component, version, path):
    # 1.1.0 only provided a Node cluster validator.
    if version.split("-")[0] == "1.1.0":
        if component == "node":
            run(unit(component), "--check-cluster-config", path)
        else:
            wire.decode(wire.regular(path).read_bytes())
    else:
        run(unit(component), "--check-config", path)


def protect(component, root, enabled):
    marker = root / ("hold-" + component)
    directory = SYSTEM / (unit(component) + ".service.d")
    dropin = directory / "90-deployment.conf"
    rule = f"[Unit]\nConditionPathExists=!{marker}\n".encode()
    require(not directory.is_symlink(), "unsafe systemd override directory")
    if enabled:
        require(not dropin.exists() or wire.regular(dropin).read_bytes() == rule, "existing systemd override")
        created = not directory.exists()
        directory.mkdir(exist_ok=True)
        if not marker.exists():
            wire.atomic(marker, b"created" if created else b"hold")
        wire.atomic(dropin, rule)
        run("systemctl", "daemon-reload")
    elif marker.exists():
        if dropin.exists() and wire.regular(dropin).read_bytes() == rule:
            dropin.unlink()
            if marker.read_bytes() == b"created" and not any(directory.iterdir()):
                directory.rmdir()
            run("systemctl", "daemon-reload")
        marker.unlink()
        wire.sync_dir(root)


def start(component, root):
    protect(component, root, False)
    try:
        run("systemctl", "start", unit(component))
        require(prop(component, "ActiveState") == "active", f"{component}: failed to start")
    except Exception:
        protect(component, root, True)
        raise
