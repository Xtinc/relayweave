#!/usr/bin/env bash
set -euo pipefail
umask 077

program_name=${0##*/}
role=
case "$program_name" in
relayweave-provision-node) role=node ;;
relayweave-provision-agent) role=agent ;;
relayweave-provision-dashboard) role=dashboard ;;
relayweave-provision-proxy) role=proxy ;;
esac
die() { echo "$*" >&2; exit 1; }
usage() {
    local prefix=$program_name
    [[ -n "$role" ]] || prefix+=" <node|agent|proxy|dashboard>"
    echo "Usage: $prefix <operation> [options]" >&2
    echo "  --install-certs FILE [--cert-dir DEST] [--dry-run]  Install or update a ZIP bundle" >&2
    echo "  --install-certs FILE --config FILE [--verify-certs] [--start|--restart]" >&2
    echo "  With --config or installed configuration: --init-revoked (NEW cluster, empty policy) or --revoked-file TRUSTED_FILE" >&2
    echo "  --remove-certs [--cert-dir DEST] [--dry-run]        Back up and remove certificates" >&2
    echo "  --config FILE [--cert-dir SOURCE] [--start|--restart] [--dry-run]" >&2
    echo "  --cert-dir is the destination for ZIP/removal and the source for unpacked files." >&2
    echo "  Configuration deployments always run the component's --check-config before writing." >&2
    echo "  --restart restarts active services only. --start enables and starts the service." >&2
    echo "  --verify-certs [--verify-host HOST]...             Additional checks using system openssl" >&2
    exit "${1:-2}"
}

if [[ -z "$role" ]]; then
    case "${1:-}" in
    node|agent|proxy|dashboard) role=$1; shift ;;
    -h|--help) usage 0 ;;
    *) usage ;;
    esac
fi
cert_dir=
config_file=
archive=
policy_source=
policy_destination=
policy_path=
certificate_action=
service_action=none
dry_run=false
verify_certs=false
verify_hosts=()
while [[ $# -gt 0 ]]; do
    case "$1" in
    --cert-dir|--config|--verify-host|--install-certs)
        [[ $# -ge 2 && -n "$2" ]] || usage
        case "$1" in
        --cert-dir) cert_dir=$2 ;;
        --config) config_file=$2 ;;
        --verify-host) verify_hosts+=("$2"); verify_certs=true ;;
        --install-certs)
            [[ -z "$certificate_action" ]] || usage
            certificate_action=install
            archive=$2
            ;;
        esac
        shift 2
        ;;
    --init-revoked|--revoked-file)
        [[ -z "$policy_source" ]] || usage
        if [[ "$1" == --init-revoked ]]; then
            policy_source=init
        else
            [[ $# -ge 2 && -f "$2" ]] || usage
            policy_source=$(realpath -- "$2")
            shift
        fi
        shift
        ;;
    --remove-certs)
        [[ -z "$certificate_action" ]] || usage
        certificate_action=remove
        shift
        ;;
    --start|--restart)
        [[ "$service_action" == none ]] || usage
        service_action=${1#--}
        shift
        ;;
    --dry-run) dry_run=true; shift ;;
    --verify-certs) verify_certs=true; shift ;;
    -h|--help) usage 0 ;;
    *) usage ;;
    esac
done
if [[ -n "$certificate_action" ]]; then
    [[ "$role" == node || "$role" == agent || "$role" == dashboard ]] || usage
    [[ "$certificate_action" != remove || -z "$config_file" ]] || usage
fi
destination_config=/etc/relayweave/$role.json
deploy_config=false
snapshot=
[[ -z "$policy_source" || ( "$certificate_action" != remove && ( "$role" == node || "$role" == agent ) ) ]] || usage
if [[ -n "$config_file" ]]; then
    deploy_config=true
elif [[ -n "$policy_source" || ( "$certificate_action" == install && "$service_action" != none ) ]]; then
    config_file=$destination_config
else
    [[ -n "$certificate_action" && "$service_action" == none ]] || usage
fi
if [[ -n "$config_file" ]]; then
    [[ -s "$config_file" ]] || die "Configuration file does not exist or is empty: $config_file"
fi
[[ "$role" == node || ${#verify_hosts[@]} == 0 ]] ||
    die "--verify-host applies only to RelayNode certificates."
[[ "$verify_certs" == false || ( "$role" != proxy && "$certificate_action" != remove ) ]] ||
    die "--verify-certs applies only to certificate installation or deployment."

deployed_files=()
destination_cert_dir=/etc/relayweave/certs
service_name=relayweave-$role.service
file_group=root
config_mode=0644
cert_dir_mode=0755
key_mode=0600
case "$role" in
node) deployed_files=(server-ca.pem client-ca.pem server.pem server.key); identity=server ;;
agent|dashboard)
    deployed_files=(server-ca.pem client.pem client.key)
    identity=client
    [[ "$role" != agent ]] || deployed_files+=(client-ca.pem)
    if [[ "$role" == dashboard ]]; then
        destination_cert_dir=/etc/relayweave/dashboard-certs
        file_group=relayweave-dashboard
        config_mode=0640
        cert_dir_mode=0750
        key_mode=0640
    fi
    ;;
proxy) [[ -z "$cert_dir" ]] || die "--cert-dir does not apply to RelayWeave Proxy." ;;
esac

work_dir=$(mktemp -d)
staging_dir=
policy_temp=
backup_dir=
destinations=()
sources=()
modes=()
rollback_count=0
cleanup() {
    local status=$? i destination
    trap - EXIT INT TERM
    set +e
    if ((rollback_count > 0)); then
        for ((i=rollback_count-1; i>=0; i--)); do
            destination=${destinations[$i]}
            if [[ -n "$backup_dir" && -f "$backup_dir/${destination##*/}" ]]; then
                cp -p -- "$backup_dir/${destination##*/}" "$destination" ||
                    echo "Restore failed; restore this file from backup: $destination" >&2
            else
                rm -f -- "$destination"
            fi
        done
        echo "File commit failed. Attempted rollback. Verify files before restarting. Backup: ${backup_dir:-none}" >&2
    fi
    [[ -z "$policy_temp" ]] || rm -f -- "$policy_temp"
    rm -rf -- "$work_dir"
    [[ -z "$staging_dir" ]] || rm -rf -- "$staging_dir"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

reject_links() {
    local path=$1
    while [[ "$path" != / && "$path" != . ]]; do
        [[ ! -L "$path" ]] || die "Refusing symbolic link destination: $path"
        path=$(dirname -- "$path")
    done
}
check_certificate() {
    local certificate=$1 purpose=$2 start end now
    start=$(openssl x509 -in "$certificate" -noout -startdate)
    end=$(openssl x509 -in "$certificate" -noout -enddate)
    start=$(date -d "${start#notBefore=}" +%s)
    end=$(date -d "${end#notAfter=}" +%s)
    now=$(date +%s)
    ((start <= now && now < end)) || die "Certificate is expired or not yet valid: $certificate"
    [[ "$(openssl x509 -in "$certificate" -purpose -noout)" == *"$purpose : Yes"* ]] ||
        die "Unsuitable certificate purpose: $certificate"
}
node_identity() {
    local subject pattern='(^|,)CN=([A-Za-z0-9][A-Za-z0-9._-]{0,63})(,|$)'
    subject=$(openssl x509 -in "$1" -noout -subject -nameopt RFC2253)
    subject=${subject#subject=}
    [[ "$subject" =~ $pattern ]] || die "Cannot read Node certificate identity: $1"
    echo "${BASH_REMATCH[2]}"
}

config_source=$config_file
cert_source=${archive:-$cert_dir}
policy_input=$policy_source
if [[ -n "$certificate_action" ]]; then
    destination_cert_dir=${cert_dir:-$destination_cert_dir}
fi
if [[ -n "$config_file" ]]; then
    command -v "relayweave-$role" >/dev/null || die "Install relayweave-$role for --check-config first."
    cp -- "$config_file" "$work_dir/config.input"
    config_file=$work_dir/config.input
    snapshot=$work_dir
    if [[ "$policy_source" == init ]]; then
        echo "NEW cluster only: initializing an EMPTY revocation list. No device or fingerprint is denied." >&2
        policy_source=$work_dir/initial.json
        printf '%s\n' '{"version":1,"disabled_ids":[],"revoked_fingerprints":[]}' > "$policy_source"
    fi
    if [[ -z "$certificate_action" && -z "$cert_dir" ]]; then
        deployed_files=()
    fi
fi
# Keep the spelling until links have been checked; realpath would hide them.
if ((${#deployed_files[@]})); then
    destination_cert_dir=$(realpath -ms -- "$destination_cert_dir")
    reject_links "$destination_cert_dir"
fi
if [[ "$certificate_action" == install ]]; then
    [[ -f "$archive" ]] || die "Certificate bundle not found: $archive"
    cp -- "$archive" "$work_dir/input"
    archive=$work_dir/input
    command -v unzip >/dev/null || die "ZIP certificate bundles require unzip."
    members=$(unzip -Z -1 "$archive") || die "Cannot read certificate bundle."
    types=$(unzip -Z -l "$archive" '*') || die "Cannot read certificate bundle."
    [[ "$(printf '%s\n' "$members" | LC_ALL=C sort)" == "$(printf '%s\n' "${deployed_files[@]}" | LC_ALL=C sort)" ]] ||
        die "Unexpected bundle contents; only the certificates and private key required by $role are allowed."
    while IFS= read -r entry; do
        [[ "$entry" == -* ]] || die "Certificate bundle must contain only regular files."
    done <<< "$types"
    cert_dir=$work_dir/certs
    mkdir "$cert_dir"
    for file in "${deployed_files[@]}"; do
        # Write only to fixed names, never to paths supplied by the archive.
        (ulimit -f 1024; unzip -p -P '' "$archive" "$file") > "$cert_dir/$file" ||
            die "Cannot extract certificate file: $file"
    done
fi

if [[ "$certificate_action" != remove && ${#deployed_files[@]} -gt 0 ]]; then
    [[ -d "$cert_dir" ]] || die "Certificate directory does not exist: $cert_dir"
    cert_dir=$(realpath -- "$cert_dir")
    for file in "${deployed_files[@]}"; do
        [[ -s "$cert_dir/$file" && -f "$cert_dir/$file" ]] ||
            die "Required certificate file does not exist or is empty: $cert_dir/$file"
    done
    if [[ -z "$certificate_action" ]]; then
        # Preflight and commit the same private copy. Never modify the source directory.
        mkdir "$work_dir/certs"
        for file in "${deployed_files[@]}"; do
            cp -- "$cert_dir/$file" "$work_dir/certs/$file"
        done
        if [[ "$role" == dashboard && -f "$cert_dir/client-ca.pem" ]]; then
            cp -- "$cert_dir/client-ca.pem" "$work_dir/certs/client-ca.pem"
        fi
        cert_dir=$work_dir/certs
    fi
fi

# Standalone bundles may be installed before the configuration exists.
verify_bundle() {
    local private_key_file=$cert_dir/$identity.key
    check_certificate "$cert_dir/server-ca.pem" "SSL server CA"
    if [[ "$role" == node ]]; then
        check_certificate "$cert_dir/client-ca.pem" "SSL client CA"
        if ((${#verify_hosts[@]} == 0)); then
            openssl verify -CAfile "$cert_dir/server-ca.pem" -purpose sslserver "$certificate_file"
        fi
        openssl verify -CAfile "$cert_dir/server-ca.pem" -purpose sslclient "$certificate_file"
    else
        if [[ -f "$cert_dir/client-ca.pem" ]]; then
            openssl verify -CAfile "$cert_dir/client-ca.pem" -purpose sslclient "$certificate_file"
        else
            # Dashboard bundles omit the client CA.
            check_certificate "$certificate_file" "SSL client"
        fi
        san=$(openssl x509 -in "$certificate_file" -noout -ext subjectAltName)
        pattern='^[[:space:]]*URI:urn:relayweave:(consumer|producer|agent|dashboard):[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'
        [[ "${san#*$'\n'}" =~ $pattern ]] || die "Invalid device SAN URI."
        client_role=${BASH_REMATCH[1]}
        if [[ "$role" == dashboard ]]; then
            [[ "$client_role" == dashboard ]] || die "Expected Dashboard certificate."
        else
            [[ "$client_role" != dashboard ]] || die "Expected Agent certificate."
            if [[ "$client_role" != consumer ]]; then
                openssl verify -CAfile "$cert_dir/client-ca.pem" -purpose sslserver "$certificate_file"
            fi
        fi
    fi
    certificate_public_key=$(openssl x509 -in "$certificate_file" -pubkey -noout)
    private_public_key=$(openssl pkey -in "$private_key_file" -passin pass: -pubout)
    [[ "$certificate_public_key" == "$private_public_key" ]] ||
        die "Certificate and private key do not match: $certificate_file, $private_key_file"
}

other=client
[[ "$role" == node ]] || other=server
if [[ "$certificate_action" != remove && ${#deployed_files[@]} -gt 0 && -e "$destination_cert_dir/$other.pem" ]]; then
    for file in server-ca.pem client-ca.pem; do
        existing=$destination_cert_dir/$file
        [[ -f "$existing" && -f "$cert_dir/$file" ]] || continue
        cmp -s -- "$existing" "$cert_dir/$file" ||
            die "Shared CA mismatch: $existing. Coordinate CA rotation for both roles first."
    done
fi

policy_config=$config_file
if [[ "$certificate_action" == install && -z "$config_file" && -f "$destination_config" &&
      "$destination_cert_dir" == /etc/relayweave/certs ]]; then
    policy_config=$destination_config
fi
if [[ "$role" == proxy ]]; then
    # Proxy has no certificate or policy paths to rebase and needs no Python.
    preflight_file=$config_file
elif [[ -n "$snapshot" || ( -n "$policy_config" && ( "$role" == node || "$role" == agent ) ) ]]; then
    python3 - "$policy_config" "$destination_config" "$cert_dir" "$destination_cert_dir" \
        "$snapshot" "$policy_source" "$role" "$certificate_action" > "$work_dir/paths" <<'PYTHON'
import json, os, shutil, sys
from pathlib import Path

sys.tracebacklimit = 0
source, target = map(Path, sys.argv[1:3])
incoming, installed, snapshot, policy_source, role, action = sys.argv[3:]
base = target.parent

def policy_path(cert, path):
    entry = cert.get("revoked_file", path.name + ".revoked.json")
    return Path(os.path.abspath(base / entry))

other = base / ("agent.json" if role == "node" else "node.json")
has_other = role != "dashboard" and other.is_file()
if not snapshot and not has_other:
    sys.exit()

def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key {key!r}")
        result[key] = value
    return result

root = json.loads(source.read_text(), object_pairs_hook=unique_fields)
cert = root.get("certificate", {})
if role != "dashboard":
    policy = policy_path(cert, target)
    if has_other:
        try:
            peer_config = json.loads(other.read_text(), object_pairs_hook=unique_fields)
        except (OSError, ValueError) as error:
            if action != "install" or snapshot:
                raise
            print(f"Warning: cannot read {other}: {error}. Check that Node and Agent use distinct revocation file paths.",
                  file=sys.stderr)
            sys.exit()
        peer = policy_path(peer_config.get("certificate", {}), other)
        if policy.resolve() == peer.resolve() or (peer.exists() and policy.exists() and policy.samefile(peer)):
            sys.exit(f"Node and Agent must not share a revocation file: {policy}")
if not snapshot:
    sys.exit()

stage = Path(snapshot)
if incoming:
    identity = "server" if role == "node" else "client"
    files = {"ca_file": "client-ca.pem" if role == "node" else "server-ca.pem",
             "certificate_chain": identity + ".pem", "private_key": identity + ".key"}
    if role == "node":
        files["server_ca_file"] = "server-ca.pem"
        print("SAN candidates only (use --verify-host for actual TLS endpoints):",
              *(item.get("address") for item in root.get("network_ports", [])), file=sys.stderr)
    elif role == "agent":
        files["business_ca_file"] = "client-ca.pem"
    for field, filename in files.items():
        destination = Path(installed) / filename
        if os.path.abspath(base / cert.get(field, "")) != str(destination):
            sys.exit(f"certificate.{field} must refer to deployed {destination}")
        cert[field] = str(Path(incoming) / filename)
    if role == "dashboard" and (Path(installed) / "client-ca.pem").is_file():
        shutil.copyfile(Path(installed) / "client-ca.pem", Path(incoming) / "client-ca.pem")
else:
    for field in ("ca_file", "certificate_chain", "private_key", "server_ca_file", "business_ca_file"):
        if field in cert and isinstance(cert[field], str) and cert[field]:
            cert[field] = str(base / cert[field])

if policy_source:
    if ("revoked_file" not in cert
            or policy in (base / (name + ".json") for name in ("agent", "node", "dashboard", "proxy"))):
        sys.exit("Specify a dedicated certificate.revoked_file path")
    if os.path.lexists(policy):
        sys.exit(f"Refusing to overwrite existing revocation list: {policy}")
    if policy.parent != base and not policy.parent.is_dir():
        sys.exit(f"Create the revocation directory first: {policy.parent}")
    shutil.copyfile(policy_source, stage / "policy.input")
    cert["revoked_file"] = "policy.input"
elif role != "dashboard":
    if "revoked_file" in cert:
        cert["revoked_file"] = str(policy)
    elif policy.exists():
        shutil.copyfile(policy, stage / policy.name)
(stage / target.name).write_text(json.dumps(root))
print(policy if policy_source else "", cert.get("certificate_chain", ""), cert.get("server_ca_file", ""),
      policy if role != "dashboard" else "",
      sep="\0", end="\0")
PYTHON
    if [[ -n "$snapshot" ]]; then
        mapfile -d '' -t paths < "$work_dir/paths"
        policy_destination=${paths[0]}
        certificate_file=${paths[1]}
        server_ca=${paths[2]}
        policy_path=${paths[3]}
        preflight_file=$snapshot/$role.json
    fi
fi
if [[ -n "$snapshot" ]]; then
    "relayweave-$role" --check-config "$preflight_file" ||
        die "Staged preflight failed. Existing files and services are unchanged."
fi
if [[ "$verify_certs" == true ]]; then
    command -v openssl >/dev/null || die "--verify-certs requires the openssl command."
    if [[ -z "$snapshot" ]]; then
        certificate_file=$cert_dir/$identity.pem
        server_ca=$cert_dir/server-ca.pem
        verify_bundle
    fi
    if [[ "$role" == node ]]; then
        for host in "${verify_hosts[@]}"; do
            verify_option=-verify_hostname
            [[ "$host" != *:* && ! "$host" =~ ^[0-9.]+$ ]] || verify_option=-verify_ip
            openssl verify -CAfile "$server_ca" -untrusted "$certificate_file" -purpose sslserver \
                "$verify_option" "$host" "$certificate_file"
        done
        if [[ ${#deployed_files[@]} -gt 0 && -e "$destination_cert_dir/server.pem" ]]; then
            incoming_id=$(node_identity "$certificate_file")
            reject_links "$destination_cert_dir/server.pem"
            installed_id=$(node_identity "$destination_cert_dir/server.pem")
            [[ "$incoming_id" == "$installed_id" ]] || die "Node identity mismatch; refusing replacement."
        fi
    fi
    openssl x509 -in "$certificate_file" -noout -subject -dates -fingerprint -sha256 -ext subjectAltName
fi

if [[ "$deploy_config" == true ]]; then
    destinations+=("$destination_config")
    sources+=("$config_file")
    modes+=("$config_mode")
fi
for file in "${deployed_files[@]}"; do
    destination=$destination_cert_dir/$file
    if [[ "$certificate_action" == remove ]]; then
        if [[ "$file" == *-ca.pem && ( -e "$destination_cert_dir/$other.pem" ||
              -L "$destination_cert_dir/$other.pem" ) ]]; then
            echo "Keeping $file because the other role uses it."
            continue
        fi
        [[ -e "$destination" || -L "$destination" ]] || continue
    fi
    destinations+=("$destination")
    sources+=("$cert_dir/$file")
    mode=0644
    [[ "$file" != *.key ]] || mode=$key_mode
    modes+=("$mode")
done
if [[ -n "$policy_destination" ]]; then
    reject_links "$policy_destination"
fi
for destination in "${destinations[@]}"; do
    [[ "$policy_destination" != "$destination" ]] || die "Use a dedicated revocation path."
    reject_links "$destination"
    [[ ! -e "$destination" || -f "$destination" ]] || die "Destination is not a regular file: $destination"
done
echo "RelayWeave $role, action: ${certificate_action:-configuration and certificate deployment}"
if [[ -n "$snapshot" ]]; then
    if [[ "$deploy_config" == true ]]; then
        echo "  Configuration: $config_source -> $destination_config"
    else
        echo "  Using installed configuration: $destination_config"
    fi
    echo "  Component preflight: passed"
else
    echo "  Component preflight: skipped (standalone certificate operation)"
fi
if ((${#deployed_files[@]})); then
    [[ "$certificate_action" == remove ]] || echo "  Certificate source: $cert_source"
    echo "  Certificate target: $destination_cert_dir"
    if [[ "$role" != dashboard && -e "$destination_cert_dir/$other.pem" ]]; then
        echo "  Shared CA files: Node and Agent"
    fi
fi
if [[ -n "$policy_path" ]]; then
    echo "  Revocation file: $policy_path"
    case "$policy_input" in
    init) echo "  Policy: create empty list for NEW cluster" ;;
    "") echo "  Policy: keep existing policy or implicit cache" ;;
    *) echo "  Policy: import $policy_input" ;;
    esac
fi
case "$service_action" in
start) echo "  Service: enable and start" ;;
restart) echo "  Service: restart only if active" ;;
none) echo "  Service: unchanged" ;;
esac
for destination in "${destinations[@]}"; do
    if [[ -f "$destination" ]]; then
        echo "  Back up and ${certificate_action:-replace}: $destination"
    else
        echo "  Create: $destination"
    fi
done

if [[ "$dry_run" == true ]]; then
    echo "Dry run complete; no files or services were changed."
    exit 0
fi
if [[ ${#destinations[@]} == 0 && -z "$policy_destination" ]]; then
    echo "No certificates to remove."
    exit 0
fi
[[ $(id -u) == 0 ]] || die "Provisioning must run as root; use --dry-run to validate without installing."
if [[ ( "$deploy_config" == true || "$service_action" != none ) && ( "$role" == node || "$role" == agent ) ]]; then
    ambient=$(systemctl show "$service_name" --property=AmbientCapabilities --value)
    bounding=$(systemctl show "$service_name" --property=CapabilityBoundingSet --value)
    [[ " ${ambient,,} " == *" cap_net_raw "* && " ${bounding,,} " == *" cap_net_raw "* ]] ||
        die "$service_name must grant and retain CAP_NET_RAW."
fi
if [[ "$service_action" != none ]]; then
    command -v systemctl >/dev/null || die "systemctl is required for --start or --restart."
fi

if (( ${#destinations[@]} )) && [[ "$certificate_action" != remove ]]; then
    parent=$(dirname -- "${destinations[0]}")
    if [[ "$deploy_config" == true ]]; then
        install -d -m 0755 -- "$parent"
    fi
    if [[ ${#deployed_files[@]} -gt 0 ]]; then
        install -d -m "$cert_dir_mode" -o root -g "$file_group" -- "$destination_cert_dir"
    fi
    staging_dir=$(mktemp -d "$parent/.provision.XXXXXX")
    for i in "${!sources[@]}"; do
        install -m "${modes[$i]}" -o root -g "$file_group" -- "${sources[$i]}" "$staging_dir/$i"
    done
fi
for destination in "${destinations[@]}"; do
    if [[ -f "$destination" ]]; then
        if [[ -z "$backup_dir" ]]; then
            reject_links /var/backups/relayweave
            install -d -m 0700 /var/backups/relayweave
            backup_dir=$(mktemp -d "/var/backups/relayweave/$role-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")
        fi
        cp -p -- "$destination" "$backup_dir/"
    fi
done
for i in "${!destinations[@]}"; do
    rollback_count=$((i + 1))
    if [[ "$certificate_action" == remove ]]; then
        rm -- "${destinations[$i]}"
    else
        mv -f -- "$staging_dir/$i" "${destinations[$i]}"
    fi
done
if [[ -n "$policy_destination" ]]; then
    policy_temp=$(mktemp -- "$(dirname -- "$policy_destination")/.revoked.XXXXXX")
    cp -- "$snapshot/policy.input" "$policy_temp"
    ln -T -- "$policy_temp" "$policy_destination" ||
        die "Cannot create policy exclusively. Existing policy preserved."
fi
rollback_count=0
echo "Completed: ${certificate_action:-configuration and certificate deployment}"
[[ -z "$backup_dir" ]] || echo "Previous files backed up to: $backup_dir"
service_failed() {
    die "systemd action failed AFTER file commit. Files retained. Check systemctl status $service_name and journalctl -u $service_name. Restore manually if needed. Backup: ${backup_dir:-none}"
}
case "$service_action" in
start) systemctl enable --now "$service_name" || service_failed ;;
restart) systemctl try-restart "$service_name" || service_failed ;;
none)
    echo "Service state is unchanged. Run manually when ready: systemctl restart $service_name"
    ;;
esac
