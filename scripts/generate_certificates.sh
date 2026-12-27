#!/usr/bin/env bash
set -euo pipefail
umask 077
export LC_ALL=C

die() { echo "$*" >&2; exit 1; }
ask() {
    if [[ -n "$manifest" ]]; then
        ((${#answers[@]} > index)) || die "Incomplete manifest"
        REPLY=${answers[index++]}
        return
    fi
    read -r -p "$1: " REPLY || die "End of input; cancelled."
    REPLY=${REPLY:-${2:-}}
}
yes_no() {
    while true; do
        ask "$1 [y/N]" n
        case "$REPLY" in
        y|Y) return 0 ;;
        n|N) return 1 ;;
        *) echo "Please enter y or n." >&2 ;;
        esac
    done
}
read_days() {
    while true; do
        ask "$1 [$2]" "$2"
        [[ "$REPLY" =~ ^[1-9][0-9]{0,4}$ ]] && ((REPLY <= 36500)) && return
        invalid "Please enter an integer from 1 to 36500."
    done
}
read_password() {
    local name=$1 confirmation
    [[ -z "${!name:-}" ]] || return 0
    [[ -z "$manifest" ]] || die "Manifest signing requires $name in the environment."
    while true; do
        read -r -s -p "$2: " REPLY || die "End of input; cancelled."
        echo >&2
        [[ -n "$REPLY" ]] || continue
        if [[ "$mode" == 1 ]]; then
            read -r -s -p "Confirm password: " confirmation || die "End of input; cancelled."
            echo >&2
            [[ "$REPLY" == "$confirmation" ]] || { echo "Passwords do not match." >&2; continue; }
        fi
        printf -v "$name" '%s' "$REPLY"
        return
    done
}

node_sans() {
    python3 - "$1" <<'PYTHON'
import ipaddress, re, sys

label = re.compile(r"[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
names = []
for host in sys.argv[1].split(","):
    if ":" in host or re.fullmatch(r"[0-9.]+", host):
        try:
            if "%" in host:
                sys.exit(1)
            names.append("IP:" + str(ipaddress.ip_address(host)))
        except ValueError:
            sys.exit(1)
    elif len(host) <= 253 and all(label.fullmatch(part) for part in host.split(".")):
        names.append("DNS:" + host.lower())
    else:
        sys.exit(1)
if len(names) != len(set(names)):
    sys.exit(1)
print(",".join(names))
PYTHON
}

backup_gpg() {
    gpg --no-options --homedir "$work_dir/gnupg" --batch --no-autostart \
        --no-symkey-cache --s2k-count 65011712 --pinentry-mode loopback \
        --passphrase-fd 3 "$@" 3<<< "$PROXY_SERVER_CA_PASSWORD"
}

check_pair() {
    openssl x509 -in "$1" -pubkey -noout > cert-public.pem
    openssl pkey -in "$2" -passin "${3:-pass:}" -pubout > key-public.pem
    cmp -s cert-public.pem key-public.pem || die "Certificate and private key do not match: $1"
}
new_key() {
    local -a options=()
    [[ $# == 1 ]] || options=(-aes-256-cbc -pass "env:$2")
    openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 \
        "${options[@]}" -out "$1" 2>keygen.log || { cat keygen.log >&2; die "Failed to generate private key."; }
}
sign_leaf() {
    local kind=$1 name=$2 purpose=$3 san=$4 days=$5
    local key=$kind.key certificate=$kind.pem ca=$kind-ca password=PROXY_${kind^^}_CA_PASSWORD
    new_key "$key"
    openssl req -new -sha256 -batch -key "$key" -out leaf.csr -subj "/CN=$name"
    cat >leaf.ext <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=$purpose
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid,issuer
subjectAltName=$san
EOF
    openssl x509 -in "$ca.pem" -checkend "$((days * 86400))" -noout ||
        die "CA expires too soon; shorten the new certificate validity."
    openssl x509 -req -in leaf.csr -CA "$ca.pem" -CAkey "$ca.key" \
        -passin "env:$password" -set_serial "0x$(openssl rand -hex 16)" \
        -days "$days" -sha256 -extfile leaf.ext -out "$certificate"
    check_pair "$certificate" "$key"
    openssl verify -CAfile "$ca.pem" -purpose sslclient "$certificate"
    chmod 644 "$certificate"
}

ca_files=(server-ca.pem server-ca.key client-ca.pem client-ca.key issued.json)
invalid() {
    [[ -z "$manifest" ]] || die "$1"
    echo "$1" >&2
}
ledger_summary() {
    python3 - "$1" "$2" "$inspect" <<'PYTHON'
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import json, pathlib, re, sys

records = json.loads(pathlib.Path(sys.argv[1]).read_text())
if not isinstance(records, list):
    sys.exit("Invalid issued.json")
known = {}
now = datetime.now(timezone.utc)
print("issued.json records client issuance history only; excludes Nodes and does not reflect revocation status.")
for row in records:
    device, role = row["id"], row["role"]
    if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", device)
            or role not in ("consumer", "producer", "agent", "dashboard")
            or known.setdefault(device.lower(), (device, role)) != (device, role)
            or not re.fullmatch("[0-9a-f]{64}", row["fingerprint"])):
        sys.exit("Invalid or conflicting issued.json entry")
    expires = parsedate_to_datetime(row["not_after"])
    days = (expires - now).days
    if not sys.argv[2] or (expires - now).total_seconds() <= int(sys.argv[2]) * 86400:
        print(f"{device} role={role} days={days} expires={expires.isoformat()} sha256={row['fingerprint']}")
print(f"{len(records)} certificates, {len(known)} devices")
if not sys.argv[3]:
    with open("known", "w") as out:
        for device, role in known.values():
            print(device, role, file=out)
PYTHON
}
declare -A ca_expiry=()
check_authorities() {
    for kind in server client; do
        password="PROXY_${kind^^}_CA_PASSWORD"
        check_pair "$kind-ca.pem" "$kind-ca.key" "env:$password"
        [[ "$(openssl x509 -in "$kind-ca.pem" -noout -ext basicConstraints)" == *CA:TRUE* ]] ||
            die "$kind-ca.pem is not a CA certificate."
        openssl verify -check_ss_sig -CAfile "$kind-ca.pem" "$kind-ca.pem"
        expiry=$(openssl x509 -in "$kind-ca.pem" -enddate -noout)
        ca_expiry[$kind]=$(date -d "${expiry#notAfter=}" +%s)
        echo "$kind CA remaining days: $(((ca_expiry[$kind] - EPOCHSECONDS) / 86400))"
    done
}

manifest=
inspect=
filter=
mode=2
backup=
if [[ $# == 2 && $1 == --manifest ]]; then
    manifest=$(realpath -- "$2")
    plan=$(python3 - "$manifest" <<'PYTHON'
import json, sys

def fields(obj, allowed, required=()):
    if not isinstance(obj, dict) or obj.keys() - set(allowed) or set(required) - obj.keys():
        sys.exit("Unexpected or missing manifest field")

def string(value):
    if not isinstance(value, str) or not value or any(c in value for c in "\r\n\0"):
        sys.exit("Expected nonempty single-line string")
    return value

def days(value):
    if type(value) is not int:
        sys.exit("Expected integer validity in days")
    return value

with open(sys.argv[1]) as source:
    spec = json.load(source)
fields(spec, ("output", "backup", "ca_days", "node_days", "nodes", "devices"), ("output",))
if "backup" in spec and "ca_days" in spec:
    sys.exit("Cannot change CA validity during reuse")
if not all(isinstance(spec.get(k, []), list) for k in ("nodes", "devices")):
    sys.exit("Expected nodes and devices arrays")
if "backup" in spec:
    print("2")
    print(string(spec["backup"]))
else:
    print("1")
print(string(spec["output"]))
if "backup" not in spec:
    print(days(spec.get("ca_days", 3650)))
print(days(spec.get("node_days", 365)))
for node in spec.get("nodes", []):
    fields(node, ("id", "sans"), ("id", "sans"))
    if not isinstance(node["sans"], list) or not node["sans"] or any("," in string(v) for v in node["sans"]):
        sys.exit("Expected a list of individual SANs")
    print(string(node["id"]))
    print(",".join(node["sans"]))
print()
for device in spec.get("devices", []):
    fields(device, ("id", "role", "days"), ("id", "role"))
    print(string(device["id"]))
    print(string(device["role"]))
    print(days(device.get("days", 365)))
print()
print("y")
PYTHON
    )
    mapfile -t answers <<< "$plan"
    index=0
elif [[ $# -ge 2 && $1 == --inspect ]]; then
    inspect=$(realpath -- "$2")
    shift 2
    if (( $# )); then
        [[ $# == 2 && $1 == --days && $2 =~ ^[0-9]{1,5}$ ]] || die "Expected --days N"
        filter=$2
    fi
elif (( $# )); then
    echo "Usage: bash $0 [--manifest FILE | --inspect issued.json|ca-backup.tar.gz.gpg [--days N]]"
    [[ $# == 1 && $1 == --help ]] && exit 0
    exit 2
fi
required_tools=(python3)
if [[ -z "$inspect" ]]; then
    required_tools+=(openssl tar zip gpg date sort)
elif [[ "$inspect" != *.json ]]; then
    required_tools+=(tar gpg sort)
fi
for tool in "${required_tools[@]}"; do
    command -v "$tool" >/dev/null || die "Required command not found: $tool"
done

if [[ -z "$inspect" ]]; then
    while true; do
        ask "1) Create new CAs  2) Reuse a CA backup [1]" 1
        [[ "$REPLY" == 1 || "$REPLY" == 2 ]] && break
    done
    mode=$REPLY
    if [[ "$mode" == 2 ]]; then
        ask "Path to latest offline ca-backup.tar.gz.gpg"
        [[ -f "$REPLY" ]] || die "CA backup not found."
        backup=$(realpath -- "$REPLY")
    fi
    default_output="./relayweave-certificates-$(date +%Y%m%d-%H%M%S)"
    ask "Output directory (must not exist)[$default_output]" "$default_output"
    output_dir=$(realpath -ms -- "$REPLY")
    [[ ! -e "$output_dir" && ! -L "$output_dir" ]] || die "Refusing to overwrite existing output directory: $output_dir"
    if [[ "$mode" == 1 ]]; then
        read_days "CA validity in days" 3650
        ca_days=$REPLY
    fi
    parent=$(dirname -- "$output_dir")
    mkdir -p -- "$parent"
elif [[ "$inspect" == *.json ]]; then
    ledger_summary "$inspect" "$filter"
    exit 0
else
    parent=${TMPDIR:-/tmp}
    backup=$inspect
fi
work_dir=$(mktemp -d "$parent/.generate-certificates.XXXXXX")
cleanup() {
    unset PROXY_SERVER_CA_PASSWORD PROXY_CLIENT_CA_PASSWORD
    rm -rf -- "$work_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cd "$work_dir"
mkdir gnupg
declare -A history=()
if [[ "$mode" == 2 ]]; then
    read_password PROXY_SERVER_CA_PASSWORD "Server CA password"
    export PROXY_SERVER_CA_PASSWORD
    backup_gpg --output ca-backup.tar.gz --decrypt "$backup" || die "Cannot decrypt CA backup."
    backup=ca-backup.tar.gz
    members=$(tar -tzf "$backup") || die "Cannot read CA backup."
    [[ "$(printf '%s\n' "$members" | LC_ALL=C sort)" == "$(printf '%s\n' "${ca_files[@]}" | LC_ALL=C sort)" ]] ||
        die "Unexpected CA backup contents."
    types=$(tar -tvzf "$backup") || die "Cannot read CA backup."
    while IFS= read -r entry; do
        [[ "$entry" == -* ]] || die "CA backup must contain only regular files."
    done <<< "$types"
    if [[ -n "$inspect" ]]; then
        tar -xOzf "$backup" issued.json > issued.json
        ledger_summary issued.json "$filter"
        exit 0
    fi
    tar -xzf "$backup" --no-same-owner --no-same-permissions
    read_password PROXY_CLIENT_CA_PASSWORD "Client CA password"
    export PROXY_CLIENT_CA_PASSWORD
    check_authorities
    echo "Certificates expiring within 30 days (including expired):"
    ledger_summary issued.json 30
    while read -r id role; do
        history[${id,,}]="$id $role"
    done < known
else
    echo '[]' > issued.json
fi
valid_lifetime() {
    if [[ "$mode" == 1 ]]; then
        (( $2 < ca_days ))
    else
        (( EPOCHSECONDS + $2 * 86400 < ca_expiry[$1] ))
    fi
}
read_days "Node certificate validity in days" 365
leaf_days=$REPLY

id_pattern='^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'
declare -A nodes=()
while true; do
    ask "Node ID (leave blank to finish)"
    [[ -n "$REPLY" ]] || break
    node_id=$REPLY
    [[ "$node_id" != all && "$node_id" =~ $id_pattern ]] || { invalid "Invalid Node ID."; continue; }
    [[ ! -v 'nodes[${node_id,,}]' ]] || { invalid "Duplicate Node ID."; continue; }
    ask "IP addresses/DNS names for $node_id (comma-separated, include 127.0.0.1 for local Dashboard access)"
    if ! sans=$(node_sans "$REPLY"); then
        invalid "Invalid or duplicate addresses; add this Node again."
        continue
    fi
    while (( ! ${#nodes[@]} )) && ! valid_lifetime server "$leaf_days"; do
        invalid "CA expires too soon; shorten the new certificate validity."
        read_days "Node certificate validity in days" 365
        leaf_days=$REPLY
    done
    nodes[${node_id,,}]="$node_id $sans"
done

declare -A clients=()
while true; do
    ask "Device ID (leave blank to finish)"
    [[ -n "$REPLY" ]] || break
    id=$REPLY
    [[ "$id" =~ $id_pattern ]] || { invalid "Invalid device ID."; continue; }
    [[ ! -v 'clients[${id,,}]' ]] || { invalid "Duplicate device ID."; continue; }
    ask "Role (consumer/producer/agent/dashboard)"
    role=$REPLY
    case "$role" in
    consumer|producer|agent|dashboard) ;;
    *) { invalid "Invalid device role."; continue; } ;;
    esac
    if [[ -v 'history[${id,,}]' && "${history[${id,,}]}" != "$id $role" ]]; then
        invalid "Conflicting spelling or role for $id"
        continue
    fi
    read_days "Certificate validity for $id in days" 365
    if ! valid_lifetime client "$REPLY"; then
        invalid "CA expires too soon; shorten the new certificate validity."
        continue
    fi
    clients[${id,,}]="$id $role $REPLY"
done
((${#nodes[@]} + ${#clients[@]})) || die "No identities requested."
echo "Output: $output_dir"
for node in "${nodes[@]}"; do
    echo "Node (id SAN): $node ($leaf_days days)"
done
for client in "${clients[@]}"; do
    echo "Device (id role days): $client"
done
echo "Each device receives a NEW key. Reissuing an ID does not revoke earlier certificates."
yes_no "Proceed with generation?" || exit 0
if [[ "$mode" == 1 ]]; then
    read_password PROXY_SERVER_CA_PASSWORD "Server CA password"
    read_password PROXY_CLIENT_CA_PASSWORD "Client CA password"
    export PROXY_SERVER_CA_PASSWORD PROXY_CLIENT_CA_PASSWORD
    for kind in server client; do
        password="PROXY_${kind^^}_CA_PASSWORD"
        new_key "$kind-ca.key" "$password"
        openssl req -x509 -new -sha256 -batch -key "$kind-ca.key" -passin "env:$password" \
            -days "$ca_days" -out "$kind-ca.pem" -subj "/CN=Proxy ${kind^} CA" \
            -addext "basicConstraints=critical,CA:TRUE" \
            -addext "keyUsage=critical,keyCertSign,cRLSign" -addext "subjectKeyIdentifier=hash"
    done
    check_authorities
fi
mkdir -p packages/private packages/deploy
chmod 644 server-ca.pem client-ca.pem
for node in "${nodes[@]}"; do
    read -r node_id sans <<< "$node"
    sign_leaf server "$node_id" serverAuth,clientAuth "$sans" "$leaf_days"
    IFS=, read -r -a names <<< "$sans"
    for name in "${names[@]}"; do
        verify_option=-verify_hostname
        [[ "$name" != IP:* ]] || verify_option=-verify_ip
        openssl verify -CAfile server-ca.pem -purpose sslserver "$verify_option" "${name#*:}" server.pem
    done
    zip -q "packages/deploy/node-$node_id.zip" server.pem server.key server-ca.pem client-ca.pem
done
for client in "${clients[@]}"; do
    read -r id role days <<< "$client"
    purpose=clientAuth
    if [[ "$role" == agent || "$role" == producer ]]; then
        purpose+=,serverAuth
    fi
    sign_leaf client "$id" "$purpose" "URI:urn:relayweave:$role:$id" "$days"
    if [[ "$purpose" == *,serverAuth ]]; then
        openssl verify -CAfile client-ca.pem -purpose sslserver client.pem
    fi
    if [[ "$role" == dashboard ]]; then
        zip -q "packages/deploy/dashboard-$id.zip" client.pem client.key server-ca.pem
    else
        zip -q "packages/deploy/agent-$id.zip" client.pem client.key server-ca.pem client-ca.pem
    fi
    openssl x509 -in client.pem -noout -serial -dates -sha256 -fingerprint > "$id.details"
done
python3 - "${clients[@]}" <<'PYTHON'
import json, pathlib, sys

ledger = pathlib.Path("issued.json")
records = json.loads(ledger.read_text())
for client in sys.argv[1:]:
    device, role, _ = client.split()
    serial, start, end, digest = [line.split("=", 1)[1] for line in
                                  pathlib.Path(device + ".details").read_text().splitlines()]
    records.append(dict(id=device, role=role, serial=serial, not_before=start, not_after=end,
                        fingerprint=digest.replace(":", "").lower()))
ledger.write_text(json.dumps(records, indent=2) + "\n")
PYTHON
cp issued.json packages/private/
tar -czf - -- "${ca_files[@]}" | backup_gpg --symmetric --cipher-algo AES256 \
    --output packages/private/ca-backup.tar.gz.gpg
chmod 600 packages/deploy/*.zip packages/private/ca-backup.tar.gz.gpg
mv -Tn -- packages "$output_dir"
[[ ! -d packages ]] || die "Output directory was created by another process; refusing to overwrite: $output_dir"
echo "Certificates generated and verified: $output_dir"
echo "Distribute only the appropriate ZIP from deploy/."
echo "Keep private/ca-backup.tar.gz.gpg offline. The outer archive uses the Server CA password."
