#!/usr/bin/env bash
set -euo pipefail
umask 077
export LC_ALL=C

die() { echo "$*" >&2; exit 1; }
ask() {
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
        echo "Please enter an integer from 1 to 36500." >&2
    done
}
read_password() {
    local name=$1 confirmation
    [[ -z "${!name:-}" ]] || return 0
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

if [[ $# -gt 0 ]]; then
    echo "Usage: bash $0"
    echo "Interactively generate Node, Agent and Dashboard certificate bundles and an offline CA backup; supports CA reuse and renewal."
    [[ $# == 1 && "$1" == --help ]] && exit 0
    exit 2
fi
for tool in openssl tar zip gpg date sort python3; do
    command -v "$tool" >/dev/null || die "Required command not found: $tool"
done

while true; do
    ask "1) Create new CAs  2) Reuse a CA backup [1]" 1
    [[ "$REPLY" == 1 || "$REPLY" == 2 ]] && break
done
mode=$REPLY
backup=
if [[ "$mode" == 2 ]]; then
    ask "Path to latest offline ca-backup.tar.gz.gpg"
    [[ -f "$REPLY" ]] || die "CA backup not found."
    backup=$(realpath -- "$REPLY")
fi
default_output="./relayweave-certificates-$(date +%Y%m%d-%H%M%S)"
ask "Output directory (must not exist)[$default_output]" "$default_output"
output_dir=$(realpath -ms -- "$REPLY")
[[ ! -e "$output_dir" && ! -L "$output_dir" ]] || die "Refusing to overwrite existing output directory: $output_dir"
ca_days=3650
if [[ "$mode" == 1 ]]; then
    read_days "CA validity in days" 3650
    ca_days=$REPLY
fi
read_days "Node certificate validity in days" 365
leaf_days=$REPLY

id_pattern='^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'
declare -A nodes=()
while true; do
    ask "Node ID (leave blank to finish)"
    [[ -n "$REPLY" ]] || break
    node_id=$REPLY
    [[ "$node_id" != all && "$node_id" =~ $id_pattern ]] || { echo "Invalid Node ID." >&2; continue; }
    [[ ! -v 'nodes[${node_id,,}]' ]] || { echo "Duplicate Node ID." >&2; continue; }
    ask "IP addresses/DNS names for $node_id (comma-separated, include 127.0.0.1 for local Dashboard access)"
    if ! sans=$(node_sans "$REPLY"); then
        echo "Invalid or duplicate addresses; add this Node again." >&2
        continue
    fi
    nodes[${node_id,,}]="$node_id $sans"
done

declare -A clients=()
while true; do
    ask "Device ID (leave blank to finish)"
    [[ -n "$REPLY" ]] || break
    id=$REPLY
    [[ "$id" =~ $id_pattern ]] || die "Invalid device ID."
    [[ ! -v 'clients[${id,,}]' ]] || die "Duplicate device ID."
    ask "Role (consumer/producer/agent/dashboard)"
    role=$REPLY
    case "$role" in
    consumer|producer|agent|dashboard) ;;
    *) die "Invalid device role." ;;
    esac
    read_days "Certificate validity for $id in days" 365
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
mkdir -p -- "$(dirname -- "$output_dir")"
work_dir=$(mktemp -d "$(dirname -- "$output_dir")/.generate-certificates.XXXXXX")
cleanup() {
    unset PROXY_SERVER_CA_PASSWORD PROXY_CLIENT_CA_PASSWORD
    rm -rf -- "$work_dir"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
read_password PROXY_SERVER_CA_PASSWORD "Server CA password"
read_password PROXY_CLIENT_CA_PASSWORD "Client CA password"
export PROXY_SERVER_CA_PASSWORD PROXY_CLIENT_CA_PASSWORD
cd "$work_dir"
mkdir gnupg
# Reuse the Server CA passphrase for the outer archive. Never put it in argv.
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
    openssl x509 -in "$ca.pem" -checkend "$((days * 86400))" -noout ||
        die "CA expires too soon; shorten the new certificate validity."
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
    openssl x509 -req -in leaf.csr -CA "$ca.pem" -CAkey "$ca.key" \
        -passin "env:$password" -set_serial "0x$(openssl rand -hex 16)" \
        -days "$days" -sha256 -extfile leaf.ext -out "$certificate"
    check_pair "$certificate" "$key"
    openssl verify -CAfile "$ca.pem" -purpose sslclient "$certificate"
    chmod 644 "$certificate"
}

ca_files=(server-ca.pem server-ca.key client-ca.pem client-ca.key issued.json)
if [[ "$mode" == 2 ]]; then
    backup_gpg --output ca-backup.tar.gz --decrypt "$backup" || die "Cannot decrypt CA backup."
    backup=ca-backup.tar.gz
    members=$(tar -tzf "$backup") || die "Cannot read CA backup."
    [[ "$(printf '%s\n' "$members" | LC_ALL=C sort)" == "$(printf '%s\n' "${ca_files[@]}" | LC_ALL=C sort)" ]] ||
        die "Unexpected CA backup contents."
    types=$(tar -tvzf "$backup") || die "Cannot read CA backup."
    while IFS= read -r entry; do
        [[ "$entry" == -* ]] || die "CA backup must contain only regular files."
    done <<< "$types"
    tar -xzf "$backup" --no-same-owner --no-same-permissions
else
    echo '[]' > issued.json
    for kind in server client; do
        password="PROXY_${kind^^}_CA_PASSWORD"
        new_key "$kind-ca.key" "$password"
        openssl req -x509 -new -sha256 -batch -key "$kind-ca.key" -passin "env:$password" \
            -days "$ca_days" -out "$kind-ca.pem" -subj "/CN=Proxy ${kind^} CA" \
            -addext "basicConstraints=critical,CA:TRUE" \
            -addext "keyUsage=critical,keyCertSign,cRLSign" -addext "subjectKeyIdentifier=hash"
    done
fi
for kind in server client; do
    password="PROXY_${kind^^}_CA_PASSWORD"
    check_pair "$kind-ca.pem" "$kind-ca.key" "env:$password"
    [[ "$(openssl x509 -in "$kind-ca.pem" -noout -ext basicConstraints)" == *CA:TRUE* ]] ||
        die "$kind-ca.pem is not a CA certificate."
    openssl verify -check_ss_sig -CAfile "$kind-ca.pem" "$kind-ca.pem"
done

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
known = {row["id"].lower(): (row["id"], row["role"]) for row in records}
for client in sys.argv[1:]:
    device, role, _ = client.split()
    if known.get(device.lower(), (device, role)) != (device, role):
        sys.exit(f"Conflicting spelling or role for {device}")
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
