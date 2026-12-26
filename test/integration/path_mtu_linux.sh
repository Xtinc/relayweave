#!/usr/bin/env bash
# Run only inside a fresh network namespace. No host network changes or external endpoints.
set -euo pipefail
build=$(realpath "${1:-build}")
exec unshare --user --map-root-user --net bash -se -- "$build" <<'NS'
set -euo pipefail
build=$1
ip link set lo up
ip link set lo mtu 1300
"$build/test/tools/test_icmp" 127.0.0.1 2 | grep -Fx 'PMTU = 1300'
ctest --test-dir "$build" -R '^((udp|dtls)_relay_integration|relay_paths)$' --output-on-failure
ip link set lo mtu 1500
ethtool -K lo tso off gso off gro off
nft -f - <<'RULES'
table ip path_test {
    chain input {
        type filter hook input priority 0;
        ip protocol icmp ip length > 1300 counter drop
    }
}
RULES
limit_relay_packets() {
    nft add rule ip path_test input ip protocol tcp ip length \> "$1" counter drop
    for field in saddr daddr; do
        nft add rule ip path_test input ip protocol udp ip "$field" 127.0.0.3 ip length \> "$1" counter drop
    done
}
limit_relay_packets 1300
# Large probes time out independently of both the small quality echo and the confirmed lower bound.
quality=$(timeout 6 "$build/test/tools/test_icmp" 127.0.0.1 4)
printf '%s\n' "$quality"
grep -Fq '4 packets transmitted, 4 received, 0.0% packet loss' <<<"$quality"
grep -Fxq 'PMTU = 1300' <<<"$quality"
before=$(nft list table ip path_test | awk '/ip protocol icmp/ {print $(NF-3)}')
ctest --test-dir "$build" -R '^(udp|dtls)_relay_integration$' --output-on-failure
report=$(nft list table ip path_test)
printf '%s\n' "$report"
after=$(awk '/ip protocol icmp/ {print $(NF-3)}' <<<"$report")
[[ "$before" -gt 0 && "$after" -gt "$before" ]]
# A single cold batch serves three waiters. Count its maximum-size request before the drop.
nft insert rule ip path_test input ip protocol icmp ip length \> 1100 counter drop
nft insert rule ip path_test input icmp type echo-request ip length 1500 counter
nft insert rule ip path_test input icmp type echo-request ip length 40 counter
tc qdisc add dev lo root netem delay 50ms
"$build/test/route/test_probe_integration" --cold-path
tc qdisc del dev lo root
report=$(nft list table ip path_test)
grep -Eq 'ip length 40 counter packets 1 bytes' <<<"$report"
grep -Eq 'ip length 1500 counter packets 1 bytes' <<<"$report"
# With no Echo replies, the very first TLS connection and relay datagrams must fit in 576 bytes.
nft add rule ip path_test input ip protocol icmp counter drop
limit_relay_packets 576
"$build/test/route/test_probe_integration" --silent-path
ctest --test-dir "$build" -R '^(udp|dtls)_relay_integration$' --output-on-failure
report=$(nft list table ip path_test)
printf '%s\n' "$report"
grep -Eq 'ip protocol icmp counter packets [1-9]' <<<"$report"
# Blocking all small echoes must prevent any additional large requests.
grep -Eq 'ip length 1500 counter packets 1 bytes' <<<"$report"
if grep -Eq 'ip protocol (tcp|udp) .*counter packets [1-9]' <<<"$report"; then
    echo "oversize relay traffic" >&2
    exit 1
fi
NS
