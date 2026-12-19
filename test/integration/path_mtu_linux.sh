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
ctest --test-dir "$build" -R '^(udp_relay_integration|relay_paths)$' --output-on-failure
ip link set lo mtu 1500
ethtool -K lo tso off gso off gro off
nft -f - <<'RULES'
table ip path_test {
    chain input {
        type filter hook input priority 0;
        ip protocol icmp ip length > 1300 counter drop
        ip protocol tcp ip length > 1300 counter drop
        ip protocol udp ip saddr 127.0.0.3 ip length > 1300 counter drop
        ip protocol udp ip daddr 127.0.0.3 ip length > 1300 counter drop
    }
}
RULES
# The 1500-byte PMTU search is still timing out when the fourth quality sample arrives.
quality=$(timeout 6 "$build/test/tools/test_icmp" 127.0.0.1 4)
printf '%s\n' "$quality"
grep -Fq '4 packets transmitted, 4 received, 0.0% packet loss' <<<"$quality"
grep -Fxq 'PMTU = unknown' <<<"$quality"
before=$(nft list table ip path_test | awk '/ip protocol icmp/ {print $(NF-3)}')
ctest --test-dir "$build" -R '^udp_relay_integration$' --output-on-failure
report=$(nft list table ip path_test)
printf '%s\n' "$report"
after=$(awk '/ip protocol icmp/ {print $(NF-3)}' <<<"$report")
[[ "$before" -gt 0 && "$after" -gt "$before" ]]
# Start new processes with cold caches and suppress every echo, including the small quality probes.
nft add rule ip path_test input ip protocol icmp counter drop
ctest --test-dir "$build" -R '^udp_relay_integration$' --output-on-failure
report=$(nft list table ip path_test)
printf '%s\n' "$report"
grep -Eq 'ip protocol icmp counter packets [1-9]' <<<"$report"
if grep -Eq 'ip protocol (tcp|udp) .*counter packets [1-9]' <<<"$report"; then
    echo "oversize relay traffic" >&2
    exit 1
fi
NS
