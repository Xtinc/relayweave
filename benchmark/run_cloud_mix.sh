#!/bin/sh
# All interfaces, qdiscs and ICMP probes are confined to a disposable loopback namespace.
set -eu
exec unshare --user --map-root-user --net sh -ec '
    ip link set dev lo mtu 1500 up
    script=$1
    shift
    if [ "${1:-}" = "--egress-mbps" ]; then
        rate=$2
        shift 2
        tc qdisc add dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
        tc qdisc add dev lo parent 1:3 handle 30: netem delay 20ms rate "${rate}mbit" limit 500
        tc filter add dev lo parent 1: protocol ip prio 1 u32 match ip protocol 6 0xff match ip sport 19002 0xffff flowid 1:3
        tc filter add dev lo parent 1: protocol ip prio 2 u32 match ip protocol 17 0xff match ip sport 19003 0xffff flowid 1:3
        exec python3 "$script" --shaped-mbps "$rate" "$@"
    fi
    exec python3 "$script" "$@"
' sh "$(dirname "$0")/cloud_mix.py" "$@"
