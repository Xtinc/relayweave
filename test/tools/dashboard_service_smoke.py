#!/usr/bin/env python3
"""Real Dashboard -> publisher Agent -> Node -> consumer Agent smoke test (requires dashboard/requirements.txt).

Run with the Python environment used by the dashboard:
    python test/tools/dashboard_service_smoke.py --build-dir build
"""
from __future__ import annotations

import argparse
import json
import os
import re
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / 'test' / 'data'


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-dir', type=Path, default=ROOT / 'build')
    parser.add_argument('--two-nodes', action='store_true',
                        help='Collect through a Slave, verify directed quality and entry restart')
    args = parser.parse_args()
    build = args.build_dir.resolve()
    import flask  # noqa: F401
    import cbor2  # noqa: F401

    probes_available = False
    if args.two_nodes:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_ICMP):
                probes_available = True
        except PermissionError:
            print('SKIP: real ICMP quality assertions require CAP_NET_RAW; two-Node service checks still run')

    with tempfile.TemporaryDirectory(prefix='relayweave-dashboard-smoke-') as directory:
        work = Path(directory)
        # Leave one slot for the edit that fills the single-frame policy.
        initial = json.loads((DATA / 'revoked.json').read_text())
        initial['revoked_fingerprints'] = [f'{i:064x}' for i in range(959)]

        # Force a fragmented management response, while keeping Agent admission single-frame.
        labels = {digest: 'device-' + digest[-8:] for digest in initial['revoked_fingerprints']}

        def cache(name):
            path = work / (name + '-revoked.json')
            path.write_text(json.dumps(dict(initial, revoked_devices=labels) if name == "master" else initial))
            return str(path)

        reserved = []
        for _ in range(16 if args.two_nodes else 10):
            sock = socket.socket()
            sock.bind(('127.0.0.1', 0))
            reserved.append(sock)
        control, tcp, admin_http, udp, cluster, http, forward_tcp, forward_tls = [
            sock.getsockname()[1] for sock in reserved
        ][:8]
        link_tcp, link_udp = [sock.getsockname()[1] for sock in reserved[8:10]]
        config = json.loads((ROOT / 'examples' / 'node.example.json').read_text())
        config['cluster'].update(role='master', node_id='dashboard-smoke', address='127.0.0.1', control_port=cluster, tcp_port=link_tcp, udp_port=link_udp)
        config['network_ports'] = [{'label': 'default', 'address': '127.0.0.1'}]
        config['control'].update(address='127.0.0.1', port=control)
        for name, port in [('tcp', tcp), ('udp', udp)]:
            config[name].update(address='127.0.0.1', port=port)
        config['certificate'] = {
            'revoked_file': cache('master'),
            'server_ca_file': str(DATA / 'tls_channel_test_ca.pem'),
            'ca_file': str(DATA / 'tls_channel_test_client_ca.pem'),
            'certificate_chain': str(DATA / 'tls_channel_test_server.pem'),
            'private_key': str(DATA / 'tls_channel_test_server.key'),
        }
        slave_config = None
        if args.two_nodes:
            slave_config = json.loads(json.dumps(config))
            slave_config['cluster'].update(role='slave', node_id='dashboard-slave')
            slave_control, slave_tcp, slave_tls, slave_udp = [sock.getsockname()[1] for sock in reserved[10:14]]
            # This dashboard fixture keeps both TLS peers on the certificate's 127.0.0.1.
            # It does not request Node links; shared links with uniform ports are tested in node_links.
            slave_link_tcp, slave_link_udp = [sock.getsockname()[1] for sock in reserved[14:16]]
            slave_config['cluster'].update(tcp_port=slave_link_tcp, udp_port=slave_link_udp)
            slave_config['certificate']['revoked_file'] = cache('slave')
            slave_config['control']['port'] = slave_control
            for name, port in [('tcp', slave_tcp), ('udp', slave_udp)]:
                slave_config[name]['port'] = port
            (work / 'slave.json').write_text(json.dumps(slave_config))
        config['control']['dashboard_admin_id'] = 'test-dashboard'
        # A managing Dashboard has just one protected TLS entry. The read-only
        # two-Node fixture separately covers ordinary TCP forwarding.
        publisher = json.loads((ROOT / 'examples' / 'agent.dashboard.example.json').read_text())
        service, = publisher['services']
        assert service['protocol'] == 'tls' and service['target_host'] == '127.0.0.1'
        assert service['allowed_peer_ids'] == ['admin-laptop']
        visitor = 'test-agent' if args.two_nodes else 'test-consumer'
        service.update(target_port=http, allowed_peer_ids=[visitor])
        forwards = [('dashboard', 'tls', forward_tls)]
        if args.two_nodes:
            publisher['services'].append(dict(name='dashboard-tcp', target_host='127.0.0.1',
                                               target_port=http, protocol='tcp'))
            forwards.append(('dashboard-tcp', 'tcp', forward_tcp))
        else:
            # No spare slot for management after publisher, consumer and collector connect.
            config['control']['max_connections'] = 3
        expected_names = {name for name, _, _ in forwards}
        client = {
            'log': {'debug_enable': True},
            'server': {'host': '127.0.0.1', 'port': control, 'connect_timeout_ms': 1000},
            'certificate': {
                'revoked_file': cache('client'),
                'business_ca_file': str(DATA / 'tls_channel_test_client_ca.pem'),
                'ca_file': str(DATA / 'tls_channel_test_ca.pem'),
                'certificate_chain': str(DATA / 'tls_channel_test_client.pem'),
                'private_key': str(DATA / 'tls_channel_test_client.key'),
            },
            'forwards': [
                dict(service=name, listen_address='127.0.0.1',
                     listen_port=port, protocol=protocol)
                for name, protocol, port in forwards
            ],
        }
        client["forwards"][0]["peer_id"] = "test-producer"
        publisher['server']['port'] = control
        publisher['certificate'].update(client['certificate'], revoked_file=cache('publisher'),
                                        certificate_chain=str(DATA / 'tls_channel_test_producer.pem'),
                                        private_key=str(DATA / 'tls_channel_test_producer.key'))
        if args.two_nodes:
            client['server'] = dict(client['server'], port=slave_control)
        else:
            client['certificate'].update(certificate_chain=str(DATA / 'tls_channel_test_consumer.pem'),
                                         private_key=str(DATA / 'tls_channel_test_consumer.key'))
        collector = json.loads((ROOT / 'examples' / 'dashboard.example.json').read_text())
        collector['server']['port'] = client['server']['port']
        collector['certificate'].update(ca_file=str(DATA / 'tls_channel_test_ca.pem'),
                                        certificate_chain=str(DATA / 'tls_channel_test_dashboard.pem'),
                                        private_key=str(DATA / 'tls_channel_test_dashboard.key'))
        (work / 'node.json').write_text(json.dumps(config))
        (work / 'publisher.json').write_text(json.dumps(publisher))
        (work / 'dashboard.json').write_text(json.dumps(collector))
        (work / 'client.json').write_text(json.dumps(client))
        for sock in reserved:
            sock.close()
        processes = []
        logs = []
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1', PYTHONUNBUFFERED='1')

        def start(command: list[str], name: str) -> subprocess.Popen:
            log = (work / f'{name}.log').open('w+')
            logs.append(log)
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=env)
            processes.append(process)
            return process

        def stop(process: subprocess.Popen) -> None:
            if process.poll() is None:
                process.send_signal(signal.SIGTERM if process.args[0] == sys.executable else signal.SIGINT)
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise AssertionError('process did not stop within 10 seconds')
                assert process.returncode == 0, f'process stopped with {process.returncode}'

        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        def get(port: int, route: str) -> bytes:
            with opener.open(f'http://127.0.0.1:{port}{route}', timeout=2) as response:
                assert response.status == 200
                return response.read()

        def ready(port: int) -> dict:
            deadline = time.monotonic() + 20
            last_error = None
            while time.monotonic() < deadline:
                try:
                    snapshot = json.loads(get(port, '/api/snapshot?queue_range=all&bandwidth_range=all'))
                    expected_count = 2 if args.two_nodes else 1
                    if snapshot['connected_nodes'] == expected_count and all(n['history'] for n in snapshot['nodes']):
                        names = {s['service'] for n in snapshot['nodes'] for s in n['service_traffic']}
                        topology = snapshot.get('topology')
                        topology_ready = (
                            topology
                            and topology['version'] > 0
                            and len(topology['nodes']) == expected_count
                            and all(n['control_queue_delay_us'] is not None for n in topology['nodes'])
                            and not topology['stale']
                        )
                        if probes_available and topology_ready:
                            links = topology['links']
                            topology_ready = (
                                len(links) == 2 and all(link['usable'] for link in links)
                                and all(link['quality_score'] is not None and 0 <= link['confidence'] <= 1 for link in links)
                                and {(link['source'], link['destination']) for link in links} == {
                                    ('dashboard-smoke', 'dashboard-slave'), ('dashboard-slave', 'dashboard-smoke')}
                            )
                        if names == expected_names and topology_ready:
                            assert snapshot['dashboard_admin'] == (not args.two_nodes or port == admin_http)
                            health = json.loads(get(port, '/api/health'))
                            assert health == dict(ok=True, connected_nodes=expected_count, total_nodes=expected_count)
                            agents = [a for n in snapshot["nodes"] for a in n["agents"]]
                            assert {a["id"] for a in agents} == {"test-producer", visitor}
                            assert all(a["remaining_days"] > 0 for a in agents)
                            assert all(a["role"] == a["id"].removeprefix("test-") for a in agents)
                            events = snapshot["events"]
                            assert {e["node_id"] for e in events if e["code"] == "node.started"} == {
                                n["node_id"] for n in snapshot["nodes"]}
                            assert any(e["code"] == "service.registered" for e in events)
                            assert len(events) == len({(e["node_id"], e["instance"], e["seq"]) for e in events})
                            return snapshot
                        last_error = f'waiting for services/topology in snapshot: services={names}, topology={topology}'
                except Exception as error:
                    last_error = error
                if any(p.poll() is not None for p in processes):
                    raise AssertionError('a service exited before readiness')
                time.sleep(0.1)
            raise AssertionError(f'dashboard did not become ready: {last_error}')

        def dashboard_command(name, port):
            return [sys.executable, str(ROOT / 'dashboard' / 'dashboard.py'),
                    str(work / (name + '.json')), '--http-port', str(port),
                    '--disable-ip-lookup', '--poll-interval', '0.2', '--database', str(work / (name + '.sqlite3'))]

        try:
            master = start([str(build / 'node' / 'relayweave-node'), str(work / 'node.json')], 'node')
            slave = None
            if args.two_nodes:
                slave = start([str(build / 'node' / 'relayweave-node'), str(work / 'slave.json')], 'slave')
            start([str(build / 'agent' / 'relayweave-agent'), str(work / 'publisher.json')], 'publisher')
            dashboard = start(dashboard_command('dashboard', http), 'dashboard')
            consumer = start([str(build / 'agent' / 'relayweave-agent'), str(work / 'client.json')], 'consumer')
            consumer_log = next(log for log in logs if log.name.endswith('/consumer.log'))

            def consumer_output() -> str:
                return Path(consumer_log.name).read_text()

            # Allow discovery, control connections and a background poll without business traffic.
            ready(http)
            time.sleep(5.2)
            assert 'Route service=' not in consumer_output(), 'idle Agent still calculates service paths'
            for name, protocol, port in forwards:
                snapshot = ready(port)
                prefix = f'Route service={name}/{protocol} destination='
                # Consecutive connections share the destination cache.
                for _ in range(2):
                    before = consumer_output().count(prefix)
                    page = get(port, '/')
                    assert b'Registered Services' in page and b'Node health' in page
                    assert b'Cluster topology' not in page
                    assert consumer_output().count(prefix) == before, 'cached destination was recalculated'
                names = {s['service'] for n in snapshot['nodes'] for s in n['service_traffic']}
                assert names == expected_names, names
            if args.two_nodes:
                try:
                    get(forward_tls, '/api/revocations')
                    raise AssertionError('Slave accepted management')
                except urllib.error.HTTPError as error:
                    assert error.code == 403
                assert json.loads(get(http, '/api/snapshot'))['entry_connected']
                # A second Dashboard on the Master manages the same cluster.
                admin = dict(collector, server=publisher['server'])
                (work / 'admin.json').write_text(json.dumps(admin))
                start(dashboard_command('admin', admin_http), 'admin')
                ready(admin_http)
            management_port = admin_http if args.two_nodes else forward_tls
            origin = f'http://127.0.0.1:{management_port}'
            policy = json.loads(get(management_port, '/api/revocations'))['policy']
            assert policy['version'] == '1'
            assert policy['revoked_fingerprints'] == initial['revoked_fingerprints']
            assert policy['revoked_devices'] == labels

            def edit(version, action, value, **fields):
                request = urllib.request.Request(origin + '/api/revocations',
                    data=json.dumps(dict(version=version, action=action, value=value, **fields)).encode(),
                    headers={'Origin': origin, 'Content-Type': 'application/json'})
                with opener.open(request, timeout=5) as response:
                    return json.load(response)['policy']

            master_policy = work / 'master-revoked.json'
            backup = master_policy.with_suffix('.backup')
            master_policy.rename(backup)
            master_policy.mkdir()
            try:
                edit('1', 'disable', 'offline')
                raise AssertionError('Master acknowledged an unsaved policy')
            except urllib.error.HTTPError as exc:
                reply = json.load(exc)
                assert exc.code == 503 and 'persist' in reply['error'] and reply['policy'] == policy
            finally:
                master_policy.rmdir()
                backup.rename(master_policy)
            result = edit('1', 'disable', 'offline')
            assert result['version'] == '2' and result['disabled_ids'] == ['offline']
            assert result['revoked_fingerprints'] == initial['revoked_fingerprints']
            for version, error in [('1', 'Stale version'), ('2', '960 entries')]:
                try:
                    edit(version, 'disable', 'another')
                    raise AssertionError('Master accepted a stale or oversized policy')
                except urllib.error.HTTPError as exc:
                    reply = json.load(exc)
                    assert exc.code == 409 and error in reply['error'] and reply['policy'] == result
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                nodes = json.loads(get(http, '/api/snapshot'))['nodes']
                if len(nodes) == (2 if args.two_nodes else 1) and all(n['revocation_version'] == '2' for n in nodes):
                    agents = [agent for node in nodes for agent in node['agents']]
                    assert agents and all(len(agent['fingerprint']) == 64 for agent in agents)
                    if all(json.loads(path.read_text())['version'] == 2 for path in work.glob('*-revoked.json')):
                        break
                time.sleep(.1)
            else:
                raise AssertionError('Missing Node or Agent policy update')
            saved = dict(result, version=int(result['version']))
            for path in work.glob('*-revoked.json'):
                expected = saved if path == master_policy else dict(initial, version=2, disabled_ids=['offline'])
                assert json.loads(path.read_text()) == expected, path
            digest = 'f' * 64
            edit('2', 'enable', 'offline')
            named = edit('3', 'revoke', digest, device_id='offline-phone')
            assert named['revoked_devices'] == {**labels, digest: 'offline-phone'}
            assert json.loads(master_policy.read_text()) == dict(named, version=4)
            measured = re.compile(
                r'Route service=\S+ destination=(\S+) cost=(\d+(?:\.\d+)?(?:e[+-]?\d+)?) agent(?: -> \S+)* -> \1$',
                re.MULTILINE)
            if probes_available:
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    get(forward_tls, '/')
                    if measured.search(consumer_output()):
                        break
                    time.sleep(0.1)
                else:
                    raise AssertionError('Agent did not report a measured service recommendation')
            if slave is not None:
                stop(slave)
                processes.remove(slave)
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    disconnected = json.loads(get(http, '/api/snapshot'))
                    if not disconnected['entry_connected']:
                        assert not disconnected['topology'] or all(not link['usable'] for link in disconnected['topology']['links'])
                        break
                    time.sleep(0.1)
                else:
                    raise AssertionError('Collector did not invalidate disconnected ingress')
                start([str(build / 'node' / 'relayweave-node'), str(work / 'slave.json')], 'slave-restarted')
                snapshot = ready(forward_tls)
            old_timestamps = {p['t'] for p in snapshot['nodes'][0]['history']}
            stop(dashboard)
            processes.remove(dashboard)
            if not args.two_nodes:
                stop(master)
                processes.remove(master)
                start(master.args, 'master-restarted')
            start(dashboard_command('dashboard', http), 'dashboard-restarted')
            restarted = ready(forward_tls)
            assert old_timestamps & {p['t'] for p in restarted['nodes'][0]['history']}, 'history lost on restart'
            assert json.loads(get(management_port, '/api/revocations'))['policy'] == named
            restored = edit('4', 'unrevoke', digest)
            assert restored['revoked_devices'] == labels and digest not in restored['revoked_fingerprints']
            assert json.loads(master_policy.read_text()) == dict(restored, version=5)
            # Graceful exit flushes C++ stdout even without ICMP permissions.
            # Verify actual connection events independently of measured route costs.
            stop(consumer)
            processes.remove(consumer)
            output = consumer_output()
            lines = output.splitlines()
            calculations = [line for line in lines if 'Route service=' in line]
            assert calculations, 'missing route calculation result'
            for line in calculations:
                assert line.startswith('[DEB]'), 'route diagnostics leaked into INF'
                assert measured.search(line) or re.search(
                    r'Route service=\S+ destination=\S+ cost=unavailable$', line), line
            assert 'Control [+]' in output, 'missing control connection log'
            relay_events = []
            for line in lines:
                if 'Relay [+]' in line or 'Relay [x]' in line:
                    assert line.startswith('[INF]'), 'Relay lifecycle progress leaked out of INF'
                    match = re.search(
                        r'Relay (\[\+\]|\[x\]) (tcp|tls) consumer '
                        r'service=(\S+) uuid=(\d+) device=(\S+)(?: reason=.*)?$', line)
                    assert match, f'Relay lifecycle fields lack a stable order: {line}'
                    assert match[5] == ('test-producer' if match[2] == 'tls' else '-'), line
                    relay_events.append((match[1], match.groups()[1:]))
            opened = [identity for event, identity in relay_events if event == '[+]']
            closed = [identity for event, identity in relay_events if event == '[x]']
            assert opened, 'missing Relay connection log'
            assert sorted(opened) == sorted(closed), 'Relay lifecycle logs do not pair with identical identifiers'
            if args.two_nodes:
                print('PASS: two Nodes, Slave entry, directed quality, measured recommendation and ingress restart'
                      if probes_available else 'PASS: two Nodes, Slave entry and ingress restart; ICMP assertions skipped')
            print('PASS: Dashboard via TLS, policy sync and history after restart')
        except Exception:
            for log in logs:
                log.flush()
                log.seek(0)
                print(f'--- {log.name} ---\n{log.read()}', file=sys.stderr)
            raise
        finally:
            failure = None
            for process in reversed(processes):
                try:
                    stop(process)
                except Exception as error:
                    failure = failure or error
            for log in logs:
                log.close()
            if failure:
                raise failure


if __name__ == '__main__':
    main()
