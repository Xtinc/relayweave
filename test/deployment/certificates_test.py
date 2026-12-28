"""Exercise certificate packages and provisioning in isolated directories."""
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tarfile
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[2]
GENERATOR = ROOT / 'scripts/generate_certificates.sh'
PROVISION = ROOT / 'scripts/provision_relayweave.sh'
NODE_FILES = {'server.pem', 'server.key', 'server-ca.pem', 'client-ca.pem'}
DASHBOARD_FILES = {'client.pem', 'client.key', 'server-ca.pem'}
AGENT_FILES = DASHBOARD_FILES | {'client-ca.pem'}
CA_FILES = {'server-ca.pem', 'server-ca.key', 'client-ca.pem', 'client-ca.key', 'issued.json'}
PACKAGES = {'agent': 'agent-egress.zip', 'node': 'node-master-1.zip', 'dashboard': 'dashboard-view.zip'}


def run(*args, **kwargs):
    return subprocess.run(args, capture_output=True, text=True, timeout=90, **kwargs)


@unittest.skipUnless(all(shutil.which(name) for name in ('openssl', 'tar', 'bash', 'gpg', 'zip', 'unzip')),
                     'Certificate tests require OpenSSL, tar, Bash, GnuPG, zip and unzip')
class CertificatesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.directory.cleanup)
        cls.shared = Path(cls.directory.name)
        cls.first = cls.shared / 'first'
        cls.passwords = dict(os.environ, PROXY_SERVER_CA_PASSWORD='test-server-password',
                             PROXY_CLIENT_CA_PASSWORD='test-client-password')
        answers = ['1', str(cls.first), '', '', 'master-1',
                   '127.0.0.1,::1,node.example.test', 'slave-1', '192.0.2.3', '',
                   'egress', 'producer', '100', 'phone', 'consumer', '31',
                   'view', 'dashboard', '60', 'both', 'agent', '42', '', 'y']
        result = run('bash', str(GENERATOR), input='\n'.join(answers) + '\n',
                     env=cls.passwords)
        if result.returncode:
            raise AssertionError(result.stdout + result.stderr)
        cls.node = cls.shared / 'node'
        cls.agent = cls.shared / 'agent'
        cls.authority = cls.shared / 'authority'
        cls.deploy = cls.first / 'deploy'
        cls.backup = cls.first / 'private' / 'ca-backup.tar.gz.gpg'
        for package, destination in (('node-master-1.zip', cls.node), ('agent-egress.zip', cls.agent)):
            with zipfile.ZipFile(cls.deploy / package) as archive:
                archive.extractall(destination)
        cls.authority.mkdir(mode=0o700)
        cls.decrypted_backup = cls.shared / 'ca-backup.tar.gz'
        run('gpg', '--no-options', '--homedir', str(cls.authority), '--batch', '--no-autostart',
            '--no-symkey-cache', '--pinentry-mode', 'loopback', '--passphrase-fd', '0',
            '--output', str(cls.decrypted_backup), '--decrypt', str(cls.backup),
            input=cls.passwords['PROXY_SERVER_CA_PASSWORD'] + '\n', check=True)
        with tarfile.open(cls.decrypted_backup) as archive:
            archive.extractall(cls.authority, filter='data')

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.work = Path(directory.name)
        self.tools = self.work / 'bin'
        self.tools.mkdir()
        self.target = self.work / 'certs'
        self.environment = dict(os.environ, PATH=f'{self.tools}:{os.environ["PATH"]}',
                                MOCK_WORK=str(self.work))
        # Rebase privileged writes and ownership operations to this test's
        # directory. No product test switches or real root privileges are used.
        real_tools = {name: shutil.which(name) for name in
                      ('install', 'mktemp', 'cp', 'mv', 'rm')}
        wrapper = self.tools / 'mock-tool'
        wrapper.write_text('''#!/usr/bin/env python3
import json, os, pathlib, subprocess, sys
work = pathlib.Path(os.environ['MOCK_WORK'])
name = pathlib.Path(sys.argv[0]).name
args = [arg.replace('/var/backups/relayweave', str(work / 'backups'))
        for arg in sys.argv[1:]]
with (work / 'commands').open('a') as log:
    log.write(json.dumps([name, *args]) + '\\n')
if name == 'id':
    print(0)
    sys.exit(0)
if name == 'systemctl':
    sys.exit('certificate operations must not call systemctl')
if name.startswith('relayweave-'):
    assert args[0] == '--check-config'
    json.loads(pathlib.Path(args[1]).read_text())
    sys.exit(1 if os.environ.get('FAIL_CHECK') else 0)
if name == 'install':
    cleaned = []
    i = 0
    while i < len(args):
        if args[i] in ('-o', '-g'):
            i += 2
        else:
            cleaned.append(args[i])
            i += 1
    args = cleaned
failure = os.environ.get('MOCK_FAIL')
marker = work / 'failed-once'
if not marker.exists() and (
        (failure == 'mv' and name == 'mv' and args[-2].endswith('/1')) or
        (failure == 'rm' and name == 'rm' and args[0] == '--'
         and args[-1].endswith('/client-ca.pem'))):
    marker.touch()
    sys.exit(1)
tools = ''' + repr(real_tools) + '''
sys.exit(subprocess.run([tools[name], *args]).returncode)
''')
        wrapper.chmod(0o755)
        for name in (*real_tools, 'id', 'systemctl', 'relayweave-node', 'relayweave-agent',
                     'relayweave-dashboard', 'relayweave-proxy'):
            (self.tools / name).symlink_to(wrapper)

    def provision(self, role='node', *options, alias=False):
        executable = PROVISION
        prefix = [role]
        if alias:
            executable = self.tools / f'relayweave-provision-{role}'
            if not executable.exists():
                executable.symlink_to(PROVISION)
            prefix = []
        return run('bash', str(executable), *prefix, *options,
                   stdin=subprocess.DEVNULL, env=self.environment)

    def install(self, role='node', archive=None, *options):
        archive = archive or self.deploy / PACKAGES[role]
        return self.provision(role, '--install-certs', str(archive),
                              '--cert-dir', str(self.target), *options)

    def commands(self):
        path = self.work / 'commands'
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def snapshot(self):
        return {path.name: (path.read_bytes(), stat.S_IMODE(path.stat().st_mode))
                for path in self.target.iterdir() if path.is_file()}

    def assert_success(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def make_archive(self, name, files):
        path = self.work / name
        with zipfile.ZipFile(path, 'w') as archive:
            for filename, content in files:
                item = zipfile.ZipInfo(filename)
                item.external_attr = (stat.S_IFREG | 0o600) << 16
                archive.writestr(item, content)
        return path

    def test_packages_contain_only_runtime_files_and_encrypted_ca_keys(self):
        packages = {'node-master-1.zip': NODE_FILES, 'node-slave-1.zip': NODE_FILES,
                    'agent-egress.zip': AGENT_FILES, 'agent-both.zip': AGENT_FILES,
                    'agent-phone.zip': AGENT_FILES, 'dashboard-view.zip': DASHBOARD_FILES}
        self.assertEqual(set(self.first.iterdir()), {self.deploy, self.backup.parent})
        self.assertEqual(set(self.backup.parent.iterdir()), {self.backup, self.backup.parent / 'issued.json'})
        self.assertEqual({path.name for path in self.deploy.iterdir()}, set(packages))
        for package, expected in packages.items():
            with self.subTest(package=package):
                path = self.deploy / package
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
                with zipfile.ZipFile(path) as archive:
                    self.assertCountEqual(archive.namelist(), expected)
                    for entry in archive.infolist():
                        mode = entry.external_attr >> 16
                        self.assertTrue(stat.S_ISREG(mode))
                        self.assertEqual(stat.S_IMODE(mode), 0o600 if entry.filename.endswith('.key') else 0o644)
        self.assertEqual(stat.S_IMODE(self.backup.stat().st_mode), 0o600)
        with tarfile.open(self.decrypted_backup) as archive:
            self.assertCountEqual(archive.getnames(), CA_FILES)
            self.assertTrue(all(entry.isfile() for entry in archive))
        for name in ('server-ca.key', 'client-ca.key'):
            self.assertIn(b'ENCRYPTED PRIVATE KEY', (self.authority / name).read_bytes())

    def test_invalid_device_entries(self):
        for entries, error in ((["bad/id"], "Invalid device ID"),
                               (["phone", "admin"], "Invalid device role"),
                               (["phone", "consumer", "30", "Phone"], "Duplicate device ID")):
            with self.subTest(entries=entries):
                output = self.work / 'invalid'
                answers = ['1', str(output), '', '', '', *entries]
                result = run('bash', str(GENERATOR), input='\n'.join(answers) + '\n', env=self.passwords)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(error, result.stderr)
                self.assertFalse(output.exists())

    def test_retry_preserves_previously_entered_identities(self):
        output = self.work / 'retry'
        entries = ['2', str(self.backup), str(output), '', 'node1', '127.0.0.1', '',
                   'first', 'consumer', '5', 'bad/id', 'oops', 'admin', 'FIRST',
                   'Egress', 'producer', 'egress', 'agent', 'second', 'producer', '5', '', 'y']
        result = run('bash', str(GENERATOR), input='\n'.join(entries) + '\n', env=self.passwords)
        self.assert_success(result)
        self.assertEqual(result.stderr.count('Conflicting spelling or role'), 2)
        self.assertIn('CA remaining days', result.stdout)
        self.assertNotIn('egress role=', result.stdout)
        self.assertEqual({p.name for p in (output / 'deploy').iterdir()},
                         {'agent-first.zip', 'agent-second.zip', 'node-node1.zip'})

    def test_inspect_and_manifest(self):
        for source in (self.backup, self.backup.parent / 'issued.json'):
            result = run('bash', str(GENERATOR), '--inspect', str(source), '--days', '32',
                         env=self.passwords, stdin=subprocess.DEVNULL)
            self.assert_success(result)
            self.assertIn('phone role=consumer', result.stdout)
            self.assertNotIn('egress role=', result.stdout)
            self.assertIn('4 certificates', result.stdout)
        manifest = self.work / 'plan.json'
        plan = dict(output=str(self.work / 'manifest'), backup=str(self.backup),
                    devices=[dict(id='phone', role='consumer', days=12)])
        for invalid in (dict(plan, password='no'), dict(plan, devices=[dict(id='PHONE', role='agent')])):
            manifest.write_text(json.dumps(invalid))
            self.assertNotEqual(run('bash', str(GENERATOR), '--manifest', str(manifest),
                                    env=self.passwords, stdin=subprocess.DEVNULL).returncode, 0)
        manifest.write_text(json.dumps(plan))
        self.assert_success(run('bash', str(GENERATOR), '--manifest', str(manifest),
                                env=self.passwords, stdin=subprocess.DEVNULL))
        self.assertTrue((self.work / 'manifest/deploy/agent-phone.zip').is_file())

    def test_devices(self):
        from email.utils import parsedate_to_datetime
        ledger = json.loads((self.authority / 'issued.json').read_text())
        self.assertEqual(len(ledger), 4)
        keys = set()
        for row in ledger:
            days = {'egress': 100, 'phone': 31, 'both': 42, 'view': 60}[row['id']]
            role = 'dashboard' if row['role'] == 'dashboard' else 'agent'
            package = self.deploy / f"{role}-{row['id']}.zip"
            self.assert_success(self.install(role, package, '--verify-certs', '--dry-run'))
            with zipfile.ZipFile(package) as archive:
                keys.add(archive.read('client.key'))
                pem = archive.read('client.pem').decode()
            info = run('openssl', 'x509', '-noout', '-ext', 'subjectAltName', '-fingerprint',
                       '-sha256', input=pem, check=True).stdout
            self.assertIn(f"URI:urn:relayweave:{row['role']}:{row['id']}", info)
            self.assertIn(row['fingerprint'], info.lower().replace(':', ''))
            duration = parsedate_to_datetime(row['not_after']) - parsedate_to_datetime(row['not_before'])
            self.assertEqual(duration.days, days)
        self.assertEqual(len(keys), 4)

    def test_zip_rejects_unexpected_members_links_and_wrong_roles(self):
        client = [(name, (self.agent / name).read_bytes()) for name in sorted(AGENT_FILES)]
        cases = {
            'missing': client[:-1],
            'parent': client + [('../extra', b'extra')],
            'absolute': client + [('/absolute', b'extra')],
            'duplicate': client + [client[0]],
            'link': client,
            'empty': [(name, b'' if name.endswith('.key') else data) for name, data in client],
        }
        for case, files in cases.items():
            with self.subTest(case=case):
                path = self.work / 'bad.zip'
                with zipfile.ZipFile(path, 'w') as archive:
                    for name, data in files:
                        item = zipfile.ZipInfo(name)
                        mode = stat.S_IFLNK if case == 'link' and name.endswith('.key') else stat.S_IFREG
                        item.external_attr = (mode | 0o600) << 16
                        if name in archive.namelist():
                            with self.assertWarns(UserWarning):
                                archive.writestr(item, data)
                        else:
                            archive.writestr(item, data)
                self.assertNotEqual(self.install('agent', path, '--dry-run').returncode, 0)
        self.assertNotEqual(self.install('node', self.deploy / 'agent-egress.zip', '--dry-run').returncode, 0)
        self.assertFalse(self.target.exists())

    def test_reuse_rotates_key_and_keeps_ledger(self):
        output = self.work / 'renew'
        answers = ['2', str(self.backup), str(output), '', '', 'egress', 'producer', '22', '', 'y']
        self.assert_success(run('bash', str(GENERATOR), input='\n'.join(answers) + '\n', env=self.passwords))
        with zipfile.ZipFile(output / 'deploy/agent-egress.zip') as archive:
            self.assertNotEqual(archive.read('client.key'), (self.agent / 'client.key').read_bytes())
            self.assertEqual(archive.read('client-ca.pem'), (self.agent / 'client-ca.pem').read_bytes())
        records = json.loads((output / 'private/issued.json').read_text())
        self.assertEqual(len(records), 5)
        self.assertEqual(len(set(r['serial'] for r in records)), 5)

    def test_wrong_ca_password_does_not_publish_output(self):
        output = self.work / 'bad-password'
        answers = ['2', str(self.backup), str(output)]
        environment = dict(self.passwords, PROXY_SERVER_CA_PASSWORD='wrong')
        result = run('bash', str(GENERATOR), input='\n'.join(answers) + '\n', env=environment)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(output.exists())
        self.assertIn('Cannot decrypt CA backup', result.stderr)
        self.assertFalse(list(self.work.glob('.generate-certificates.*')))

    def test_leaf_validity_cannot_exceed_ca_validity(self):
        output = self.work / 'too-long'
        answers = ['2', str(self.backup), str(output), '', '', 'abc', 'consumer', '36500', '', 'y']
        result = run('bash', str(GENERATOR), input='\n'.join(answers) + '\n', env=self.passwords)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('CA expires too soon', result.stderr)
        self.assertFalse(output.exists())

    def test_generation_refuses_existing_output_and_reprompts_invalid_hosts(self):
        link = self.work / 'output-link'
        link.symlink_to(self.work / 'missing')
        for output in (self.first, link):
            result = run('bash', str(GENERATOR), input=f'1\n{output}\n', env=self.passwords)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('Refusing to overwrite', result.stderr)
        self.assertFalse((self.work / 'missing').exists())
        # Cancel before key generation: exercise input validation without costly RSA work.
        answers = ['1', str(self.work / 'cancelled'), '', '',
                   'node', '999.1.1.1', 'node', ':::1', 'node', 'bad..name',
                   'node', '127.0.0.1,127.0.0.1', 'node', '::1,::01', 'node', 'fe80::1%eth0',
                   'node', 'node.test,', 'node', 'Node.test,node.test', 'node', '::1', '', '', 'n']
        result = run('bash', str(GENERATOR), input='\n'.join(answers) + '\n', env=self.passwords)
        self.assert_success(result)
        self.assertEqual(result.stderr.count('Invalid or duplicate addresses'), 8)
        self.assertFalse((self.work / 'cancelled').exists())

    def test_node_install_update_and_permissions_without_service_or_config_changes(self):
        result = self.install()
        self.assert_success(result)
        self.assertEqual(set(self.snapshot()), NODE_FILES)
        self.assertEqual(self.snapshot()['server.key'][1], 0o600)
        self.assertTrue(all(mode == 0o644 for name, (_, mode) in self.snapshot().items()
                            if name.endswith('.pem')))
        before = self.snapshot()
        (self.target / 'unrelated').write_text('keep')
        config = self.work / 'node.json'
        config.write_text('do not touch')
        self.assert_success(self.install())
        backups = list((self.work / 'backups').iterdir())
        self.assertEqual(len(backups), 1)
        self.assertEqual(set(p.name for p in backups[0].iterdir()), NODE_FILES)
        for name, (contents, _) in before.items():
            self.assertEqual((backups[0] / name).read_bytes(), contents)
        self.assertEqual(config.read_text(), 'do not touch')
        self.assertEqual((self.target / 'unrelated').read_text(), 'keep')
        self.assertNotIn('systemctl', [cmd[0] for cmd in self.commands()])
        self.assertNotIn('relayweave-node', [cmd[0] for cmd in self.commands()])

    def test_agent_requires_and_installs_four_files(self):
        self.assert_success(self.install('agent'))
        self.assertEqual(set(self.snapshot()), AGENT_FILES)
        self.assertEqual(self.snapshot()['client.key'][1], 0o600)

    def test_dashboard_client_bundle_install_update_and_remove(self):
        self.assert_success(self.install('dashboard'))
        self.assertEqual(set(self.snapshot()), DASHBOARD_FILES)
        self.assertEqual(self.snapshot()['client.key'][1], 0o640)
        self.assertEqual(stat.S_IMODE(self.target.stat().st_mode), 0o750)
        installs = [cmd for cmd in self.commands() if cmd[0] == 'install']
        self.assertTrue(all(cmd[cmd.index('-g') + 1] == 'relayweave-dashboard'
                            for cmd in installs))
        before = self.snapshot()
        (self.target / 'unrelated').write_text('keep')
        self.assert_success(self.install('dashboard'))
        self.assert_success(self.provision('dashboard', '--remove-certs',
                                           '--cert-dir', str(self.target)))
        self.assertEqual(set(self.snapshot()), {'unrelated'})
        backups = list((self.work / 'backups').iterdir())
        self.assertEqual(len(backups), 2)
        for backup in backups:
            self.assertTrue(backup.name.startswith('dashboard-'))
            self.assertEqual({p.name: (p.read_bytes(), stat.S_IMODE(p.stat().st_mode))
                              for p in backup.iterdir()}, before)
        self.assert_success(self.provision('dashboard', '--remove-certs',
                                           '--cert-dir', str(self.target)))
        self.assertNotIn('systemctl', [cmd[0] for cmd in self.commands()])

    def test_dashboard_default_directory_for_source_and_alias(self):
        for alias in (False, True):
            result = self.provision('dashboard', '--install-certs',
                                    str(self.deploy / 'dashboard-view.zip'), '--dry-run', alias=alias)
            self.assert_success(result)
            self.assertIn('/etc/relayweave/dashboard-certs/client.key', result.stdout)
            self.assertNotIn('/etc/relayweave/certs/', result.stdout)
        result = self.provision('dashboard', '--remove-certs', '--dry-run')
        self.assert_success(result)
        self.assertFalse({'install', 'mv', 'systemctl'} & {cmd[0] for cmd in self.commands()})
        self.assertFalse(self.target.exists())
        self.assertFalse((self.work / 'backups').exists())

    def test_dashboard_failure_restores_previous_certificates(self):
        self.assert_success(self.install('dashboard'))
        (self.target / 'server-ca.pem').write_bytes(
            (self.target / 'server-ca.pem').read_bytes() + b'\n# old bundle\n')
        before = self.snapshot()
        self.environment['MOCK_FAIL'] = 'mv'
        self.assertNotEqual(self.install('dashboard').returncode, 0)
        self.assertEqual(self.snapshot(), before)
        self.assertFalse(list(self.target.glob('.provision.*')))

    def test_dashboard_remove_preserves_colocated_node_ca(self):
        self.assert_success(self.install())
        self.assert_success(self.install('dashboard'))
        self.assert_success(self.provision('dashboard', '--remove-certs',
                                           '--cert-dir', str(self.target)))
        self.assertEqual(set(self.snapshot()), NODE_FILES)

    def test_alias_certificate_operations_without_stdin(self):
        for role in ('node', 'agent', 'dashboard'):
            with self.subTest(role=role):
                package = PACKAGES[role]
                self.assert_success(self.provision(role, '--install-certs',
                    str(self.deploy / package), '--cert-dir', str(self.target), alias=True))
                self.assertEqual(set(self.snapshot()), {'node': NODE_FILES, 'agent': AGENT_FILES, 'dashboard': DASHBOARD_FILES}[role])
                removed = self.provision(role, '--remove-certs', '--cert-dir', str(self.target), alias=True)
                self.assert_success(removed)
                self.assertNotIn('systemctl restart', removed.stdout)
                self.assertEqual(self.snapshot(), {})

    def test_missing_operations_and_arguments_show_usage_without_side_effects(self):
        for role in ('node', 'agent', 'dashboard', 'proxy'):
            for alias in (False, True):
                for options in ((), ('--dry-run',), ('--install-certs',),
                                ('--cert-dir', str(self.target))):
                    with self.subTest(role=role, alias=alias, options=options):
                        result = self.provision(role, *options, alias=alias)
                        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                        self.assertIn('Usage:', result.stderr)
                result = self.provision(role, '--help', alias=alias)
                self.assert_success(result)
                self.assertIn('Usage:', result.stderr)
                for option in ('--install-certs', '--remove-certs', '--cert-dir'):
                    self.assertEqual(option in result.stderr, role != 'proxy')
                if role == 'proxy':
                    for args in (('--install-certs', str(self.deploy / PACKAGES['agent'])), ('--remove-certs',)):
                        result = self.provision(role, *args, '--dry-run', alias=alias)
                        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        for options, expected in (((), 2), (('--dry-run',), 2), (('--help',), 0)):
            result = run('bash', str(PROVISION), *options, stdin=subprocess.DEVNULL,
                         env=self.environment)
            self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
            self.assertIn('Usage:', result.stderr)
        self.assertFalse(self.commands())
        self.assertFalse(self.target.exists())

    def test_dry_run_has_no_destination_backup_or_service_side_effects(self):
        self.assert_success(self.install('node', None, '--dry-run'))
        self.assertFalse(self.target.exists())
        self.assertFalse((self.work / 'backups').exists())
        self.assertFalse({'install', 'mv', 'systemctl'} & {cmd[0] for cmd in self.commands()})

    def test_zip_config_transaction(self):
        script = self.work / 'provision'
        script.write_text(PROVISION.read_text().replace('/etc/relayweave', str(self.work / 'etc')))
        config = self.work / 'source.json'
        config.write_bytes((ROOT / 'examples/node.example.json').read_bytes())
        node = self.tools / 'relayweave-node'
        node.unlink()
        node.write_text("""#!/bin/bash
set -e
[[ $1 == --check-config ]]
python3 - "$2" <<'PYTHON'
import json, sys
from pathlib import Path
config = Path(sys.argv[1])
cert = json.loads(config.read_text())['certificate']
for field in ('private_key', 'certificate_chain', 'ca_file', 'server_ca_file', 'revoked_file'):
    assert (config.parent / cert[field]).is_file(), field
PYTHON
[[ -z $FAIL_CHECK ]]
""")
        node.chmod(0o755)
        systemctl = self.tools / 'systemctl'
        systemctl.unlink()
        systemctl.write_text('#!/bin/bash\n[[ $1 == show ]] || exit 1\necho cap_net_raw\n')
        systemctl.chmod(0o755)

        def deploy(*args):
            return run('bash', str(script), 'node', '--install-certs', str(self.deploy / PACKAGES['node']),
                       '--verify-certs', '--config', str(config), *args, env=self.environment)

        target = self.work / 'etc'
        target.mkdir()
        live = target / 'node.json'
        live.write_text('original')
        openssl = self.tools / 'openssl'
        openssl.write_text('#!/bin/bash\n[[ $1 == x509 ]] || exit 99\nexec ' + shutil.which('openssl') + ' "$@"\n')
        openssl.chmod(0o755)
        self.environment['FAIL_CHECK'] = '1'
        original = config.read_text()
        config.write_text(original.replace('"role": "master"', '"role": "slave", "role": "master"'))
        self.assertIn('Duplicate JSON key', deploy('--init-revoked').stderr)
        config.write_text(original)
        result = deploy('--init-revoked')
        self.assertIn('Staged preflight failed', result.stderr)
        self.assertEqual(live.read_text(), 'original')
        self.assertEqual(list(target.iterdir()), [live])
        del self.environment['FAIL_CHECK']
        other = target / 'agent.json'
        other.write_text('{"certificate":{"revoked_file":"revoked.json"}}')
        self.assertIn('must not share', deploy('--init-revoked').stderr)
        other.unlink()
        self.assert_success(deploy('--init-revoked', '--dry-run'))
        trusted = self.work / 'trusted'
        trusted.write_text('{"version":8,"disabled_ids":["lost"],"revoked_fingerprints":[]}')
        result = deploy('--revoked-file', str(trusted), '--start')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('AFTER file commit', result.stderr)
        self.assertEqual(live.read_bytes(), config.read_bytes())
        self.assertIn('Refusing to overwrite', deploy('--init-revoked').stderr)
        self.assertEqual((target / 'revoked.json').read_bytes(), trusted.read_bytes())
        (target / 'revoked.json').unlink()
        openssl.unlink()
        (target / 'certs').rename(target / 'installed certs')
        live.write_text(live.read_text().replace('certs/', 'installed certs/'))
        before = live.stat().st_ino
        self.assert_success(run('bash', str(script), 'node', '--init-revoked',
                                '--verify-host', '127.0.0.1', env=self.environment))
        self.assertEqual(before, live.stat().st_ino)
        self.assertEqual(json.loads((target / 'revoked.json').read_text())['disabled_ids'], [])
        custom = self.work / 'custom policy'
        settings = json.loads(config.read_text())
        settings['certificate']['revoked_file'] = str(custom)
        config.write_text(json.dumps(settings))
        self.assert_success(deploy('--revoked-file', str(trusted)))
        self.assertEqual(custom.read_bytes(), trusted.read_bytes())
        live.write_bytes((ROOT / 'examples/node.example.json').read_bytes())
        other.write_text('{"certificate":{"revoked_file":"revoked.json"}}')
        result = run('bash', str(script), 'node', '--install-certs', str(self.deploy / PACKAGES['node']),
                     '--dry-run', env=self.environment)
        self.assertIn('must not share', result.stderr)
        other.unlink()
        self.assertNotEqual(run('bash', str(script), 'node', '--revoked-file', str(trusted),
                                env=self.environment).returncode, 0)

    def test_only_certificate_install_tolerates_broken_peer_config(self):
        target = self.work / 'etc'
        target.mkdir()
        script = self.work / 'provision'
        script.write_text(PROVISION.read_text().replace('/etc/relayweave', str(target)))
        config = target / 'node.json'
        config.write_bytes((ROOT / 'examples/node.example.json').read_bytes())
        other = target / 'agent.json'
        command = ['bash', str(script), 'node', '--install-certs', str(self.deploy / PACKAGES['node'])]
        for content in (b'{', b'\xff'):
            with self.subTest(content=content):
                other.write_bytes(content)
                result = run(*command, env=self.environment)
                self.assert_success(result)
                self.assertIn('Warning:', result.stderr)
                self.assertIn(str(other), result.stderr)
                self.assertIn('distinct revocation file paths', result.stderr)
                self.assertEqual((target / 'certs/server.pem').read_bytes(), (self.node / 'server.pem').read_bytes())
                self.assertEqual(other.read_bytes(), content)
                self.assertNotEqual(run(*command, '--config', str(config), '--dry-run',
                                        env=self.environment).returncode, 0)
        if os.geteuid() != 0:
            other.chmod(0)
            result = run(*command, '--dry-run', env=self.environment)
            self.assert_success(result)
            self.assertIn('distinct revocation file paths', result.stderr)
        config.write_text('{')
        self.assertNotEqual(run(*command, '--dry-run', env=self.environment).returncode, 0)

    def test_shared_ca_mismatch(self):
        self.assert_success(self.install())
        (self.target / 'client-ca.pem').write_text('different')
        before = self.snapshot()
        self.assertIn('Shared CA mismatch', self.install('agent').stderr)
        self.assertEqual(before, self.snapshot())

    def test_remove_backs_up_preserves_shared_ca_and_is_idempotent(self):
        self.assert_success(self.install())
        self.assert_success(self.install('agent'))
        (self.target / 'unrelated').write_text('keep')
        self.assert_success(self.provision('node', '--remove-certs', '--cert-dir', str(self.target)))
        self.assertEqual(set(self.snapshot()), AGENT_FILES | {'unrelated'})
        self.assert_success(self.provision('node', '--remove-certs', '--cert-dir', str(self.target)))
        self.assert_success(self.provision('agent', '--remove-certs', '--cert-dir', str(self.target)))
        self.assertEqual(set(self.snapshot()), {'unrelated'})
        self.assertNotIn('systemctl', [cmd[0] for cmd in self.commands()])

    def test_remove_agent_first_preserves_node_files(self):
        self.assert_success(self.install())
        self.assert_success(self.install('agent'))
        self.assert_success(self.provision('agent', '--remove-certs', '--cert-dir', str(self.target)))
        self.assertEqual(set(self.snapshot()), NODE_FILES)
        self.assert_success(self.provision('node', '--remove-certs', '--cert-dir', str(self.target)))
        self.assertEqual(self.snapshot(), {})

    def test_install_and_remove_failures_restore_old_files_and_permissions(self):
        for operation in ('mv', 'rm'):
            with self.subTest(operation=operation):
                self.assert_success(self.install())
                ca = self.target / 'server-ca.pem'
                ca.write_bytes(ca.read_bytes() + b'\n# previous certificate bundle\n')
                ca.chmod(0o600)
                before = self.snapshot()
                (self.work / 'failed-once').unlink(missing_ok=True)
                self.environment['MOCK_FAIL'] = operation
                if operation == 'mv':
                    result = self.install()
                else:
                    result = self.provision('node', '--remove-certs',
                                            '--cert-dir', str(self.target))
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.snapshot(), before)
                self.assertFalse(list(self.target.glob('.provision.*')))
                del self.environment['MOCK_FAIL']

    def test_failed_first_install_removes_new_files(self):
        self.environment['MOCK_FAIL'] = 'mv'
        self.assertNotEqual(self.install().returncode, 0)
        self.assertEqual(self.snapshot(), {})

    def test_ca_backup_cannot_be_installed_as_deployment_package(self):
        for role in ('node', 'agent', 'dashboard'):
            for backup in (self.backup, self.decrypted_backup):
                self.assertNotEqual(self.install(role, backup).returncode, 0)
        self.assertFalse(self.target.exists())

    def test_corrupt_archive_bad_identity_and_mismatched_key_are_rejected(self):
        corrupt = self.work / 'corrupt.tar.gz'
        corrupt.write_bytes(b'not an archive')
        self.assertNotEqual(self.install('node', corrupt, '--dry-run').returncode, 0)
        self.assert_success(self.install())
        before = self.snapshot()
        result = self.install('node', self.deploy / 'node-slave-1.zip', '--verify-certs')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('identity mismatch', result.stderr)
        self.assertEqual(self.snapshot(), before)
        files = [(name, (self.agent / name).read_bytes()) for name in sorted(AGENT_FILES)]
        files = [(name, (self.node / 'server.key').read_bytes() if name.endswith('.key') else data)
                 for name, data in files]
        package = self.make_archive('bad-key.zip', files)
        result = self.install('agent', package, '--dry-run', '--verify-certs')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('do not match', result.stderr)

    def test_symlink_destination_is_rejected(self):
        real = self.work / 'real'
        real.mkdir()
        self.target.symlink_to(real)
        self.assertNotEqual(self.install().returncode, 0)
        self.assertEqual(list(real.iterdir()), [])

    def test_expired_certificate_and_wrong_client_purpose_are_rejected(self):
        csr = self.work / 'client.csr'
        self.assert_success(run('openssl', 'req', '-new', '-batch', '-key',
                                str(self.agent / 'client.key'), '-subj',
                                '/CN=client', '-out', str(csr)))
        for purpose, days in (('clientAuth', '0'), ('serverAuth', '365')):
            with self.subTest(purpose=purpose, days=days):
                extensions = self.work / 'leaf.ext'
                extensions.write_text(f'extendedKeyUsage={purpose}\nbasicConstraints=CA:FALSE\n')
                certificate = self.work / 'client.pem'
                self.assert_success(run('openssl', 'x509', '-req', '-in', str(csr),
                    '-CA', str(self.authority / 'client-ca.pem'), '-CAkey',
                    str(self.authority / 'client-ca.key'), '-passin',
                    'env:PROXY_CLIENT_CA_PASSWORD', '-set_serial', '0x123456',
                    '-days', days, '-extfile', str(extensions), '-out', str(certificate),
                    env=self.passwords))
                files = [(name, certificate.read_bytes() if name == 'client.pem'
                          else (self.agent / name).read_bytes()) for name in sorted(AGENT_FILES)]
                package = self.make_archive(f'bad-{purpose}.zip', files)
                result = self.install('agent', package, '--dry-run', '--verify-certs')
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('expired' if days == '0' else 'purpose', result.stderr)

    @unittest.skipIf(os.geteuid() == 0, 'test requires an unprivileged user')
    def test_actual_install_requires_root(self):
        environment = dict(os.environ)
        result = run('bash', str(PROVISION), 'node', '--install-certs',
                     str(self.deploy / 'node-master-1.zip'), '--cert-dir', str(self.target),
                     env=environment)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('must run as root', result.stderr)
        self.assertFalse(self.target.exists())

    def test_certificate_directory_requires_explicit_certificate_action(self):
        for role in ('node', 'agent', 'dashboard'):
            config = ROOT / 'examples' / f'{role}.example.json'
            for alias in (False, True):
                with self.subTest(role=role, alias=alias):
                    result = self.provision(role, '--config', str(config), '--cert-dir',
                                            str(self.work), '--dry-run', alias=alias)
                    self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                    self.assertIn('--cert-dir requires --install-certs ZIP or --remove-certs', result.stderr)
        self.assertFalse(self.commands())

    def test_config_only_does_not_deploy_certificates(self):
        target = self.work / 'etc'
        script = self.work / 'provision'
        script.write_text(PROVISION.read_text().replace('/etc/relayweave', str(target)))
        systemctl = self.tools / 'systemctl'
        systemctl.unlink()
        systemctl.write_text('#!/bin/bash\n[[ $1 == show ]] || exit 1\necho cap_net_raw\n')
        systemctl.chmod(0o755)
        for role in ('agent', 'dashboard', 'node', 'proxy'):
            with self.subTest(role=role):
                config = ROOT / 'examples' / f'{role}.example.json'
                options = ['bash', str(script), role, '--config', str(config)]
                result = run(*options, '--dry-run', '--restart', env=self.environment)
                self.assert_success(result)
                self.assertIn('Component preflight: passed', result.stdout)
                self.assertIn('restart only if active', result.stdout)
                self.assertNotIn('Certificate target:', result.stdout)
                result = run(*options, env=dict(self.environment, FAIL_CHECK='1'))
                self.assertIn('Staged preflight failed', result.stderr)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((target / f'{role}.json').exists())
                self.assert_success(run(*options, env=self.environment))
                self.assertEqual((target / f'{role}.json').read_bytes(), config.read_bytes())
        self.assertEqual({p.name for p in target.iterdir()},
                         {'node.json', 'agent.json', 'dashboard.json', 'proxy.json'})

    def test_certificate_operations_without_system_openssl(self):
        # Fail every OpenSSL invocation, even on hosts where it is installed.
        openssl = self.tools / 'openssl'
        openssl.write_text('#!/bin/sh\necho "unexpected openssl invocation" >&2\nexit 99\n')
        openssl.chmod(0o755)
        for role in ('node', 'agent', 'dashboard'):
            with self.subTest(role=role):
                self.assert_success(self.install(role, None, '--dry-run'))
                self.assert_success(self.install(role))
                self.assert_success(self.install(role))
                self.assert_success(self.provision(role, '--remove-certs',
                                                   '--cert-dir', str(self.target)))
                result = self.install(role, None, '--dry-run', '--verify-certs')
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('unexpected openssl invocation', result.stderr)

    def test_verify_host_opts_in_to_certificate_validation(self):
        self.assert_success(self.install('node', None, '--dry-run',
                                         '--verify-host', 'node.example.test', '--verify-host', '127.0.0.1'))
        result = self.install('node', self.deploy / 'node-slave-1.zip', '--dry-run',
                              '--verify-host', '192.0.2.3', '--verify-host', '127.0.0.1')
        self.assertNotEqual(result.returncode, 0)
        result = self.install('node', None, '--dry-run', '--verify-host', 'wrong.example.test')
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.target.exists())


if __name__ == '__main__':
    unittest.main()
