"""Run provisioning validation without writing host configuration or services."""
import importlib.util
import os
import sys
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / 'scripts/provision_relayweave.sh'
DATA = ROOT / 'test/data'


@unittest.skipUnless(all(importlib.util.find_spec(dep) for dep in ('flask', 'cryptography', 'cbor2')),
                     'Install Dashboard requirements to run component preflight')
class DashboardProvisionTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.work = Path(directory.name)
        for source, target in [
            ('tls_channel_test_ca.pem', 'server-ca.pem'),
            ('tls_channel_test_dashboard.pem', 'client.pem'),
            ('tls_channel_test_dashboard.key', 'client.key'),
        ]:
            shutil.copyfile(DATA / source, self.work / target)
        self.installed = self.work / 'etc/dashboard-certs'
        self.installed.mkdir(parents=True)
        self.config = self.work / 'dashboard.json'
        shutil.copyfile(ROOT / 'examples/dashboard.example.json', self.config)
        launcher = self.work / 'relayweave-dashboard'
        launcher.write_text(f"""#!/bin/sh
exec "{sys.executable}" "{ROOT}/dashboard/dashboard.py" "$@"
""")
        launcher.chmod(0o755)

    def run_script(self, *extra, alias=False):
        script = self.work / 'provision'
        script.write_text(SCRIPT.read_text().replace('/etc/relayweave', str(self.work / 'etc')))
        if alias:
            executable = self.work / 'relayweave-provision-dashboard'
            executable.symlink_to(script)
            command = ['bash', str(executable)]
        else:
            command = ['bash', str(script), 'dashboard']
        bundle = self.work / 'dashboard.zip'
        with zipfile.ZipFile(bundle, 'w') as archive:
            for name in ('server-ca.pem', 'client.pem', 'client.key'):
                if (self.work / name).exists():
                    archive.write(self.work / name, name)
        return subprocess.run(command + ['--install-certs', str(bundle), '--config',
            str(self.config), '--dry-run', *extra], capture_output=True, text=True,
            env=dict(os.environ, PATH=f'{self.work}:{os.environ["PATH"]}'))

    def test_dashboard_and_installed_alias_validate_without_installing(self):
        for alias in [False, True]:
            with self.subTest(alias=alias):
                result = self.run_script(alias=alias)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('Dry run complete', result.stdout)
                self.assertNotIn('Installed configuration', result.stdout)

    def test_mismatched_private_key_is_rejected(self):
        shutil.copyfile(DATA / 'tls_channel_test_server.key', self.work / 'client.key')
        result = self.run_script('--verify-certs')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('KEY_VALUES_MISMATCH', result.stderr)

    def test_three_file_bundle_needs_no_client_ca(self):
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('Dry run complete', result.stdout)

    def test_untrusted_client_certificate_is_rejected(self):
        shutil.copyfile(DATA / 'tls_channel_test_ca.pem', self.installed / 'client-ca.pem')
        result = self.run_script('--verify-certs')
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn('Dry run complete', result.stdout)

    def test_missing_certificate_is_rejected(self):
        (self.work / 'client.pem').unlink()
        result = self.run_script()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Unexpected bundle contents', result.stderr)

    def test_server_verification_option_is_rejected_for_dashboard(self):
        result = self.run_script('--verify-host', 'localhost')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('only to RelayNode', result.stderr)

    def test_staging_uses_installed_client_ca_without_replacing_it(self):
        ca = self.installed / 'client-ca.pem'
        shutil.copyfile(DATA / 'tls_channel_test_client_ca.pem', ca)
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('client_chain=verified', result.stdout)
        self.assertEqual(list(self.installed.iterdir()), [ca])
        self.assertEqual(ca.read_bytes(), (DATA / 'tls_channel_test_client_ca.pem').read_bytes())


if __name__ == '__main__':
    unittest.main()
