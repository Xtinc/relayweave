"""Exercise the real CPack ZIP rules with tiny stand-ins for the three executables."""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[2]
ROLES = ('node', 'agent', 'proxy')


class WindowsZipTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.source = Path(directory.name) / 'zip source'
        self.build = Path(directory.name) / 'zip build'
        shutil.copytree(ROOT / 'cmake', self.source / 'cmake')
        shutil.copyfile(ROOT / 'revoked.example.json', self.source / 'revoked.example.json')
        (self.source / 'scripts').mkdir()
        shutil.copyfile(ROOT / 'scripts/start-agent.ps1', self.source / 'scripts/start-agent.ps1')
        for role in ROLES:
            (self.source / role).mkdir()
            for config in (ROOT / role).glob('*.example.json'):
                shutil.copyfile(config, self.source / role / config.name)
        (self.source / 'main.cpp').write_text('int main() { return 0; }\n')
        (self.source / 'CMakeLists.txt').write_text('''cmake_minimum_required(VERSION 3.22)
project(relayweave VERSION 1.2.3 LANGUAGES CXX)
option(OPENSSL_USE_STATIC_LIBS "Build vendor OpenSSL" ON)
set(WIN32 ON)
set(CMAKE_CXX_COMPILER_ARCHITECTURE_ID x64)
if(NOT OPENSSL_USE_STATIC_LIBS)
    # Use FindOpenSSL's MSVC lookup on Linux too, without linking the dummy import libraries.
    set(MSVC ON)
    set(UNIX OFF)
    set(CMAKE_FIND_LIBRARY_PREFIXES "")
    set(CMAKE_FIND_LIBRARY_SUFFIXES ".lib")
    include(cmake/OpenSSL.cmake)
    relayweave_setup_openssl()
    file(GENERATE OUTPUT "${CMAKE_BINARY_DIR}/imports-$<CONFIG>.txt"
        CONTENT "$<TARGET_FILE:OpenSSL::Crypto>\\n$<TARGET_FILE:OpenSSL::SSL>\\n")
endif()
foreach(role IN ITEMS node agent proxy)
    add_executable(relayweave_${role} main.cpp)
    set_target_properties(relayweave_${role} PROPERTIES OUTPUT_NAME relayweave-${role} SUFFIX ".exe")
endforeach()
include(cmake/Packaging.cmake)
''')

    def command(self, *args, success=True):
        result = subprocess.run(args, capture_output=True, text=True, cwd=self.source.parent, timeout=60)
        self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
        return result.stdout + result.stderr

    def openssl(self, name, suffix):
        prefix = self.source / name
        for directory in ('include/openssl', 'lib', 'bin'):
            (prefix / directory).mkdir(parents=True)
        (prefix / 'include/openssl/ssl.h').touch()
        (prefix / 'include/openssl/opensslv.h').write_text('#define OPENSSL_VERSION_STR "3.5.9"\n')
        (prefix / 'bin/unrelated.dll').touch()
        (prefix / 'bin/libssl-3-arm64.dll').touch()
        for library in ('libssl', 'libcrypto'):
            (prefix / f'lib/{library}.lib').touch()
            (prefix / f'bin/{library}{suffix}.dll').write_bytes(name.encode())
        return prefix

    def configure(self, prefix=None):
        args = ['-DOPENSSL_USE_STATIC_LIBS=ON'] if prefix is None else [
            '-DOPENSSL_USE_STATIC_LIBS=OFF', f'-DOPENSSL_ROOT_DIR:PATH={prefix}']
        self.command('cmake', '-S', self.source, '-B', self.build, '-DCMAKE_BUILD_TYPE=Release', *args)

    def package(self, success=True):
        self.command('cmake', '--build', self.build, '--config', 'Release')
        return self.command('cpack', '--config', self.build / 'CPackConfig.cmake', '-C', 'Release',
                            success=success)

    def check_packages(self, dlls=None):
        self.package()
        archives = self.build / 'packages'
        self.assertEqual(len(list(archives.glob('*.zip'))), 3)
        for role in ROLES:
            folder = f'relayweave-{role}'
            with zipfile.ZipFile(archives / f'{folder}_1.2.3_windows_amd64.zip') as archive:
                expected = {f'{folder}.exe', f'{role}.json'}
                for dll, data in (dlls or {}).items():
                    expected.add(dll)
                    self.assertEqual(archive.read(f'{folder}/{dll}'), data)
                if role == 'agent':
                    expected.add('start-agent.ps1')
                    script = archive.read(f'{folder}/start-agent.ps1')
                    self.assertEqual(script, (ROOT / 'scripts/start-agent.ps1').read_bytes())
                if role != 'proxy':
                    config = json.loads(archive.read(f'{folder}/{role}.json'))
                    expected.update(('certs/', 'revoked.example.json'))
                    self.assertNotIn(config['certificate']['revoked_file'], expected)
                    expected.update({'node.slave.example.json', 'node.minimal.example.json'} if role == 'node' else {
                        'agent.producer.example.json', 'agent.consumer.example.json', 'agent.dashboard.example.json'})
                    for key, value in config['certificate'].items():
                        if key not in ('server_name', 'revoked_file'):
                            self.assertTrue(value.startswith('certs/'), value)
                names = set(archive.namelist()) - {folder + '/'}
                self.assertEqual(names, {f'{folder}/{name}' for name in expected})

    def test_component_archives(self):
        self.configure()
        self.check_packages()

    def test_dynamic_dlls_follow_root_and_are_removed_in_static_mode(self):
        for name, suffix in [('OpenSSL A', '-3-x64'), ('OpenSSL B', '-3')]:
            prefix = self.openssl(name, suffix)
            self.configure(prefix)
            imports = (self.build / 'imports-Release.txt').read_text().splitlines()
            self.assertEqual(imports, [(prefix / f'lib/{lib}.lib').as_posix()
                                       for lib in ('libcrypto', 'libssl')])
            self.check_packages({f'{lib}{suffix}.dll': name.encode() for lib in ('libcrypto', 'libssl')})
        self.configure()
        self.check_packages()

    def test_missing_dll_rejected(self):
        prefix = self.openssl('OpenSSL', '-3-x64')
        (prefix / 'bin/libssl-3-x64.dll').unlink()
        self.configure(prefix)
        output = self.package(success=False)
        self.assertIn('Missing matching libssl and libcrypto DLLs', output)


if __name__ == '__main__':
    unittest.main()
