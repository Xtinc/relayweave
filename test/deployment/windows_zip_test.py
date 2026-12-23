"""Exercise the real CPack ZIP rules with tiny stand-ins for the three executables."""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[2]


class WindowsZipTest(unittest.TestCase):
    def test_component_archives(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'zip source'
            build = Path(directory) / 'zip build'
            roles = ('node', 'agent', 'proxy')
            shutil.copytree(ROOT / 'cmake', source / 'cmake')
            (source / 'scripts').mkdir()
            shutil.copyfile(ROOT / 'scripts/start-agent.ps1', source / 'scripts/start-agent.ps1')
            for role in roles:
                (source / role).mkdir()
                config = Path(role) / f'{role}.example.json'
                shutil.copyfile(ROOT / config, source / config)
            (source / 'main.cpp').write_text('int main() { return 0; }\n')
            (source / 'CMakeLists.txt').write_text('''cmake_minimum_required(VERSION 3.22)
project(relayweave VERSION 1.2.3 LANGUAGES CXX)
set(WIN32 ON)
set(CMAKE_CXX_COMPILER_ARCHITECTURE_ID x64)
foreach(role IN ITEMS node agent proxy)
    add_executable(relayweave_${role} main.cpp)
    set_target_properties(relayweave_${role} PROPERTIES OUTPUT_NAME relayweave-${role} SUFFIX ".exe")
endforeach()
include(cmake/Packaging.cmake)
''')
            for command in (['cmake', '-S', source, '-B', build],
                            ['cmake', '--build', build, '--config', 'Release'],
                            ['cpack', '--config', build / 'CPackConfig.cmake', '-C', 'Release']):
                result = subprocess.run(command, capture_output=True, text=True, cwd=directory, timeout=60)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            archives = build / 'packages'
            self.assertEqual(len(list(archives.glob('*.zip'))), 3)
            for role in roles:
                folder = f'relayweave-{role}'
                with zipfile.ZipFile(archives / f'{folder}_1.2.3_windows_amd64.zip') as archive:
                    expected = {f'{folder}.exe', f'{role}.json'}
                    if role == 'agent':
                        expected.add('start-agent.ps1')
                    if role != 'proxy':
                        expected.add('certs/')
                        config = json.loads(archive.read(f'{folder}/{role}.json'))
                        for key, value in config['certificate'].items():
                            if key != 'server_name':
                                self.assertTrue(value.startswith('certs/'), value)
                    names = set(archive.namelist()) - {folder + '/'}
                    self.assertEqual(names, {f'{folder}/{name}' for name in expected})


if __name__ == '__main__':
    unittest.main()
