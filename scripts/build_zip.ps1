#Requires -Version 5.1
param(
    [ValidateSet('x64', 'Win32', 'ARM64')]
    [string]$Architecture = 'x64',
    [string]$BuildDir,
    [ValidateRange(1, 256)]
    [int]$Jobs = 2
)

$ErrorActionPreference = 'Stop'
$source = Split-Path -Parent $PSScriptRoot
if (-not $BuildDir) {
    $BuildDir = Join-Path $source "build-zip-$Architecture"
}
$BuildDir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($BuildDir)
$arch = @{ x64 = 'amd64'; Win32 = 'x86'; ARM64 = 'arm64' }[$Architecture]
Get-Command dumpbin.exe -ErrorAction Stop | Out-Null

& cmake -S $source -B $BuildDir -G 'Visual Studio 17 2022' -A $Architecture `
    -DBUILD_TESTING=OFF -DBUILD_BENCHMARKS=OFF -DBUILD_SHARED_LIBS=OFF `
    -DOPENSSL_USE_STATIC_LIBS=ON -DENABLE_IO_URING=OFF '-DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded'
if ($LASTEXITCODE -ne 0) { throw 'CMake configuration failed' }
& cmake --build $BuildDir --config Release --parallel $Jobs
if ($LASTEXITCODE -ne 0) { throw 'Release build failed' }
& cpack --config (Join-Path $BuildDir 'CPackConfig.cmake') -C Release -G ZIP
if ($LASTEXITCODE -ne 0) { throw 'ZIP packaging failed' }

$packages = Join-Path $BuildDir 'packages'
$version = (Select-String -LiteralPath (Join-Path $BuildDir 'CMakeCache.txt') `
    -Pattern '^CMAKE_PROJECT_VERSION:STATIC=(.+)$').Matches[0].Groups[1].Value
$temp = Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString())
New-Item -ItemType Directory -Path $temp | Out-Null
try {
    foreach ($role in 'node', 'agent', 'proxy') {
        $name = "relayweave-$role"
        $zip = Join-Path $packages "${name}_${version}_windows_${arch}.zip"
        Expand-Archive -LiteralPath $zip -DestinationPath $temp
        $exe = Join-Path $temp "$name\$name.exe"
        $deps = & dumpbin.exe /NOLOGO /DEPENDENTS $exe
        if ($LASTEXITCODE -ne 0) { throw "Cannot inspect $exe" }
        if ($deps -match '^\s*(libssl|libcrypto|msvcp\d|vcruntime|concrt\d|relayweave).*\.dll\s*$') {
            throw "Unexpected DLL dependency for $name`n$deps"
        }
        & $exe --version
        if ($LASTEXITCODE -ne 0) { throw "Cannot start $name" }
    }
}
finally {
    Remove-Item -LiteralPath $temp -Recurse -Force
}
Write-Host "Packages written to $packages"
