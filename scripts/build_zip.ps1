#Requires -Version 5.1
param(
    [ValidateSet('x64', 'Win32', 'ARM64')]
    [string]$Architecture,
    [string]$BuildDir,
    [ValidateRange(1, 256)]
    [int]$Jobs = 2,
    [ValidateNotNullOrEmpty()]
    [string]$OpenSSLRoot
)

$ErrorActionPreference = 'Stop'
$source = Split-Path -Parent $PSScriptRoot
if (-not $BuildDir) {
    $BuildDir = Join-Path $source 'build-zip'
    if ($OpenSSLRoot) { $BuildDir += '-dynamic' }
    if ($Architecture) { $BuildDir += "-$Architecture" }
}
$BuildDir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($BuildDir)

$platformArgs = @()
if ($Architecture) { $platformArgs = @('-A', $Architecture) }
$opensslArgs = @('-DOPENSSL_USE_STATIC_LIBS=ON')
if ($OpenSSLRoot) {
    $root = (Resolve-Path -LiteralPath $OpenSSLRoot).ProviderPath
    $opensslArgs = @('-DOPENSSL_USE_STATIC_LIBS=OFF', "-DOPENSSL_ROOT_DIR:PATH=$root")
}
& cmake -S $source -B $BuildDir @platformArgs -DCMAKE_BUILD_TYPE=Release `
    -DBUILD_TESTING=OFF -DBUILD_BENCHMARKS=OFF -DBUILD_SHARED_LIBS=OFF `
    @opensslArgs -DENABLE_IO_URING=OFF '-DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded'
if ($LASTEXITCODE -ne 0) { throw 'CMake configuration failed' }
& cmake --build $BuildDir --config Release --parallel $Jobs
if ($LASTEXITCODE -ne 0) { throw 'Release build failed' }
& cpack --config (Join-Path $BuildDir 'CPackConfig.cmake') -C Release -G ZIP
if ($LASTEXITCODE -ne 0) { throw 'ZIP packaging failed' }

$packages = Join-Path $BuildDir 'packages'
Write-Host "Packages written to $packages"
