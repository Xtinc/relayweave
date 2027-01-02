#Requires -Version 5.1
[CmdletBinding(DefaultParameterSetName="Run")]
param(
    [string]$AgentPath,
    [string]$ConfigPath,
    [Parameter(ParameterSetName='Run')]
    [string]$ProxyEndpoint = '127.0.0.1:8080',
    [Parameter(Mandatory, ParameterSetName='Restore')]
    [switch]$RestoreProxy,
    [Parameter(Mandatory, ParameterSetName='Direct')]
    [switch]$NoSystemProxy
)

$ErrorActionPreference = 'Stop'
# Windows PowerShell 5.1 can leave $PSScriptRoot empty while binding parameters with -File.
if (!$AgentPath) { $AgentPath = Join-Path $PSScriptRoot 'relayweave-agent.exe' }
if (!$ConfigPath) { $ConfigPath = Join-Path $PSScriptRoot 'agent.json' }
if ($NoSystemProxy) {
    & $AgentPath $ConfigPath
    exit $LASTEXITCODE
}

# WinINet flags control manual proxy, PAC and automatic detection together.
if (-not ('RelayWeaveProxy' -as [type])) {
    Add-Type -TypeDefinition @'
using System;
using System.ComponentModel;
using System.Runtime.InteropServices;
public static class RelayWeaveProxy
{
    [StructLayout(LayoutKind.Explicit, Size = 8)]
    private struct Value {
        [FieldOffset(0)] public uint Number;
        [FieldOffset(0)] public IntPtr Pointer;
    }
    [StructLayout(LayoutKind.Sequential)]
    private struct Option { public uint Id; public Value Value; }
    [StructLayout(LayoutKind.Sequential)]
    private struct OptionList {
        public uint Size;
        public IntPtr Connection;
        public uint Count;
        public uint Error;
        public IntPtr Options;
    }
    [DllImport("wininet.dll", SetLastError = true)]
    private static extern bool InternetQueryOptionW(IntPtr handle, uint option, ref OptionList list, ref uint size);
    [DllImport("wininet.dll", SetLastError = true)]
    private static extern bool InternetSetOptionW(IntPtr handle, uint option, ref OptionList list, uint size);
    [DllImport("wininet.dll", EntryPoint = "InternetSetOptionW", SetLastError = true)]
    private static extern bool Notify(IntPtr handle, uint option, IntPtr buffer, uint size);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool SetConsoleCtrlHandler(IntPtr handler, bool add);
    public static void EnableCtrlC() { Check(SetConsoleCtrlHandler(IntPtr.Zero, false)); }
    private static void Check(bool success) {
        if (!success) throw new Win32Exception(Marshal.GetLastWin32Error());
    }
    public static uint Flags(int flags) {
        var options = new Option[1];
        options[0].Id = flags < 0 ? 10u : 1u;
        options[0].Value.Number = (uint)flags;
        var pinned = GCHandle.Alloc(options, GCHandleType.Pinned);
        try {
            var list = new OptionList {
                Size = (uint)Marshal.SizeOf(typeof(OptionList)), Count = 1,
                Options = pinned.AddrOfPinnedObject()
            };
            uint size = list.Size;
            if (flags < 0) Check(InternetQueryOptionW(IntPtr.Zero, 75, ref list, ref size));
            else {
                Check(InternetSetOptionW(IntPtr.Zero, 75, ref list, size));
                Check(Notify(IntPtr.Zero, 95, IntPtr.Zero, 0));
                Check(Notify(IntPtr.Zero, 37, IntPtr.Zero, 0));
            }
            return options[0].Value.Number;
        }
        finally { pinned.Free(); }
    }
}
'@
}

$key = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Internet Settings'
$directory = Join-Path $env:LOCALAPPDATA 'RelayWeave'
$recovery = Join-Path $directory 'proxy-recovery.dpapi'

function Get-RelayWeaveSettings {
    $current = Get-ItemProperty -LiteralPath $key
    $settings = @{ Flags = [RelayWeaveProxy]::Flags(-1) }
    foreach ($name in @('ProxyServer', 'ProxyOverride', 'AutoConfigURL')) {
        $property = $current.PSObject.Properties[$name]
        $settings[$name] = if ($null -ne $property) { $property.Value } else { $null }
    }
    return [pscustomobject]$settings
}

function Save-RelayWeaveRecovery($state) {
    [IO.Directory]::CreateDirectory($directory) | Out-Null
    if ((Get-Item -LiteralPath $directory).Attributes -band [IO.FileAttributes]::ReparsePoint) {
        throw 'Refusing a redirected recovery directory.'
    }
    $bytes = [Text.Encoding]::UTF8.GetBytes(($state | ConvertTo-Json -Compress))
    $encrypted = [Security.Cryptography.ProtectedData]::Protect(
        $bytes, $null, [Security.Cryptography.DataProtectionScope]::CurrentUser)
    $temporary = Join-Path $directory ([IO.Path]::GetRandomFileName())
    try {
        [IO.File]::WriteAllBytes($temporary, $encrypted)
        [IO.File]::Move($temporary, $recovery)
    }
    finally {
        if (Test-Path -LiteralPath $temporary) { Remove-Item -LiteralPath $temporary }
    }
}

function Restore-RelayWeaveSettings {
    $bytes = [Security.Cryptography.ProtectedData]::Unprotect(
        [IO.File]::ReadAllBytes($recovery), $null, [Security.Cryptography.DataProtectionScope]::CurrentUser)
    $state = [Text.Encoding]::UTF8.GetString($bytes) | ConvertFrom-Json
    $current = Get-RelayWeaveSettings
    foreach ($name in @('Flags', 'ProxyServer', 'ProxyOverride', 'AutoConfigURL')) {
        if ($current.$name -cne $state.Applied.$name) {
            throw "Proxy settings have changed ($name). Nothing restored. Review $recovery manually."
        }
    }
    foreach ($name in @('ProxyServer', 'ProxyOverride')) {
        if ($null -eq $state.Original.$name) {
            if ($null -ne $current.$name) {
                Remove-ItemProperty -LiteralPath $key -Name $name
            }
        } else {
            Set-ItemProperty -LiteralPath $key -Name $name -Type String -Value $state.Original.$name
        }
    }
    [RelayWeaveProxy]::Flags([int]$state.Original.Flags) | Out-Null
    Remove-Item -LiteralPath $recovery
    Write-Host 'Original Windows proxy settings restored.'
}

Add-Type -AssemblyName System.Security
if ($RestoreProxy) {
    if (Test-Path -LiteralPath $recovery) { Restore-RelayWeaveSettings }
    else { Write-Host 'No pending proxy recovery.' }
    exit 0
}

$AgentPath = (Resolve-Path -LiteralPath $AgentPath).ProviderPath
$ConfigPath = (Resolve-Path -LiteralPath $ConfigPath).ProviderPath
if (Test-Path -LiteralPath $recovery) {
    throw "Pending recovery at $recovery. Stop the previous Agent and run: & '$PSCommandPath' -RestoreProxy"
}
if ($ProxyEndpoint -notmatch '^(127(?:\.[0-9]{1,3}){3}|\[::1\]):([1-9][0-9]{0,4})$' -or [int]$Matches[2] -gt 65535) {
    throw 'Use a loopback endpoint such as 127.0.0.1:8080 or [::1]:8080.'
}
$address = $Matches[1].Trim('[', ']')
$wildcard = if ($address -eq '::1') { '::' } else { '0.0.0.0' }
$port = [int]$Matches[2]
$exitCode = 1
# Keep the process handle so PowerShell 5.1 can read the exit code even on early failure.
$startInfo = [Diagnostics.ProcessStartInfo]::new($AgentPath, '"' + $ConfigPath + '"')
$startInfo.UseShellExecute = $false
$startInfo.WorkingDirectory = Split-Path -LiteralPath $ConfigPath
$process = [Diagnostics.Process]::Start($startInfo)
$pending = $false
try {
    $deadline = [DateTime]::UtcNow.AddSeconds(15)
    do {
        if ($process.HasExited) { exit $process.ExitCode }
        $listener = Get-NetTCPConnection -State Listen -LocalAddress @($address, $wildcard) -LocalPort $port `
            -OwningProcess $process.Id -ErrorAction SilentlyContinue
        if ($listener) { break }
        Start-Sleep -Milliseconds 200
    } while ([DateTime]::UtcNow -lt $deadline)
    if (-not $listener -or $process.HasExited) {
        throw "No TCP/TLS forward listening on $ProxyEndpoint. Check forwards or use -NoSystemProxy."
    }
    Write-Host 'Forward endpoint matched. Verify that the target supports HTTP proxy and CONNECT.'

    $original = Get-RelayWeaveSettings
    $applied = [pscustomobject]@{
        Flags = 3
        ProxyServer = "http=$ProxyEndpoint;https=$ProxyEndpoint"
        ProxyOverride = 'localhost;127.*;[::1];<local>'
        AutoConfigURL = $original.AutoConfigURL
    }
    Save-RelayWeaveRecovery @{ Original = $original; Applied = $applied }
    $pending = $true
    Set-ItemProperty -LiteralPath $key -Name ProxyServer -Type String -Value $applied.ProxyServer
    Set-ItemProperty -LiteralPath $key -Name ProxyOverride -Type String -Value $applied.ProxyOverride
    [RelayWeaveProxy]::Flags($applied.Flags) | Out-Null
    Write-Host "HTTP/HTTPS proxy: $ProxyEndpoint. Press Ctrl+C to stop and restore settings."
    [RelayWeaveProxy]::EnableCtrlC()
    while (-not $process.WaitForExit(300)) {}
    $exitCode = $process.ExitCode
}
finally {
    try {
        if ($pending -and (Test-Path -LiteralPath $recovery)) { Restore-RelayWeaveSettings }
    }
    finally {
        # Give the Agent time to handle the same console Ctrl+C event.
        if (-not $process.WaitForExit(2000)) { $process.Kill() }
        $process.Dispose()
    }
}
exit $exitCode
