<#
.SYNOPSIS
    Start / stop / inspect the local Matrix push proxy (matrix_push_proxy.py) on Windows.

.DESCRIPTION
    The proxy listens on <BindHost>:<Port> for the tailnet client (cgserver's
    Tuwunel push sync) and forwards the allowlisted Matrix push traffic through
    the local Clash instance (<UpstreamProxy>, default http://127.0.0.1:7897).

    The service runs as:
        python.exe <repo>\scripts\matrix_push_proxy.py --host <BindHost> --port <Port> --upstream-proxy <UpstreamProxy>
    with stdout/stderr redirected into LogDir and a PID file kept at
    <repo>\.csbot-matrix-push-proxy.pid.

    start   is idempotent: a live PID file (a python process whose command line runs
            matrix_push_proxy.py) is reported and left alone. A lost PID file is
            recovered by adopting the python process that runs this exact script,
            so the 5-minute watchdog in register-tasks.ps1 cannot spawn duplicates.
    stop    only kills the process recorded in the PID file, and only after verifying
            that it is python running matrix_push_proxy.py. Other python processes
            (bot.py, dev servers) are never touched.
    restart is stop followed by start.
    status  prints running/stopped; exit code is always 0.

    Passing an empty -UpstreamProxy keeps the legacy direct-connect behaviour.

    Output is ASCII-only English so Windows PowerShell 5.1 and PowerShell 7 render
    it identically.

.PARAMETER Action
    start | stop | status | restart

.PARAMETER BindHost
    Address the proxy binds to. Default: 100.114.230.23 (Tailnet). Wildcard
    addresses are rejected, so the proxy is never exposed beyond the tailnet.

.PARAMETER Port
    Listening port. Default: 18080.

.PARAMETER UpstreamProxy
    HTTP proxy used for the upstream hop. Default: http://127.0.0.1:7897 (local
    Clash). Empty string means direct connections.

.PARAMETER PythonExe
    Python interpreter. Default: <repo>\.venv\Scripts\python.exe when present,
    otherwise python.exe from PATH.

.PARAMETER LogDir
    Log directory. Default: <repo>\logs (created on demand).

.PARAMETER PidFile
    PID file path. Default: <repo>\.csbot-matrix-push-proxy.pid.
#>
[CmdletBinding()]
param(
    [ValidateSet('start', 'stop', 'status', 'restart')]
    [string]$Action,

    [string]$BindHost = '100.114.230.23',

    [ValidateRange(1, 65535)]
    [int]$Port = 18080,

    [string]$UpstreamProxy = 'http://127.0.0.1:7897',

    [string]$PythonExe,

    [string]$LogDir,

    [string]$PidFile
)

$ErrorActionPreference = 'Stop'

function Stop-WithError {
    param([string]$Message)
    [Console]::Error.WriteLine('ERROR: ' + $Message)
    exit 1
}

# <csbot>\scripts\windows\..\.. = <csbot> (bot.py, .venv)
$repoRoot = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\..'))
if (-not (Test-Path -LiteralPath (Join-Path $repoRoot 'bot.py') -PathType Leaf)) {
    Stop-WithError ("bot.py not found; unexpected repository layout: {0}" -f $repoRoot)
}
$proxyScript = Join-Path $repoRoot 'scripts\matrix_push_proxy.py'
if (-not (Test-Path -LiteralPath $proxyScript -PathType Leaf)) {
    Stop-WithError ("Proxy script not found: {0}" -f $proxyScript)
}

if ([string]::IsNullOrWhiteSpace($Action)) {
    Stop-WithError 'Action is required. Use one of: start, stop, status, restart.'
}

# --- validate arguments -----------------------------------------------------

$BindHost = $BindHost.Trim()
if ([string]::IsNullOrWhiteSpace($BindHost) -or $BindHost -in @('*', '0.0.0.0', '::', '[::]')) {
    Stop-WithError 'BindHost must be a concrete address; wildcard binds are refused.'
}
if ($BindHost -match '\s') {
    Stop-WithError 'BindHost must not contain whitespace.'
}

$UpstreamProxy = $UpstreamProxy.Trim()
if ($UpstreamProxy.Length -gt 0) {
    if ($UpstreamProxy -notmatch '^http://[^\s/]+(:\d{1,5})?/?$') {
        Stop-WithError ("UpstreamProxy must look like http://host:port (got: {0})" -f $UpstreamProxy)
    }
    if ($UpstreamProxy.EndsWith('/')) {
        $UpstreamProxy = $UpstreamProxy.Substring(0, $UpstreamProxy.Length - 1)
    }
}

if ([string]::IsNullOrWhiteSpace($PythonExe)) {
    $venvPython = Join-Path $repoRoot '.venv\Scripts\python.exe'
    if (Test-Path -LiteralPath $venvPython -PathType Leaf) {
        $PythonExe = $venvPython
    }
    else {
        $pythonCommand = Get-Command python.exe -ErrorAction SilentlyContinue
        if ($null -eq $pythonCommand) {
            Stop-WithError 'python.exe was not found on PATH. Pass -PythonExe explicitly.'
        }
        $PythonExe = $pythonCommand.Source
    }
}
if (-not (Test-Path -LiteralPath $PythonExe -PathType Leaf)) {
    Stop-WithError ("PythonExe not found: {0}" -f $PythonExe)
}

if ([string]::IsNullOrWhiteSpace($LogDir)) {
    $LogDir = Join-Path $repoRoot 'logs'
}
if ([string]::IsNullOrWhiteSpace($PidFile)) {
    $PidFile = Join-Path $repoRoot '.csbot-matrix-push-proxy.pid'
}
else {
    $PidFile = [System.IO.Path]::GetFullPath($PidFile)
}
$PidDirectory = Split-Path -Parent $PidFile
if (-not [string]::IsNullOrWhiteSpace($PidDirectory) -and
    -not (Test-Path -LiteralPath $PidDirectory -PathType Container)) {
    Stop-WithError ("PidFile directory does not exist: {0}" -f $PidDirectory)
}

# --- process helpers --------------------------------------------------------

function Get-ProcessInfo {
    param([int]$TargetProcessId)
    try {
        return Get-CimInstance -ClassName Win32_Process -Filter ("ProcessId = {0}" -f $TargetProcessId) -ErrorAction Stop
    }
    catch {
        return $null
    }
}

function Test-ProxyProcess {
    param($ProcessInfo)
    if ($null -eq $ProcessInfo) {
        return $false
    }
    if ([string]$ProcessInfo.Name -notmatch '^python(w)?\.exe$') {
        return $false
    }
    $commandLine = [string]$ProcessInfo.CommandLine
    if ([string]::IsNullOrWhiteSpace($commandLine)) {
        return $false
    }
    if ($commandLine -notmatch 'matrix_push_proxy\.py') {
        return $false
    }
    return $true
}

function Get-TrackedProcesses {
    $entryPattern = [regex]::Escape($proxyScript)
    return @(
        Get-CimInstance -ClassName Win32_Process -Filter "Name LIKE 'python%'" -ErrorAction SilentlyContinue |
            Where-Object {
                (Test-ProxyProcess -ProcessInfo $_) -and
                ([string]$_.CommandLine -match $entryPattern)
            }
    )
}

function Read-PidFile {
    param([string]$Path)
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        return $null
    }
    try {
        $raw = (Get-Content -LiteralPath $Path -TotalCount 1 -ErrorAction Stop).Trim()
    }
    catch {
        return $null
    }
    $parsed = 0
    if ([int]::TryParse($raw, [ref]$parsed) -and $parsed -gt 0) {
        return $parsed
    }
    return $null
}

function Write-PidFile {
    param([string]$Path, [int]$TargetProcessId)
    Set-Content -LiteralPath $Path -Value ([string]$TargetProcessId) -Encoding ascii
}

# --- actions ----------------------------------------------------------------

function Start-Proxy {

    $existingPid = Read-PidFile -Path $PidFile
    if ($null -ne $existingPid) {
        $existingProcess = Get-ProcessInfo -TargetProcessId $existingPid
        if (Test-ProxyProcess -ProcessInfo $existingProcess) {
            Write-Host ("Matrix push proxy is already running (PID {0})." -f $existingPid)
            return
        }
        Write-Host 'Removing stale Matrix push proxy PID file.'
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
    }

    # Recover from a lost PID file instead of spawning a second copy.
    $runningInstances = @(Get-TrackedProcesses)
    if ($runningInstances.Count -ge 1) {
        $adoptedPid = [int]$runningInstances[0].ProcessId
        Write-PidFile -Path $PidFile -TargetProcessId $adoptedPid
        Write-Host ("Matrix push proxy is already running (PID {0}, PID file recovered)." -f $adoptedPid)
        return
    }

    if (-not (Test-Path -LiteralPath $LogDir -PathType Container)) {
        New-Item -ItemType Directory -Path $LogDir -Force | Out-Null
    }
    $stdoutLog = Join-Path $LogDir 'matrix-push-proxy.out.log'
    $stderrLog = Join-Path $LogDir 'matrix-push-proxy.err.log'

    $proxyArguments = @(
        ('"' + $proxyScript + '"'),
        '--host', $BindHost,
        '--port', [string]$Port
    )
    if ($UpstreamProxy.Length -gt 0) {
        $proxyArguments += @('--upstream-proxy', $UpstreamProxy)
    }

    $proxyProcess = Start-Process -FilePath $PythonExe -ArgumentList $proxyArguments `
        -WorkingDirectory $repoRoot -WindowStyle Hidden `
        -RedirectStandardOutput $stdoutLog -RedirectStandardError $stderrLog -PassThru

    $newPid = [int]$proxyProcess.Id
    Write-PidFile -Path $PidFile -TargetProcessId $newPid
    Start-Sleep -Milliseconds 1500
    $proxyProcess.Refresh()
    if ($proxyProcess.HasExited) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Stop-WithError ("Matrix push proxy exited immediately (exit code {0}). Check {1} and {2}." -f `
                $proxyProcess.ExitCode, $stdoutLog, $stderrLog)
    }

    $upstreamText = if ($UpstreamProxy.Length -gt 0) { $UpstreamProxy } else { 'direct' }
    Write-Host ("Matrix push proxy started (PID {0}, listen {1}:{2}, upstream {3}). Logs: {4}" -f `
            $newPid, $BindHost, $Port, $upstreamText, $LogDir)
}

function Stop-Proxy {

    if (-not (Test-Path -LiteralPath $PidFile -PathType Leaf)) {
        Write-Host 'Matrix push proxy is not running (no PID file).'
        return
    }
    $targetPid = Read-PidFile -Path $PidFile
    if ($null -eq $targetPid) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Write-Host 'Matrix push proxy is not running (invalid PID file removed).'
        return
    }
    $targetProcess = Get-ProcessInfo -TargetProcessId $targetPid
    if (-not (Test-ProxyProcess -ProcessInfo $targetProcess)) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Write-Host 'Matrix push proxy is not running (stale PID file removed; no matching process).'
        return
    }

    Write-Host ("Stopping Matrix push proxy (PID {0}) ..." -f $targetPid)
    & taskkill.exe /PID $targetPid /T /F *> $null
    for ($attempt = 0; $attempt -lt 20; $attempt++) {
        Start-Sleep -Milliseconds 250
        if ($null -eq (Get-ProcessInfo -TargetProcessId $targetPid)) {
            break
        }
    }
    if ($null -ne (Get-ProcessInfo -TargetProcessId $targetPid)) {
        try {
            Stop-Process -Id $targetPid -Force -ErrorAction Stop
        }
        catch {
            Write-Warning ("Could not stop PID {0}: {1}" -f $targetPid, $_.Exception.GetType().Name)
        }
    }
    Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
    Write-Host ("Matrix push proxy stopped (PID {0})." -f $targetPid)
}

function Show-Status {

    $statusPid = Read-PidFile -Path $PidFile
    $statusProcess = $null
    if ($null -ne $statusPid) {
        $statusProcess = Get-ProcessInfo -TargetProcessId $statusPid
    }
    $upstreamText = if ($UpstreamProxy.Length -gt 0) { $UpstreamProxy } else { 'direct' }
    if (Test-ProxyProcess -ProcessInfo $statusProcess) {
        Write-Host ("Matrix push proxy: running (PID {0}, listen {1}:{2}, upstream {3}, Logs: {4}, PidFile: {5})" -f `
                $statusPid, $BindHost, $Port, $upstreamText, $LogDir, $PidFile)
    }
    else {
        Write-Host ("Matrix push proxy: stopped (listen {0}:{1}, upstream {2}, Logs: {3}, PidFile: {4})" -f `
                $BindHost, $Port, $upstreamText, $LogDir, $PidFile)
    }
}

switch ($Action) {
    'start' { Start-Proxy }
    'stop' { Stop-Proxy }
    'status' { Show-Status }
    'restart' { Stop-Proxy; Start-Proxy }
    default { Stop-WithError ("Unsupported action: {0}" -f $Action) }
}
exit 0
