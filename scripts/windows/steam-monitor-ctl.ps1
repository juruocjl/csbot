<#
.SYNOPSIS
    Start / stop / inspect the Steam Monitor node service (steam_monitor_js) on Windows.

.DESCRIPTION
    The service runs as:
        node.exe --max-old-space-size=96 <WorkDir>\src\index.js
    with the working directory set to WorkDir, stdout/stderr redirected into LogDir
    and a PID file kept at <WorkDir>\.csbot-steam-monitor.pid.

    Why the absolute script path: the child command line then contains both
    "steam_monitor" and "index.js", which is exactly what this script checks before
    treating a PID as ours. A relative "src/index.js" would not be identifiable.

    start  is idempotent: a live PID file (node.exe + steam_monitor + index.js in the
           command line) is reported and left alone. A lost PID file is recovered by
           adopting the node process that runs this exact index.js, so the 5-minute
           watchdog in register-tasks.ps1 cannot spawn duplicates.
    stop   only kills the process recorded in the PID file, and only after verifying
           that it is node.exe running steam_monitor's index.js. Other node.exe
           processes (llbot, editors, dev servers) are never touched.
    status prints running/stopped and the PID; exit code is always 0.

    -EnvFile (optional) is a KEY=VALUE file. Empty lines and lines starting with '#'
    are skipped, surrounding single/double quotes are stripped, and the values are
    injected into the child process environment only. They are never printed, never
    written to a log and never placed on a command line.

    Output is ASCII-only English so Windows PowerShell 5.1 and PowerShell 7 render
    it identically.

.PARAMETER Action
    start | stop | status

.PARAMETER WorkDir
    steam_monitor_js checkout. Default: resolved from this script's location as
    <csbot>\..\steam_monitor_js (steam_monitor_js is a sibling of the csbot repo).
    A legacy two-level fallback is tried as well.

.PARAMETER EnvFile
    Optional KEY=VALUE file with extra environment variables for the node process.

.PARAMETER LogDir
    Log directory. Default: <WorkDir>\logs (created on demand).

.PARAMETER PidFile
    PID file path. Default: <WorkDir>\.csbot-steam-monitor.pid.
#>
[CmdletBinding()]
param(
    [ValidateSet('start', 'stop', 'status')]
    [string]$Action,

    [string]$WorkDir,

    [string]$EnvFile,

    [string]$LogDir,

    [string]$PidFile
)

$ErrorActionPreference = 'Stop'

function Stop-WithError {
    param([string]$Message)
    [Console]::Error.WriteLine('ERROR: ' + $Message)
    exit 1
}

function Resolve-ExistingDirectory {
    param([string]$Path, [string]$Name)
    if ([string]::IsNullOrWhiteSpace($Path)) {
        Stop-WithError ("{0} is required." -f $Name)
    }
    if (-not (Test-Path -LiteralPath $Path -PathType Container)) {
        Stop-WithError ("{0} does not exist or is not a directory: {1}" -f $Name, $Path)
    }
    return (Resolve-Path -LiteralPath $Path).Path
}

if ([string]::IsNullOrWhiteSpace($Action)) {
    Stop-WithError 'Action is required. Use one of: start, stop, status.'
}

# --- resolve WorkDir --------------------------------------------------------
# Layout on disk:
#   C:\Users\<user>\Documents\csbot\            (parent repo / workspace)
#       csbot\                                  (this repository; bot.py, .venv)
#           scripts\windows\                    ($PSScriptRoot)
#       steam_monitor_js\                       (sibling of the csbot repo)
# => from $PSScriptRoot the sibling is THREE levels up, not two.
if ([string]::IsNullOrWhiteSpace($WorkDir)) {
    $candidates = @(
        (Join-Path $PSScriptRoot '..\..\..\steam_monitor_js'),
        (Join-Path $PSScriptRoot '..\..\steam_monitor_js')
    )
    foreach ($candidate in $candidates) {
        $candidatePath = [System.IO.Path]::GetFullPath($candidate)
        if (Test-Path -LiteralPath (Join-Path $candidatePath 'src\index.js') -PathType Leaf) {
            $WorkDir = $candidatePath
            break
        }
    }
    if ([string]::IsNullOrWhiteSpace($WorkDir)) {
        Stop-WithError ("Could not locate steam_monitor_js. Pass -WorkDir explicitly. Looked in: {0}" -f ($candidates -join '; '))
    }
}

$WorkDir = Resolve-ExistingDirectory -Path $WorkDir -Name 'WorkDir'
$entryScript = Join-Path $WorkDir 'src\index.js'
if (-not (Test-Path -LiteralPath $entryScript -PathType Leaf)) {
    Stop-WithError ("Steam Monitor entry script not found: {0}" -f $entryScript)
}

if ([string]::IsNullOrWhiteSpace($LogDir)) {
    $LogDir = Join-Path $WorkDir 'logs'
}
if ([string]::IsNullOrWhiteSpace($PidFile)) {
    $PidFile = Join-Path $WorkDir '.csbot-steam-monitor.pid'
}
else {
    $PidFile = [System.IO.Path]::GetFullPath($PidFile)
}
$PidDirectory = Split-Path -Parent $PidFile
if (-not [string]::IsNullOrWhiteSpace($PidDirectory) -and -not (Test-Path -LiteralPath $PidDirectory -PathType Container)) {
    Stop-WithError ("PidFile directory does not exist: {0}" -f $PidDirectory)
}

function Get-ProcessInfo {
    param([int]$TargetProcessId)
    try {
        return Get-CimInstance -ClassName Win32_Process -Filter ("ProcessId = {0}" -f $TargetProcessId) -ErrorAction Stop
    }
    catch {
        return $null
    }
}

function Test-SteamMonitorProcess {
    param($ProcessInfo)
    if ($null -eq $ProcessInfo) {
        return $false
    }
    if ([string]$ProcessInfo.Name -ne 'node.exe') {
        return $false
    }
    $commandLine = [string]$ProcessInfo.CommandLine
    if ([string]::IsNullOrWhiteSpace($commandLine)) {
        return $false
    }
    if ($commandLine -notmatch 'index\.js') {
        return $false
    }
    if ($commandLine -notmatch 'steam_monitor') {
        return $false
    }
    return $true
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

function Read-EnvFileMap {
    param([string]$Path)
    $values = @{}
    $invalid = 0
    foreach ($line in [System.IO.File]::ReadAllLines($Path)) {
        $trimmed = $line.Trim()
        if ($trimmed.Length -eq 0) { continue }
        if ($trimmed.StartsWith('#')) { continue }
        $separatorIndex = $trimmed.IndexOf('=')
        if ($separatorIndex -lt 1) {
            $invalid++
            continue
        }
        $key = $trimmed.Substring(0, $separatorIndex).Trim()
        if ($key.Length -eq 0) {
            $invalid++
            continue
        }
        $value = $trimmed.Substring($separatorIndex + 1)
        if ($value.Length -ge 2) {
            $firstCharacter = $value.Substring(0, 1)
            $lastCharacter = $value.Substring($value.Length - 1, 1)
            if (($firstCharacter -eq '"' -and $lastCharacter -eq '"') -or
                ($firstCharacter -eq "'" -and $lastCharacter -eq "'")) {
                $value = $value.Substring(1, $value.Length - 2)
            }
        }
        $values[$key] = $value
    }
    return [pscustomobject]@{ Map = $values; Invalid = $invalid }
}

# --- actions ----------------------------------------------------------------

if ($Action -eq 'start') {

    $existingPid = Read-PidFile -Path $PidFile
    if ($null -ne $existingPid) {
        $existingProcess = Get-ProcessInfo -TargetProcessId $existingPid
        if (Test-SteamMonitorProcess -ProcessInfo $existingProcess) {
            Write-Host ("Steam Monitor is already running (PID {0})." -f $existingPid)
            exit 0
        }
        Write-Host 'Removing stale Steam Monitor PID file.'
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
    }

    # Recover from a lost PID file: adopt the node process running this exact entry
    # script instead of starting a second copy.
    $entryPattern = [regex]::Escape($entryScript)
    $runningInstances = @(
        Get-CimInstance -ClassName Win32_Process -Filter "Name = 'node.exe'" -ErrorAction SilentlyContinue |
            Where-Object {
                (Test-SteamMonitorProcess -ProcessInfo $_) -and
                ([string]$_.CommandLine -match $entryPattern)
            }
    )
    if ($runningInstances.Count -ge 1) {
        $adoptedPid = [int]$runningInstances[0].ProcessId
        Write-PidFile -Path $PidFile -TargetProcessId $adoptedPid
        Write-Host ("Steam Monitor is already running (PID {0}, PID file recovered)." -f $adoptedPid)
        exit 0
    }

    $nodeCommand = Get-Command node.exe -ErrorAction SilentlyContinue
    if ($null -eq $nodeCommand) {
        Stop-WithError 'node.exe was not found on PATH. Install Node.js or add it to PATH.'
    }
    $nodeExe = $nodeCommand.Source

    if (-not (Test-Path -LiteralPath $LogDir -PathType Container)) {
        New-Item -ItemType Directory -Path $LogDir -Force | Out-Null
    }
    $stdoutLog = Join-Path $LogDir 'steam-monitor.out.log'
    $stderrLog = Join-Path $LogDir 'steam-monitor.err.log'

    $environmentVariables = @{}
    if (-not [string]::IsNullOrWhiteSpace($EnvFile)) {
        if (-not (Test-Path -LiteralPath $EnvFile -PathType Leaf)) {
            Stop-WithError ("EnvFile not found: {0}" -f $EnvFile)
        }
        $envPath = (Resolve-Path -LiteralPath $EnvFile).Path
        $parsedEnv = Read-EnvFileMap -Path $envPath
        $environmentVariables = $parsedEnv.Map
        if ($parsedEnv.Invalid -gt 0) {
            Write-Warning ("Skipped {0} malformed EnvFile line(s). Values are never printed." -f $parsedEnv.Invalid)
        }
    }

    $previousEnvironment = @{}
    foreach ($key in $environmentVariables.Keys) {
        $previousEnvironment[$key] = [Environment]::GetEnvironmentVariable($key, 'Process')
        [Environment]::SetEnvironmentVariable($key, [string]$environmentVariables[$key], 'Process')
    }
    try {
        $nodeArguments = @('--max-old-space-size=96', ('"' + $entryScript + '"'))
        $nodeProcess = Start-Process -FilePath $nodeExe -ArgumentList $nodeArguments -WorkingDirectory $WorkDir -WindowStyle Hidden -RedirectStandardOutput $stdoutLog -RedirectStandardError $stderrLog -PassThru
    }
    finally {
        foreach ($key in $previousEnvironment.Keys) {
            [Environment]::SetEnvironmentVariable($key, $previousEnvironment[$key], 'Process')
        }
    }

    $newPid = [int]$nodeProcess.Id
    Write-PidFile -Path $PidFile -TargetProcessId $newPid
    Start-Sleep -Milliseconds 1500
    $nodeProcess.Refresh()
    if ($nodeProcess.HasExited) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Stop-WithError ("Steam Monitor exited immediately (exit code {0}). Check {1} and {2}." -f $nodeProcess.ExitCode, $stdoutLog, $stderrLog)
    }

    Write-Host ("Steam Monitor started (PID {0}). Logs: {1}" -f $newPid, $LogDir)
    exit 0
}

if ($Action -eq 'stop') {

    if (-not (Test-Path -LiteralPath $PidFile -PathType Leaf)) {
        Write-Host 'Steam Monitor is not running (no PID file).'
        exit 0
    }
    $targetPid = Read-PidFile -Path $PidFile
    if ($null -eq $targetPid) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Write-Host 'Steam Monitor is not running (invalid PID file removed).'
        exit 0
    }
    $targetProcess = Get-ProcessInfo -TargetProcessId $targetPid
    if (-not (Test-SteamMonitorProcess -ProcessInfo $targetProcess)) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Write-Host 'Steam Monitor is not running (stale PID file removed; no matching node process).'
        exit 0
    }

    Write-Host ("Stopping Steam Monitor (PID {0}) ..." -f $targetPid)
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
    Write-Host ("Steam Monitor stopped (PID {0})." -f $targetPid)
    exit 0
}

if ($Action -eq 'status') {

    $statusPid = Read-PidFile -Path $PidFile
    $statusProcess = $null
    if ($null -ne $statusPid) {
        $statusProcess = Get-ProcessInfo -TargetProcessId $statusPid
    }
    if (Test-SteamMonitorProcess -ProcessInfo $statusProcess) {
        Write-Host ("Steam Monitor: running (PID {0}, WorkDir: {1}, Logs: {2}, PidFile: {3})" -f $statusPid, $WorkDir, $LogDir, $PidFile)
    }
    else {
        Write-Host ("Steam Monitor: stopped (WorkDir: {0}, Logs: {1}, PidFile: {2})" -f $WorkDir, $LogDir, $PidFile)
    }
    exit 0
}

Stop-WithError ("Unsupported action: {0}" -f $Action)
