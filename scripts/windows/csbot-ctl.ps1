<#
.SYNOPSIS
    Start / stop / inspect the CSBot backend (bot.py) on Windows.

.DESCRIPTION
    start
        Launches <WorkDir>\.venv\Scripts\python.exe <WorkDir>\bot.py with a hidden
        window, working directory WorkDir, stdout/stderr redirected into LogDir and a
        PID file at <WorkDir>\.csbot-backend.pid. The ENVIRONMENT variable (default
        "prod") is set for the child process only, so NoneBot loads .env.<Environment>
        next to bot.py. It is restored immediately afterwards.
        Idempotent: if the PID file points at a live python.exe whose command line
        contains bot.py and this WorkDir, nothing is started. A lost PID file is
        recovered by adopting such a process.
        Before starting it removes stale AI runtime locks - <StateDir>\*.lock, default
        <WorkDir>\data\ai\state.lock - but only when no CSBot backend python process is
        alive. It never kills anything by image name.
    stop
        Ends the process tree recorded in the PID file, but only after verifying that
        it is python.exe running bot.py from this WorkDir. No PID file means success.
    status
        Prints running/stopped, the PID and the log directory. Exit code is always 0.

    Windows cannot read another process's working directory, so "runs from WorkDir"
    is proven through the command line: bot.py is started by absolute path and must
    match WorkDir, which also implies the deployment layout. This keeps unrelated
    python.exe processes (including llbot helpers) out of scope.

    Credentials: this script reads only the KEY=VALUE lines of the files given via
    -EnvFile (or, when omitted, <WorkDir>\.env and <WorkDir>\.env.<Environment> when
    they exist) and exports them to the backend process, because NoneBot reads
    .env.prod through pydantic and does not put those values into os.environ.
    Values are never printed, logged or placed on a command line, and the caller's
    own environment is restored as soon as the child process has been created.

    Output is ASCII-only English so Windows PowerShell 5.1 and PowerShell 7 render it
    identically.

.PARAMETER Action
    start | stop | status

.PARAMETER WorkDir
    CSBot repository root (contains bot.py). Default: two levels above this script,
    i.e. <csbot>\scripts\windows\..\.. = <csbot>.

.PARAMETER Environment
    Value exported as ENVIRONMENT for the backend process. Default: prod.

.PARAMETER LogDir
    Log directory. Default: <WorkDir>\logs (created on demand).

.PARAMETER StateDir
    AI runtime state directory used for stale lock cleanup.
    Default: <WorkDir>\data\ai.

.PARAMETER EnvFile
    One or more KEY=VALUE files whose variables are exported to the backend
    process only. Later files win. Default when omitted: <WorkDir>\.env and
    <WorkDir>\.env.<Environment>, whichever exist.

.PARAMETER PidFile
    PID file path. Default: <WorkDir>\.csbot-backend.pid.
#>
[CmdletBinding()]
param(
    [ValidateSet('start', 'stop', 'status')]
    [string]$Action,

    [string]$WorkDir,

    [string]$Environment = 'prod',

    [string]$LogDir,

    [string]$StateDir,

    [string[]]$EnvFile,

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

if ([string]::IsNullOrWhiteSpace($Environment)) {
    Stop-WithError 'Environment must not be empty.'
}

if ([string]::IsNullOrWhiteSpace($WorkDir)) {
    $WorkDir = Join-Path $PSScriptRoot '..\..'
}
$WorkDir = Resolve-ExistingDirectory -Path $WorkDir -Name 'WorkDir'

$botScript = Join-Path $WorkDir 'bot.py'
if (-not (Test-Path -LiteralPath $botScript -PathType Leaf)) {
    Stop-WithError ("bot.py not found in WorkDir: {0}" -f $botScript)
}

if ([string]::IsNullOrWhiteSpace($PidFile)) {
    $PidFile = Join-Path $WorkDir '.csbot-backend.pid'
}
else {
    $PidFile = [System.IO.Path]::GetFullPath($PidFile)
}
$PidDirectory = Split-Path -Parent $PidFile
if (-not [string]::IsNullOrWhiteSpace($PidDirectory) -and -not (Test-Path -LiteralPath $PidDirectory -PathType Container)) {
    Stop-WithError ("PidFile directory does not exist: {0}" -f $PidDirectory)
}
$PythonExe = Join-Path $WorkDir '.venv\Scripts\python.exe'

if ([string]::IsNullOrWhiteSpace($LogDir)) {
    $LogDir = Join-Path $WorkDir 'logs'
}
if ([string]::IsNullOrWhiteSpace($StateDir)) {
    $StateDir = Join-Path $WorkDir 'data\ai'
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

function Test-BackendProcess {
    param($ProcessInfo)
    if ($null -eq $ProcessInfo) {
        return $false
    }
    if ([string]$ProcessInfo.Name -ne 'python.exe') {
        return $false
    }
    $commandLine = [string]$ProcessInfo.CommandLine
    if ([string]::IsNullOrWhiteSpace($commandLine)) {
        return $false
    }
    if ($commandLine -notmatch 'bot\.py') {
        return $false
    }
    if ($commandLine -notmatch [regex]::Escape($WorkDir)) {
        return $false
    }
    return $true
}

function Get-BackendProcesses {
    $matches = @()
    $candidates = Get-CimInstance -ClassName Win32_Process -Filter "Name = 'python.exe'" -ErrorAction SilentlyContinue
    foreach ($candidate in $candidates) {
        if (Test-BackendProcess -ProcessInfo $candidate) {
            $matches += $candidate
        }
    }
    return $matches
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

function Remove-StaleStateLocks {
    $statePath = $StateDir
    if (-not (Test-Path -LiteralPath $statePath -PathType Container)) {
        Write-Host ("AI state directory not found; nothing to clean: {0}" -f $statePath)
        return
    }
    $statePath = (Resolve-Path -LiteralPath $statePath).Path

    # Hard safety gate: never delete locks while a CSBot backend python is alive.
    $liveBackends = @(Get-BackendProcesses)
    if ($liveBackends.Count -gt 0) {
        Write-Host 'CSBot backend is alive; skipping AI lock cleanup.'
        return
    }

    $lockFiles = @(Get-ChildItem -LiteralPath $statePath -Filter '*.lock' -File -Force -ErrorAction SilentlyContinue)
    if ($lockFiles.Count -eq 0) {
        Write-Host ("No stale lock files found in {0}" -f $statePath)
        return
    }
    foreach ($lockFile in $lockFiles) {
        try {
            Remove-Item -LiteralPath $lockFile.FullName -Force -ErrorAction Stop
            Write-Host ("Removed stale lock: {0}" -f $lockFile.Name)
        }
        catch {
            Write-Warning ("Could not remove stale lock {0}: {1}" -f $lockFile.Name, $_.Exception.GetType().Name)
        }
    }
}

function Read-EnvFileValues {
    # Minimal KEY=VALUE parser for NoneBot-style .env files. Handles comments,
    # `export KEY=...`, single/double quoted values and multi-line quoted values.
    # Values are only ever held in memory and exported to the child process;
    # nothing is printed.
    param([string[]]$Paths)
    $values = [ordered]@{}
    foreach ($path in $Paths) {
        if ([string]::IsNullOrWhiteSpace($path)) {
            continue
        }
        if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
            Stop-WithError ("EnvFile not found: {0}" -f $path)
        }
        $lines = @(Get-Content -LiteralPath $path -ErrorAction Stop)
        $index = 0
        while ($index -lt $lines.Count) {
            $text = ([string]$lines[$index]).Trim()
            $index++
            if ($text.Length -eq 0 -or $text.StartsWith('#')) {
                continue
            }
            if ($text.StartsWith('export ')) {
                $text = $text.Substring(7).Trim()
            }
            $separator = $text.IndexOf('=')
            if ($separator -lt 1) {
                continue
            }
            $name = $text.Substring(0, $separator).Trim()
            $value = $text.Substring($separator + 1).Trim()
            if ($name -notmatch '^[A-Za-z_][A-Za-z0-9_]*$') {
                continue
            }
            $quote = ''
            if ($value.Length -ge 1) {
                $first = $value.Substring(0, 1)
                if ($first -eq '"' -or $first -eq "'") {
                    $quote = $first
                }
            }
            if ($quote -ne '' -and $value.Length -ge 2 -and $value.EndsWith($quote)) {
                $value = $value.Substring(1, $value.Length - 2)
            }
            elseif ($quote -ne '') {
                # Multi-line quoted value: look ahead for the closing quote. When it
                # is not found nearby the key is skipped and the following lines are
                # left alone, so one odd line can never swallow the rest of the file.
                $closing = -1
                $limit = [Math]::Min($lines.Count, $index + 50)
                for ($probe = $index; $probe -lt $limit; $probe++) {
                    if (([string]$lines[$probe]).TrimEnd().EndsWith($quote)) {
                        $closing = $probe
                        break
                    }
                }
                if ($closing -lt 0) {
                    continue
                }
                $buffer = $value.Substring(1)
                for ($step = $index; $step -lt $closing; $step++) {
                    $buffer = $buffer + "`n" + [string]$lines[$step]
                }
                $lastLine = ([string]$lines[$closing]).TrimEnd()
                $buffer = $buffer + "`n" + $lastLine.Substring(0, $lastLine.Length - 1)
                $value = $buffer
                $index = $closing + 1
            }
            $values[$name] = $value
        }
    }
    return $values
}

function Set-ChildEnvironment {
    # Export the values into this process so Start-Process inherits them, and return
    # the previous values so the caller can restore its own environment afterwards.
    param($Values)
    $restore = @{}
    if ($null -eq $Values) {
        return $restore
    }
    foreach ($name in $Values.Keys) {
        $restore[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
        [Environment]::SetEnvironmentVariable($name, [string]$Values[$name], 'Process')
    }
    return $restore
}

function Restore-ChildEnvironment {
    param($Restore)
    if ($null -eq $Restore) {
        return
    }
    foreach ($name in $Restore.Keys) {
        $previous = $Restore[$name]
        if ($null -eq $previous) {
            # [NullString]::Value is a real null; a plain $null would become '' and
            # leave an empty variable behind.
            [Environment]::SetEnvironmentVariable($name, [NullString]::Value, 'Process')
        }
        else {
            [Environment]::SetEnvironmentVariable($name, [string]$previous, 'Process')
        }
    }
}

# Resolve the environment files once, before any action can have side effects.
# Later files win; the values are only held in memory and exported to the child.
$envFiles = @()
if ($null -ne $EnvFile -and @($EnvFile).Count -gt 0) {
    $envFiles = @($EnvFile)
}
else {
    $defaultFiles = @(
        (Join-Path $WorkDir '.env'),
        (Join-Path $WorkDir ('.env.' + $Environment))
    )
    foreach ($candidate in $defaultFiles) {
        if (Test-Path -LiteralPath $candidate -PathType Leaf) {
            $envFiles += $candidate
        }
    }
}
$envValues = $null
if ($envFiles.Count -gt 0) {
    $envValues = Read-EnvFileValues -Paths $envFiles
}

# --- actions ----------------------------------------------------------------

if ($Action -eq 'start') {

    if (-not (Test-Path -LiteralPath $PythonExe -PathType Leaf)) {
        Stop-WithError ("Virtualenv python not found: {0}. Run 'uv sync' in {1} first." -f $PythonExe, $WorkDir)
    }

    $existingPid = Read-PidFile -Path $PidFile
    if ($null -ne $existingPid) {
        $existingProcess = Get-ProcessInfo -TargetProcessId $existingPid
        if (Test-BackendProcess -ProcessInfo $existingProcess) {
            Write-Host ("CSBot backend is already running (PID {0})." -f $existingPid)
            exit 0
        }
        Write-Host 'Removing stale CSBot backend PID file.'
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
    }

    # Recover from a lost PID file instead of starting a second backend.
    $runningBackends = @(Get-BackendProcesses)
    if ($runningBackends.Count -ge 1) {
        $adoptedPid = [int]$runningBackends[0].ProcessId
        Write-PidFile -Path $PidFile -TargetProcessId $adoptedPid
        Write-Host ("CSBot backend is already running (PID {0}, PID file recovered)." -f $adoptedPid)
        exit 0
    }

    Remove-StaleStateLocks

    if (-not (Test-Path -LiteralPath $LogDir -PathType Container)) {
        New-Item -ItemType Directory -Path $LogDir -Force | Out-Null
    }
    $stdoutLog = Join-Path $LogDir 'backend.out.log'
    $stderrLog = Join-Path $LogDir 'backend.err.log'

    $previousEnvironment = [Environment]::GetEnvironmentVariable('ENVIRONMENT', 'Process')
    $restoredEnvironment = @{}
    try {
        if ($null -ne $envValues -and $envValues.Count -gt 0) {
            $restoredEnvironment = Set-ChildEnvironment -Values $envValues
            Write-Host ("Injecting {0} environment variable(s) into the backend process." -f $envValues.Count)
        }
        # The child's stdout/stderr are redirected to files. Windows then opens them
        # with the legacy console code page (GBK here), and loguru's stderr sink dies
        # with UnicodeEncodeError on CJK/emoji, which swallowed the real AI error
        # lines. Force UTF-8 for the child only and restore our own environment below.
        foreach ($utf8Name in @('PYTHONUTF8', 'PYTHONIOENCODING')) {
            if (-not $restoredEnvironment.ContainsKey($utf8Name)) {
                $restoredEnvironment[$utf8Name] = [Environment]::GetEnvironmentVariable($utf8Name, 'Process')
            }
        }
        [Environment]::SetEnvironmentVariable('PYTHONUTF8', '1', 'Process')
        [Environment]::SetEnvironmentVariable('PYTHONIOENCODING', 'utf-8', 'Process')
        # The explicit -Environment parameter wins over any ENVIRONMENT in a file.
        [Environment]::SetEnvironmentVariable('ENVIRONMENT', $Environment, 'Process')
        $pythonArguments = @('"' + $botScript + '"')
        $backendProcess = Start-Process -FilePath $PythonExe -ArgumentList $pythonArguments -WorkingDirectory $WorkDir -WindowStyle Hidden -RedirectStandardOutput $stdoutLog -RedirectStandardError $stderrLog -PassThru
    }
    finally {
        Restore-ChildEnvironment -Restore $restoredEnvironment
        [Environment]::SetEnvironmentVariable('ENVIRONMENT', $previousEnvironment, 'Process')
    }

    $newPid = [int]$backendProcess.Id
    Write-PidFile -Path $PidFile -TargetProcessId $newPid
    Start-Sleep -Seconds 2
    $backendProcess.Refresh()
    if ($backendProcess.HasExited) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Stop-WithError ("CSBot backend exited immediately (exit code {0}). Check {1} and {2}." -f $backendProcess.ExitCode, $stdoutLog, $stderrLog)
    }

    Write-Host ("CSBot backend started (PID {0}, ENVIRONMENT={1}). Logs: {2}" -f $newPid, $Environment, $LogDir)
    exit 0
}

if ($Action -eq 'stop') {

    if (-not (Test-Path -LiteralPath $PidFile -PathType Leaf)) {
        Write-Host 'CSBot backend is not running (no PID file).'
        exit 0
    }
    $targetPid = Read-PidFile -Path $PidFile
    if ($null -eq $targetPid) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Write-Host 'CSBot backend is not running (invalid PID file removed).'
        exit 0
    }
    $targetProcess = Get-ProcessInfo -TargetProcessId $targetPid
    if (-not (Test-BackendProcess -ProcessInfo $targetProcess)) {
        Remove-Item -LiteralPath $PidFile -Force -ErrorAction SilentlyContinue
        Write-Host 'CSBot backend is not running (stale PID file removed; no matching python process).'
        exit 0
    }

    Write-Host ("Stopping CSBot backend (PID {0}) ..." -f $targetPid)
    & taskkill.exe /PID $targetPid /T /F *> $null
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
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
    Write-Host ("CSBot backend stopped (PID {0})." -f $targetPid)
    exit 0
}

if ($Action -eq 'status') {

    $statusPid = Read-PidFile -Path $PidFile
    $statusProcess = $null
    if ($null -ne $statusPid) {
        $statusProcess = Get-ProcessInfo -TargetProcessId $statusPid
    }
    if (Test-BackendProcess -ProcessInfo $statusProcess) {
        Write-Host ("CSBot backend: running (PID {0}, WorkDir: {1}, Logs: {2}, PidFile: {3})" -f $statusPid, $WorkDir, $LogDir, $PidFile)
    }
    else {
        Write-Host ("CSBot backend: stopped (WorkDir: {0}, Logs: {1}, PidFile: {2})" -f $WorkDir, $LogDir, $PidFile)
    }
    exit 0
}

Stop-WithError ("Unsupported action: {0}" -f $Action)
