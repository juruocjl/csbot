<#
.SYNOPSIS
    Register (or remove) the four per-user scheduled tasks that keep the local
    CSBot stack alive on Windows: CSBot-PG15, CSBot-SteamMonitor, CSBot-Backend
    and CSBot-MatrixPushProxy.

.DESCRIPTION
    No administrator rights are needed: every task runs as the current user with
    RunLevel Limited, in the interactive session.

    Triggers per task:
      * AtLogOn                     - bring the stack up when the user logs in.
      * Once, repeating every 5 min - watchdog, so a crashed process comes back within
        five minutes. RepetitionDuration is 3650 days, which Task Scheduler accepts as
        "effectively forever" (the GUI's "Indefinitely" is not exposed by the cmdlet).
        Every start action is idempotent, so repeated ticks never spawn duplicates.

    Action shape (one call chain for all four tasks):
      wscript.exe //B //Nologo <this dir>\launch-hidden.vbs
          "powershell.exe" -NoProfile -ExecutionPolicy Bypass -File <ctl.ps1> start ...

    Argument convention between this script and launch-hidden.vbs:
      * This script builds the task argument string with EVERY token wrapped in double
        quotes (Task Scheduler splits the string the same way the shell does, so paths
        with spaces survive).
      * launch-hidden.vbs receives already-tokenised arguments (no surrounding quotes),
        then re-quotes every argument itself with the standard Windows escaping rules
        when it builds the child command line. The two layers therefore cancel out:
        exactly one pair of quotes reaches CreateProcess per argument. Do not add
        extra quotes in either layer.

    -Uninstall unregisters only these four task names and silently skips names that do
    not exist, so it is safe to run repeatedly and easy to roll back.

    Credentials: the tasks carry no secrets. PostgreSQL's password lives in a separate
    caller-managed file that pg15-ctl.ps1 hands to initdb by path; nothing secret is
    ever written into a task action, a command line or a log.

.PARAMETER PgBinDir
    PostgreSQL 15 bin directory (contains pg_ctl.exe / initdb.exe). Required when
    registering, ignored by -Uninstall.

.PARAMETER PgDataDir
    PostgreSQL data directory. Required when registering, ignored by -Uninstall.

.PARAMETER Uninstall
    Remove CSBot-PG15, CSBot-SteamMonitor, CSBot-Backend and CSBot-MatrixPushProxy
    instead of registering them.

.PARAMETER BackendEnvFile
    Optional KEY=VALUE file passed to csbot-ctl.ps1 -EnvFile, so the backend gets
    the same variables NoneBot reads from .env.prod. Values are never printed.

.PARAMETER SteamEnvFile
    Optional KEY=VALUE file passed to steam-monitor-ctl.ps1 -EnvFile.

.PARAMETER SkipPushProxy
    Do not register CSBot-MatrixPushProxy (for hosts that do not run the local
    Matrix push proxy).

.PARAMETER PushProxyBindHost
    Bind address for the push proxy task. Default: 100.114.230.23 (Tailnet).

.PARAMETER PushProxyPort
    Port for the push proxy task. Default: 18080.

.PARAMETER PushProxyUpstreamProxy
    HTTP upstream proxy for the push proxy task. Default: http://127.0.0.1:7897
    (local Clash). Empty string keeps direct connections.
#>
[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [string]$PgBinDir,

    [string]$PgDataDir,

    [string]$BackendEnvFile,

    [string]$SteamEnvFile,

    [switch]$SkipPushProxy,

    [string]$PushProxyBindHost = '100.114.230.23',

    [ValidateRange(1, 65535)]
    [int]$PushProxyPort = 18080,

    [string]$PushProxyUpstreamProxy = 'http://127.0.0.1:7897',

    [switch]$Uninstall
)

$ErrorActionPreference = 'Stop'

$taskNames = @('CSBot-PG15', 'CSBot-SteamMonitor', 'CSBot-Backend', 'CSBot-MatrixPushProxy')

function Stop-WithError {
    param([string]$Message)
    [Console]::Error.WriteLine('ERROR: ' + $Message)
    exit 1
}

# --- uninstall --------------------------------------------------------------

if ($Uninstall) {
    foreach ($taskName in $taskNames) {
        $existingTask = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue
        if ($null -eq $existingTask) {
            Write-Host ("Task not found, skipping: {0}" -f $taskName)
            continue
        }
        if ($PSCmdlet.ShouldProcess($taskName, 'Unregister scheduled task')) {
            Unregister-ScheduledTask -TaskName $taskName -Confirm:$false -ErrorAction Stop
            Write-Host ("Unregistered task: {0}" -f $taskName)
        }
    }
    exit 0
}

# --- paths ------------------------------------------------------------------

$scriptsDirectory = $PSScriptRoot
$launcherVbs = Join-Path $scriptsDirectory 'launch-hidden.vbs'
$pgControl = Join-Path $scriptsDirectory 'pg15-ctl.ps1'
$steamControl = Join-Path $scriptsDirectory 'steam-monitor-ctl.ps1'
$backendControl = Join-Path $scriptsDirectory 'csbot-ctl.ps1'
$pushProxyControl = Join-Path $scriptsDirectory 'matrix-push-proxy-ctl.ps1'

foreach ($requiredFile in @($launcherVbs, $pgControl, $steamControl, $backendControl, $pushProxyControl)) {
    if (-not (Test-Path -LiteralPath $requiredFile -PathType Leaf)) {
        Stop-WithError ("Required script not found: {0}" -f $requiredFile)
    }
}

# <csbot>\scripts\windows\..\.. = <csbot> (bot.py, .venv)
$repoRoot = [System.IO.Path]::GetFullPath((Join-Path $scriptsDirectory '..\..'))
if (-not (Test-Path -LiteralPath (Join-Path $repoRoot 'bot.py') -PathType Leaf)) {
    Stop-WithError ("bot.py not found; unexpected repository layout: {0}" -f $repoRoot)
}

# steam_monitor_js is a sibling of the csbot repository, i.e. three levels up.
$steamMonitorDirectory = [System.IO.Path]::GetFullPath((Join-Path $scriptsDirectory '..\..\..\steam_monitor_js'))
if (-not (Test-Path -LiteralPath (Join-Path $steamMonitorDirectory 'src\index.js') -PathType Leaf)) {
    Stop-WithError ("steam_monitor_js not found: {0}" -f $steamMonitorDirectory)
}

# --- validate PostgreSQL paths ----------------------------------------------

if ([string]::IsNullOrWhiteSpace($PgBinDir)) {
    Stop-WithError 'PgBinDir is required when registering tasks (for example C:\Program Files\PostgreSQL\15\bin).'
}
if ([string]::IsNullOrWhiteSpace($PgDataDir)) {
    Stop-WithError 'PgDataDir is required when registering tasks (for example C:\csbot\pgdata).'
}
if (-not (Test-Path -LiteralPath $PgBinDir -PathType Container)) {
    Stop-WithError ("PgBinDir does not exist or is not a directory: {0}" -f $PgBinDir)
}
if (-not (Test-Path -LiteralPath $PgDataDir -PathType Container)) {
    Stop-WithError ("PgDataDir does not exist or is not a directory: {0}" -f $PgDataDir)
}
$PgBinDir = (Resolve-Path -LiteralPath $PgBinDir).Path
$PgDataDir = (Resolve-Path -LiteralPath $PgDataDir).Path
if (-not (Test-Path -LiteralPath (Join-Path $PgBinDir 'pg_ctl.exe') -PathType Leaf)) {
    Stop-WithError ("pg_ctl.exe not found in PgBinDir: {0}" -f $PgBinDir)
}

# --- task building blocks ---------------------------------------------------

$wscriptPath = Join-Path $env:SystemRoot 'System32\wscript.exe'
if (-not (Test-Path -LiteralPath $wscriptPath -PathType Leaf)) {
    Stop-WithError ("wscript.exe not found: {0}" -f $wscriptPath)
}

function ConvertTo-QuotedArgument {
    param([string]$Value)
    # One pair of quotes per token; the embedded-quote case cannot occur for real
    # Windows paths but is handled anyway with the CommandLineToArgvW escape.
    return '"' + ($Value -replace '"', '\"') + '"'
}

function New-CsbotTaskAction {
    param([string]$ControlScript, [string[]]$ControlArguments)

    # -ExecutionPolicy and Bypass are two separate tokens on purpose: PowerShell.exe
    # would not parse them when handed as one quoted string.
    $tokens = @(
        '//B',
        '//Nologo',
        $launcherVbs,
        'powershell.exe',
        '-NoProfile',
        '-ExecutionPolicy',
        'Bypass',
        '-File',
        $ControlScript
    ) + $ControlArguments

    $argumentString = ($tokens | ForEach-Object { ConvertTo-QuotedArgument $_ }) -join ' '
    return New-ScheduledTaskAction -Execute $wscriptPath -Argument $argumentString -WorkingDirectory $scriptsDirectory
}

function New-CsbotTaskTrigger {
    # Non-admin accounts cannot register a machine-wide AtLogOn trigger without
    # elevation; use a repeating 5-minute trigger with StartWhenAvailable (same
    # pattern as CSBot-LLBot-Guard), which Task Scheduler runs immediately after
    # logon and keeps watching every 5 minutes without UAC.
    $watchdogTrigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) `
        -RepetitionInterval (New-TimeSpan -Minutes 5) `
        -RepetitionDuration (New-TimeSpan -Days 3650)
    return @($watchdogTrigger)
}

$currentUserId = '{0}\{1}' -f $env:USERDOMAIN, $env:USERNAME
$principal = New-ScheduledTaskPrincipal -UserId $currentUserId -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero)

$pgTaskArguments = @(
    'start',
    '-PgBinDir', $PgBinDir,
    '-DataDir', $PgDataDir
)
$steamTaskArguments = @(
    'start',
    '-WorkDir', $steamMonitorDirectory,
    '-LogDir', (Join-Path $steamMonitorDirectory 'logs')
)
$backendTaskArguments = @(
    'start',
    '-WorkDir', $repoRoot,
    '-Environment', 'prod',
    '-LogDir', (Join-Path $repoRoot 'logs')
)
$pushProxyTaskArguments = @(
    'start',
    '-BindHost', $PushProxyBindHost,
    '-Port', [string]$PushProxyPort,
    '-LogDir', (Join-Path $repoRoot 'logs')
)
if (-not [string]::IsNullOrWhiteSpace($PushProxyUpstreamProxy)) {
    $pushProxyTaskArguments += @('-UpstreamProxy', $PushProxyUpstreamProxy.Trim())
}

# Optional env files are forwarded verbatim; their values are never printed here.
foreach ($pair in @(
        @{ Path = $SteamEnvFile; Target = 'steam' },
        @{ Path = $BackendEnvFile; Target = 'backend' })) {
    if ([string]::IsNullOrWhiteSpace($pair.Path)) {
        continue
    }
    if (-not (Test-Path -LiteralPath $pair.Path -PathType Leaf)) {
        Stop-WithError ("Env file not found: {0}" -f $pair.Path)
    }
    $resolved = (Resolve-Path -LiteralPath $pair.Path).Path
    if ($pair.Target -eq 'steam') {
        $steamTaskArguments += @('-EnvFile', $resolved)
    }
    else {
        $backendTaskArguments += @('-EnvFile', $resolved)
    }
    Write-Host ("Will export environment variables from: {0}" -f $resolved)
}

$taskDefinitions = @(
    [pscustomobject]@{
        Name        = 'CSBot-PG15'
        Description = 'CSBot local PostgreSQL 15: start at logon and re-check every 5 minutes (idempotent).'
        Action      = New-CsbotTaskAction -ControlScript $pgControl -ControlArguments $pgTaskArguments
    },
    [pscustomobject]@{
        Name        = 'CSBot-SteamMonitor'
        Description = 'CSBot Steam Monitor (node): start at logon and re-check every 5 minutes (idempotent).'
        Action      = New-CsbotTaskAction -ControlScript $steamControl -ControlArguments $steamTaskArguments
    },
    [pscustomobject]@{
        Name        = 'CSBot-Backend'
        Description = 'CSBot backend (bot.py): start at logon and re-check every 5 minutes (idempotent).'
        Action      = New-CsbotTaskAction -ControlScript $backendControl -ControlArguments $backendTaskArguments
    }
)

if (-not $SkipPushProxy) {
    $taskDefinitions += [pscustomobject]@{
        Name        = 'CSBot-MatrixPushProxy'
        Description = 'Local Matrix push proxy (matrix_push_proxy.py, tailnet -> local Clash): start at logon and re-check every 5 minutes (idempotent).'
        Action      = New-CsbotTaskAction -ControlScript $pushProxyControl -ControlArguments $pushProxyTaskArguments
    }
}

foreach ($definition in $taskDefinitions) {
    if (-not $PSCmdlet.ShouldProcess($definition.Name, 'Register scheduled task')) {
        continue
    }
    Register-ScheduledTask -TaskName $definition.Name `
        -Action $definition.Action `
        -Trigger (New-CsbotTaskTrigger) `
        -Settings $settings `
        -Principal $principal `
        -Description $definition.Description `
        -Force | Out-Null
    Write-Host ("Registered task: {0}" -f $definition.Name)
}

Write-Host 'Done. Tasks: CSBot-PG15, CSBot-SteamMonitor, CSBot-Backend, CSBot-MatrixPushProxy (per-user, no admin required).'
Write-Host 'Uninstall with: .\register-tasks.ps1 -Uninstall'
