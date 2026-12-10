<#
.SYNOPSIS
    Control a local PostgreSQL 15 cluster for the CSBot Windows deployment.

.DESCRIPTION
    Actions:
      init    Run initdb, then append a low-memory override block to postgresql.conf.
      start   Start the cluster with pg_ctl (idempotent when already running).
      stop    Fast-stop the cluster (idempotent when already stopped).
      status  Print running state and PID. Exit code 0 for both running and stopped.

    The postgres password is supplied only through -PwFile, a file path. initdb reads
    the password from that file; this script never places the password on a command
    line, never echoes it and never writes it to a log. The file is left untouched so
    the caller can keep managing it.

    Every action validates PgBinDir (must contain pg_ctl.exe and initdb.exe) and
    DataDir before doing anything else, and reports problems in plain English.

    Output is ASCII-only English so Windows PowerShell 5.1 and PowerShell 7 render
    it identically, regardless of the console code page.

.PARAMETER Action
    init | start | stop | status

.PARAMETER PgBinDir
    Directory holding pg_ctl.exe and initdb.exe (for example
    C:\Program Files\PostgreSQL\15\bin).

.PARAMETER DataDir
    PostgreSQL data directory. For init it must be empty or absent; for the other
    actions it must exist and contain PG_VERSION.

.PARAMETER Port
    TCP port written into postgresql.conf by init. Default: 5432.

.PARAMETER BindAddress
    listen_addresses value written into postgresql.conf by init.
    Default: 127.0.0.1 (loopback only, which is what the local stack needs).

.PARAMETER PwFile
    Path to a caller-managed file whose first line is the postgres superuser
    password. Required for init; never printed.
#>
[CmdletBinding()]
param(
    [ValidateSet('init', 'start', 'stop', 'status')]
    [string]$Action,

    [string]$PgBinDir,

    [string]$DataDir,

    [int]$Port = 5432,

    [string]$BindAddress = 'localhost',

    [string]$PwFile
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
    Stop-WithError 'Action is required. Use one of: init, start, stop, status.'
}

if ($Port -lt 1 -or $Port -gt 65535) {
    Stop-WithError ("Port must be between 1 and 65535 (got {0})." -f $Port)
}

if ($BindAddress -notmatch '^[A-Za-z0-9.:*\-]+$') {
    Stop-WithError ("BindAddress contains unsupported characters: {0}" -f $BindAddress)
}

# --- common validation: binaries and data directory -------------------------

$PgBinDir = Resolve-ExistingDirectory -Path $PgBinDir -Name 'PgBinDir'
$pgCtl = Join-Path $PgBinDir 'pg_ctl.exe'
$initdb = Join-Path $PgBinDir 'initdb.exe'

foreach ($executable in @($pgCtl, $initdb)) {
    if (-not (Test-Path -LiteralPath $executable -PathType Leaf)) {
        Stop-WithError ("Required executable not found: {0}" -f $executable)
    }
}

if ([string]::IsNullOrWhiteSpace($DataDir)) {
    Stop-WithError 'DataDir is required.'
}

if ($Action -eq 'init') {
    $dataPath = [System.IO.Path]::GetFullPath($DataDir)
    if (Test-Path -LiteralPath $dataPath -PathType Leaf) {
        Stop-WithError ("DataDir points to a file: {0}" -f $dataPath)
    }
    if (Test-Path -LiteralPath $dataPath -PathType Container) {
        $existingEntries = @(Get-ChildItem -LiteralPath $dataPath -Force -ErrorAction Stop)
        if ($existingEntries.Count -gt 0) {
            Stop-WithError ("DataDir is not empty; refusing to run initdb over existing content: {0}" -f $dataPath)
        }
    }
    else {
        $parentDirectory = Split-Path -Parent $dataPath
        if ([string]::IsNullOrWhiteSpace($parentDirectory) -or
            -not (Test-Path -LiteralPath $parentDirectory -PathType Container)) {
            Stop-WithError ("Parent directory of DataDir does not exist: {0}" -f $parentDirectory)
        }
    }
}
else {
    $dataPath = Resolve-ExistingDirectory -Path $DataDir -Name 'DataDir'
    if (-not (Test-Path -LiteralPath (Join-Path $dataPath 'PG_VERSION') -PathType Leaf)) {
        Stop-WithError ("DataDir does not look initialized (PG_VERSION not found): {0}" -f $dataPath)
    }
}

$postmasterPidFile = Join-Path $dataPath 'postmaster.pid'

function Get-PostmasterPid {
    if (-not (Test-Path -LiteralPath $postmasterPidFile -PathType Leaf)) {
        return $null
    }
    try {
        $firstLine = (Get-Content -LiteralPath $postmasterPidFile -TotalCount 1 -ErrorAction Stop).Trim()
    }
    catch {
        return $null
    }
    $parsed = 0
    if ([int]::TryParse($firstLine, [ref]$parsed) -and $parsed -gt 0) {
        return $parsed
    }
    return $null
}

function Test-PostgresRunning {
    & $pgCtl status -D $dataPath *> $null
    return ($LASTEXITCODE -eq 0)
}

# --- actions ----------------------------------------------------------------

if ($Action -eq 'init') {

    if ([string]::IsNullOrWhiteSpace($PwFile)) {
        Stop-WithError 'PwFile is required for init (path to a file containing the postgres password).'
    }
    if (-not (Test-Path -LiteralPath $PwFile -PathType Leaf)) {
        Stop-WithError ("PwFile not found: {0}" -f $PwFile)
    }
    $pwPath = (Resolve-Path -LiteralPath $PwFile).Path
    if (Test-Path -LiteralPath (Join-Path $dataPath 'PG_VERSION') -PathType Leaf) {
        Stop-WithError ("DataDir is already initialized: {0}" -f $dataPath)
    }

    Write-Host ("Initializing PostgreSQL cluster in {0} ..." -f $dataPath)

    # The password is read by initdb from the file; it is not part of the argument
    # list, and this script never reads or prints the file content.
    $initdbArguments = @(
        '--encoding=UTF8',
        '--locale=C',
        '--username=postgres',
        ('--pwfile=' + $pwPath),
        ('--pgdata=' + $dataPath)
    )
    & $initdb @initdbArguments
    $initdbExitCode = $LASTEXITCODE
    if ($initdbExitCode -ne 0) {
        Stop-WithError ("initdb failed with exit code {0}." -f $initdbExitCode)
    }

    $configPath = Join-Path $dataPath 'postgresql.conf'
    if (-not (Test-Path -LiteralPath $configPath -PathType Leaf)) {
        Stop-WithError ("postgresql.conf not found after initdb: {0}" -f $configPath)
    }

    $existingConfig = [System.IO.File]::ReadAllText($configPath)
    if ($existingConfig.Contains('# csbot-lowmem')) {
        Write-Host 'Low-memory overrides already present in postgresql.conf; skipping.'
    }
    else {
        $configBlock = @"
# csbot-lowmem: low-memory overrides managed by scripts/windows/pg15-ctl.ps1
# Delete the csbot-lowmem marker line above to make this script append a fresh copy.
shared_buffers = 16MB
work_mem = 2MB
maintenance_work_mem = 16MB
effective_cache_size = 64MB
max_connections = 25
max_wal_size = 96MB
min_wal_size = 32MB
checkpoint_completion_target = 0.9
listen_addresses = '$BindAddress'
port = $Port
logging_collector = on
log_filename = 'postgresql-%Y-%m-%d.log'
log_truncate_on_rotation = on
"@
        $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
        [System.IO.File]::AppendAllText($configPath, "`r`n" + $configBlock + "`r`n", $utf8NoBom)
        Write-Host ("Low-memory overrides appended to {0}" -f $configPath)
    }

    Write-Host 'initdb completed.'
    exit 0
}

if ($Action -eq 'start') {

    if (Test-PostgresRunning) {
        $runningPid = Get-PostmasterPid
        if ($null -ne $runningPid) {
            Write-Host ("PostgreSQL is already running (PID {0}, DataDir: {1})." -f $runningPid, $dataPath)
        }
        else {
            Write-Host ("PostgreSQL is already running (DataDir: {0})." -f $dataPath)
        }
        exit 0
    }

    $serverLog = Join-Path (Split-Path -Parent $dataPath) 'pg15-server.log'
    Write-Host ("Starting PostgreSQL (DataDir: {0}) ..." -f $dataPath)
    & $pgCtl start -D $dataPath -l $serverLog -w
    $startExitCode = $LASTEXITCODE
    if ($startExitCode -ne 0) {
        Stop-WithError ("pg_ctl start failed with exit code {0}. Check {1}" -f $startExitCode, $serverLog)
    }

    $startedPid = Get-PostmasterPid
    if ($null -ne $startedPid) {
        Write-Host ("PostgreSQL started (PID {0})." -f $startedPid)
    }
    else {
        Write-Host 'PostgreSQL started.'
    }
    exit 0
}

if ($Action -eq 'stop') {

    if (-not (Test-PostgresRunning)) {
        Write-Host 'PostgreSQL is not running (already stopped).'
        exit 0
    }

    Write-Host ("Stopping PostgreSQL (DataDir: {0}) ..." -f $dataPath)
    & $pgCtl stop -D $dataPath -m fast -w
    $stopExitCode = $LASTEXITCODE
    if ($stopExitCode -ne 0) {
        Stop-WithError ("pg_ctl stop failed with exit code {0}." -f $stopExitCode)
    }

    Write-Host 'PostgreSQL stopped.'
    exit 0
}

if ($Action -eq 'status') {

    $isRunning = Test-PostgresRunning
    $statusPid = Get-PostmasterPid
    if ($isRunning) {
        if ($null -ne $statusPid) {
            Write-Host ("PostgreSQL: running (PID {0}, DataDir: {1})" -f $statusPid, $dataPath)
        }
        else {
            Write-Host ("PostgreSQL: running (DataDir: {0})" -f $dataPath)
        }
    }
    else {
        if (Test-Path -LiteralPath $postmasterPidFile -PathType Leaf) {
            Write-Host ("PostgreSQL: stopped (stale postmaster.pid present, DataDir: {0})" -f $dataPath)
        }
        else {
            Write-Host ("PostgreSQL: stopped (DataDir: {0})" -f $dataPath)
        }
    }
    exit 0
}

Stop-WithError ("Unsupported action: {0}" -f $Action)
