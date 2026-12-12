# Start the current user's loopback coordinator on demand. Compatible with Windows PowerShell 5.1+.
$ErrorActionPreference = 'Stop'
$baseUri = 'http://127.0.0.1:48761'
$port = 48761
$dataDir = Join-Path $env:LOCALAPPDATA 'CodexWeeklyCoordinator'
$serverScript = Join-Path $PSScriptRoot 'usage_server.py'
$historyPath = Join-Path $dataDir 'usage-history.sqlite'
$errorLog = Join-Path $dataDir 'server.stderr.log'

function Test-CoordinatorListener {
    $client = [Net.Sockets.TcpClient]::new()
    try {
        return $client.ConnectAsync('127.0.0.1', $port).Wait(350) -and $client.Connected
    } catch {
        return $false
    } finally {
        $client.Dispose()
    }
}

function Get-CoordinatorStatus {
    try {
        $state = Invoke-RestMethod "$baseUri/coordination" -Method Get -TimeoutSec 20
    } catch {
        throw "Could not read coordinator status at $baseUri/coordination ($($_.Exception.Message)). Check the listener, Codex sign-in, and $errorLog."
    }
    $fields = $state.PSObject.Properties.Name
    foreach ($field in 'fetched_at', 'weekly_remaining_percent', 'serialize_margin_points', 'cache_seconds', 'boot_recovery_available', 'active', 'reset_cursor') {
        if ($fields -notcontains $field) {
            throw "Port $port is occupied but /coordination is missing '$field'. Check the listener before starting a batch."
        }
    }
    return $state
}

$userSid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$lock = [Threading.Mutex]::new($false, "Local\CodexWeeklyCoordinator-$userSid")
$held = $false
try {
    try {
        $held = $lock.WaitOne([TimeSpan]::FromSeconds(45))
    } catch [Threading.AbandonedMutexException] {
        $held = $true
    }
    if (-not $held) { throw 'Timed out waiting for another coordinator starter. Retry shortly.' }
    if (-not (Test-CoordinatorListener)) {
        if (-not (Test-Path -LiteralPath $serverScript -PathType Leaf)) {
            throw "Missing $serverScript. Install usage_server.py alongside this starter."
        }
        $python = Get-Command python.exe -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
        if (-not $python) { throw 'Install Python 3.11+ and make python.exe available on PATH.' }
        [IO.Directory]::CreateDirectory($dataDir) | Out-Null
        $arguments = '"{0}" --history "{1}" --port {2}' -f $serverScript, $historyPath, $port
        $process = Start-Process -FilePath $python.Source -ArgumentList $arguments -WindowStyle Hidden -PassThru -RedirectStandardError $errorLog
        $readyBy = [DateTime]::UtcNow.AddSeconds(10)
        while (-not (Test-CoordinatorListener)) {
            if ($process.HasExited) { throw "Coordinator exited with code $($process.ExitCode). See $errorLog." }
            if ([DateTime]::UtcNow -ge $readyBy) { throw "Coordinator did not open port $port within 10 seconds. See $errorLog." }
            Start-Sleep -Milliseconds 150
        }
    }
    Get-CoordinatorStatus
} finally {
    if ($held) { $lock.ReleaseMutex() }
    $lock.Dispose()
}
