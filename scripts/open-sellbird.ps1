# 1-Click Auto-Reconnecting Sellbird Contabo Dashboard Launcher
# Keeps local http://127.0.0.1:15555/ tunneled to Contabo's 127.0.0.1:5555

$Server = "root@169.58.193.161"
$LocalPort = 15555
$RemotePort = 5555
$Url = "http://127.0.0.1:$LocalPort/"
$KeyPath = "$env:USERPROFILE\.ssh\id_ed25519"

Write-Host "Starting Sellbird auto-reconnecting SSH tunnel ($Url -> $Server`:$RemotePort)..." -ForegroundColor Cyan
Write-Host "Press Ctrl+C to stop." -ForegroundColor DarkGray

# Open browser once the tunnel accepts connections
Start-Job -ScriptBlock {
    param($u)
    for ($i = 0; $i -lt 30; $i++) {
        try {
            $r = Invoke-WebRequest -Uri ($u + "api/instance") -TimeoutSec 2 -UseBasicParsing
            if ($r.StatusCode -eq 200) {
                Start-Process $u
                break
            }
        } catch {}
        Start-Sleep -Milliseconds 500
    }
} -ArgumentList $Url | Out-Null

while ($true) {
    $sshArgs = @(
        "-o", "ServerAliveInterval=30",
        "-o", "ServerAliveCountMax=3",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "StrictHostKeyChecking=accept-new",
        "-N",
        "-L", "${LocalPort}:127.0.0.1:${RemotePort}"
    )
    if (Test-Path $KeyPath) {
        $sshArgs = @("-i", $KeyPath) + $sshArgs
    }
    $sshArgs += $Server

    & ssh @sshArgs
    Write-Host "[$(Get-Date -Format 'HH:mm:ss')] Tunnel disconnected. Reconnecting in 5 seconds..." -ForegroundColor Yellow
    Start-Sleep -Seconds 5
}
