# Register Windows Scheduled Task "bouncer-r2-refresh" to run every 48h (06:15 local)
# so cricket/player-ratings-v3.parquet & rating-validation-oos-v3.json on R2 stay <72h fresh.
$ErrorActionPreference = "Stop"

$py = (Get-Command python.exe).Source
$script = "C:\dev\bouncerverse\bouncer\data-raw\release\sync_and_refresh_v4_r2.py"
if (-not (Test-Path $script)) {
    throw "sync_and_refresh_v4_r2.py not found at $script"
}
$logDir = "C:\dev\bouncerverse\bouncerdata\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
$logFile = Join-Path $logDir "bouncer_r2_refresh.log"

$cmdArg = "-NoProfile -WindowStyle Hidden -Command `"& '$py' '$script' *>> '$logFile'`""
$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument $cmdArg -WorkingDirectory "C:\dev\bouncerverse\bouncer"
$trigger = New-ScheduledTaskTrigger -Daily -DaysInterval 2 -At "06:15"
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2) `
    -MultipleInstances IgnoreNew

Register-ScheduledTask `
    -TaskName "bouncer-r2-refresh" `
    -Action $action `
    -Trigger $trigger `
    -Settings $settings `
    -Description "Refreshes BOUNCER v4/v3 player ratings and uploads to R2 every 48h so Hub Model Lineage stays <72h." `
    -Force | Out-Null

Get-ScheduledTask -TaskName "bouncer-r2-refresh" | Select-Object TaskName, State, @{N='NextRun';E={(Get-ScheduledTaskInfo $_).NextRunTime}} | Format-Table -AutoSize
