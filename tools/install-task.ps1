# Registers the daily job: convert the new finished days, check them, commit and push.
# It runs at sign-in and every 2 hours while the PC is on. A run with nothing new ends in seconds, and a run after
# the PC was off converts every missed day (pipeline.py carries on after the last day in index.csv).
# Run once: powershell -ExecutionPolicy Bypass -File tools\install-task.ps1
$ErrorActionPreference = 'Stop'
$repo = Split-Path $PSScriptRoot -Parent
$taskName = 'NSE-MCX data product daily push'
New-Item -ItemType Directory -Force (Join-Path $repo 'logs') | Out-Null
$command = "python -I tools\pipeline.py publish *>> logs\daily.log"
$action = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument "-NoProfile -WindowStyle Hidden -Command `"$command`"" -WorkingDirectory $repo
$atLogon = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$every2h = New-ScheduledTaskTrigger -Once -At (Get-Date).Date -RepetitionInterval (New-TimeSpan -Hours 2)
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Hours 3)
Register-ScheduledTask -TaskName $taskName -Action $action -Trigger $atLogon, $every2h -Settings $settings `
  -Description 'Converts new 1-minute candle days to Parquet, checks them against the source and pushes them to GitHub.' -Force | Out-Null
Write-Host "Registered: $taskName"
