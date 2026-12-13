# Creates the Windows scheduled tasks. Run ONCE from this folder in PowerShell:
#   powershell -ExecutionPolicy Bypass -File .\setup_tasks.ps1            (recorder + evening)
#   powershell -ExecutionPolicy Bypass -File .\setup_tasks.ps1 -WithOrders
# Remove later:  schtasks /delete /tn MDC_Recorder /f   (same for MDC_Evening, MDC_SaveOrders)
param([switch]$WithOrders)
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$days = "MON,TUE,WED,THU,FRI"
schtasks /create /f /tn "MDC_Recorder" /tr "`"$here\run_recorder.bat`"" /sc weekly /d $days /st 09:05
schtasks /create /f /tn "MDC_Evening"  /tr "`"$here\run_evening.bat`""  /sc weekly /d $days /st 18:30
if ($WithOrders) {
  schtasks /create /f /tn "MDC_SaveOrders" /tr "`"$here\run_save_orders.bat`"" /sc weekly /d $days /st 15:45
}
Write-Host "Done. Check: schtasks /query /tn MDC_Recorder ; schtasks /query /tn MDC_Evening"
Write-Host "The PC must be ON and logged in at these times (Power settings: do not sleep)."
