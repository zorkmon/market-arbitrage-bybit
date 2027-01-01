param([string]$ApplicationRoot='', [string]$PythonPath='', [int]$TimeoutSeconds=180)
& (Join-Path $PSScriptRoot 'start_application_windows.ps1') -Mode dev -ApplicationRoot $ApplicationRoot -PythonPath $PythonPath -TimeoutSeconds $TimeoutSeconds
exit $LASTEXITCODE
