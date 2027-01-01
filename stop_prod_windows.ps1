param([string]$ApplicationRoot='', [string]$PythonPath='')
& (Join-Path $PSScriptRoot 'stop_application_windows.ps1') -Mode prod -ApplicationRoot $ApplicationRoot -PythonPath $PythonPath
exit $LASTEXITCODE
