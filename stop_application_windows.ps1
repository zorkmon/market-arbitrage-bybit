param([Parameter(Mandatory=$true)][ValidateSet('dev','prod')][string]$Mode, [string]$ApplicationRoot='', [string]$PythonPath='')
& (Join-Path $PSScriptRoot 'start_application_windows.ps1') -Mode $Mode -ApplicationRoot $ApplicationRoot -PythonPath $PythonPath -Action stop
exit $LASTEXITCODE
