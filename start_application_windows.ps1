param(
    [Parameter(Mandatory=$true)][ValidateSet('dev','prod')][string]$Mode,
    [string]$ApplicationRoot = '',
    [string]$PythonPath = '',
    [int]$TimeoutSeconds = 180,
    [ValidateSet('start','stop')][string]$Action = 'start'
)
$ErrorActionPreference = 'Stop'
try {
    if (-not $ApplicationRoot) {
        $ApplicationRoot = $PSScriptRoot
        if ($Mode -eq 'dev' -and (Test-Path -LiteralPath (Join-Path $PSScriptRoot 'dev/current'))) {
            $ApplicationRoot = Join-Path $PSScriptRoot 'dev/current'
        } elseif ($Mode -eq 'prod' -and (Test-Path -LiteralPath (Join-Path $PSScriptRoot 'prod/DEPLOYED_VERSION.txt'))) {
            $version = (Get-Content -LiteralPath (Join-Path $PSScriptRoot 'prod/DEPLOYED_VERSION.txt') -Raw).Trim()
            if ($version -notmatch '^v[0-9A-Za-z._-]+$') { throw 'Invalid local PROD pointer' }
            $ApplicationRoot = Join-Path $PSScriptRoot "prod/$version"
        }
    }
    $ApplicationRoot = [IO.Path]::GetFullPath($ApplicationRoot)
    $control = Join-Path $ApplicationRoot 'deploy/operator_control.py'
    if (-not (Test-Path -LiteralPath $control)) { throw "Missing operator controller: $control" }
    if (-not $PythonPath) {
        $parent = [IO.DirectoryInfo]$ApplicationRoot
        while ($parent) {
            $candidate = Join-Path $parent.FullName '.venv/Scripts/python.exe'
            if (Test-Path -LiteralPath $candidate) { $PythonPath = $candidate; break }
            $parent = $parent.Parent
        }
    }
    if (-not $PythonPath -or -not (Test-Path -LiteralPath $PythonPath)) { throw 'Missing Python runtime; create/install the project .venv first' }
    & $PythonPath $control $Action --mode $Mode --platform windows --root $ApplicationRoot --python $PythonPath --timeout $TimeoutSeconds
    exit $LASTEXITCODE
} catch {
    $message = "$($Action.ToUpper()) RESULT: FAIL: $($_.Exception.Message)"
    Write-Output $message
    # Bootstrap failures are logged even when Python/application files are missing.
    $logDirectory = Join-Path $PSScriptRoot 'runtime/operator_control'
    New-Item -ItemType Directory -Path $logDirectory -Force | Out-Null
    Add-Content -LiteralPath (Join-Path $logDirectory 'operator.log') -Value $message -Encoding UTF8
    exit 1
}
