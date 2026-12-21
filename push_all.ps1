<#
.SYNOPSIS
    Push the current repository branch to both `origin` (Abs6187) and `abiads` (Abiads).
.EXAMPLE
    .\push_all.ps1
    .\push_all.ps1 -Message "Update Day 05 solutions"
#>
param(
    [string]$Branch = "master",
    [string]$Message = ""
)

$ErrorActionPreference = "Stop"
$RepoDir = Split-Path -Parent $MyInvocation.MyCommand.Path

if ($Message -ne "") {
    git -C $RepoDir add -A
    git -C $RepoDir -c user.name="abs6187" -c user.email="23f2000876@ds.study.iitm.ac.in" commit -m $Message
}

foreach ($remote in @("origin", "abiads")) {
    Write-Host "=== Pushing $Branch to $remote ===" -ForegroundColor Cyan
    # 500 MB postBuffer prevents HTTP 411/400/413 errors when pushing large PDFs/assets
    git -C $RepoDir -c http.postBuffer=524288000 push $remote $Branch
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Push to $remote failed (exit code $LASTEXITCODE). Check network/credentials or HTTP 4xx limits."
        exit $LASTEXITCODE
    }
}

Write-Host "=== Sync Complete ===" -ForegroundColor Green
git -C $RepoDir log --oneline --decorate -n 2
