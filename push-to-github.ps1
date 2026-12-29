param(
    [Parameter(Mandatory = $true)]
    [string]$RepoUrl
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

# 清理子目录中可能残留的 .git，避免被识别为子模块而漏传源码
Get-ChildItem -Directory | ForEach-Object {
    $nestedGit = Join-Path $_.FullName ".git"
    if (Test-Path $nestedGit) {
        Write-Host "Removing nested .git in $($_.Name)..."
        Remove-Item -Recurse -Force $nestedGit
    }
}

if (-not (Test-Path ".git")) {
    git init -b main
}

git add .
git commit -m "feat: integrate Tsubasa protocol into sing-box, mihomo and deploy scripts"

$existingOrigin = git remote 2>$null | Where-Object { $_ -eq "origin" }
if ($existingOrigin) {
    git remote set-url origin $RepoUrl
} else {
    git remote add origin $RepoUrl
}

git push -u origin main --force
Write-Host "Done! Open the repository's Actions tab on GitHub to monitor the cloud build."
