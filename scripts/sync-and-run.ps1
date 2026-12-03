<#
.SYNOPSIS
  Chuyển code từ máy Windows lên VM1 / VM2 và khởi chạy lại Docker Compose.
.EXAMPLE
  # Chỉ đồng bộ code mới lên cả 2 VM
  .\scripts\sync-and-run.ps1

  # Đồng bộ code + restart lại container trên VM2 (khi sửa Python/Spark/API)
  .\scripts\sync-and-run.ps1 -Target vm2 -Restart

  # Đồng bộ code + build lại image + chạy lại trên VM2 (khi sửa Dockerfile/requirements.txt)
  .\scripts\sync-and-run.ps1 -Target vm2 -Build -Restart
#>
param(
  [ValidateSet('all', 'vm1', 'vm2')]
  [string]$Target = 'all',
  [switch]$Build,
  [switch]$Restart,
  [string]$Vm1Host = 'hduser@192.168.1.195',
  [string]$Vm2Host = 'hduser@192.168.1.197'
)

$ErrorActionPreference = 'Stop'
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$Archive = Join-Path $env:TEMP 'bigdata-sync.tar.gz'

$files = git -C $RepoRoot ls-files --cached --others --exclude-standard
if (-not $files) { throw 'Không tìm thấy file nào để đồng bộ.' }

$listFile = Join-Path $env:TEMP 'bigdata-sync-files.txt'
[System.IO.File]::WriteAllLines($listFile, [string[]]$files, [System.Text.UTF8Encoding]::new($false))
Push-Location $RepoRoot
try {
  tar -czf $Archive -T $listFile
  if ($LASTEXITCODE -ne 0) { throw "tar failed with exit code $LASTEXITCODE" }
} finally {
  Pop-Location
  Remove-Item -LiteralPath $listFile -ErrorAction SilentlyContinue
}

function Sync-Vm {
  param([string]$RemoteHost, [string]$Role)
  Write-Host "==> Đang chuyển code lên $RemoteHost ($Role)..." -ForegroundColor Cyan
  scp -o BatchMode=yes -o ConnectTimeout=5 $Archive "${RemoteHost}:/tmp/bigdata-sync.tar.gz"
  if ($LASTEXITCODE -ne 0) { throw "scp failed for $RemoteHost" }

  $steps = @(
    'set -e',
    'rm -rf ~/bigdata && mkdir -p ~/bigdata',
    'tar -xzf /tmp/bigdata-sync.tar.gz -C ~/bigdata',
    'rm -f /tmp/bigdata-sync.tar.gz',
    'for f in $(find ~/bigdata -type f -name "*.sh"); do sed -i "s/\r$//" "$f"; chmod +x "$f"; done'
  )

  if ($Restart -or $Build) {
    $steps += 'cd ~/bigdata'
    if ($Role -eq 'vm1') {
      $steps += 'docker compose --env-file ~/.env.vm1 -f infrastructure/docker/compose.vm1.yaml up -d'
    } else {
      if ($Build) {
        $steps += 'docker compose --env-file ~/.env.vm2-spark -f infrastructure/docker/compose.vm2-spark.yaml build spark-streaming'
        $steps += 'docker compose --env-file ~/.env.vm2-apps -f infrastructure/docker/compose.vm2-apps.yaml build'
      }
      $steps += 'docker compose --env-file ~/.env.vm2-spark -f infrastructure/docker/compose.vm2-spark.yaml up -d'
      $steps += 'docker compose --env-file ~/.env.vm2-apps -f infrastructure/docker/compose.vm2-apps.yaml up -d'
    }
  }

  $cmd = ($steps -join '; ')
  ssh -n -T -o BatchMode=yes -o ConnectTimeout=5 $RemoteHost $cmd
  if ($LASTEXITCODE -ne 0) { throw "ssh command failed for $RemoteHost" }
  Write-Host "    Xong $RemoteHost." -ForegroundColor Green
}

try {
  if ($Target -in @('all', 'vm1')) { Sync-Vm -RemoteHost $Vm1Host -Role 'vm1' }
  if ($Target -in @('all', 'vm2')) { Sync-Vm -RemoteHost $Vm2Host -Role 'vm2' }
} finally {
  Remove-Item -LiteralPath $Archive -ErrorAction SilentlyContinue
}
