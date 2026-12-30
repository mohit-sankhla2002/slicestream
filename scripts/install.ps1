<#
.SYNOPSIS
  Install SliceStream on Windows with SHA-256 checksum verification.
.EXAMPLE
  irm https://raw.githubusercontent.com/mohit-sankhla2002/slicestream/main/scripts/install.ps1 | iex
#>
param(
    [string]$Version = "latest",
    [string]$Repo = "mohit-sankhla2002/slicestream",
    [string]$InstallDir = (Join-Path $env:LOCALAPPDATA "SliceStream"),
    [switch]$SkipPath
)

$ErrorActionPreference = "Stop"

$Arch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture
switch ($Arch) {
    "X64"   { $Target = "x86_64-pc-windows-msvc" }
    default { throw "Unsupported Windows architecture: $Arch (currently x86_64 is supported)" }
}

if ($Version -eq "latest") {
    $Release = Invoke-RestMethod -Uri "https://api.github.com/repos/$Repo/releases/latest" -Headers @{ "User-Agent" = "slicestream-installer" }
    $Version = $Release.tag_name
    if (-not $Version) {
        throw "Could not determine latest release tag for $Repo"
    }
}

$Archive = "slicestream-$Version-$Target.zip"
$BaseUrl = "https://github.com/$Repo/releases/download/$Version"
$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("slicestream-install-" + [guid]::NewGuid().ToString("N"))

try {
    New-Item -ItemType Directory -Path $TmpDir -Force | Out-Null
    $ArchivePath = Join-Path $TmpDir $Archive
    $SumsPath = Join-Path $TmpDir "SHA256SUMS.txt"

    Write-Host "Downloading $Archive from $Repo ($Version)..."
    Invoke-WebRequest -Uri "$BaseUrl/$Archive" -OutFile $ArchivePath
    Invoke-WebRequest -Uri "$BaseUrl/SHA256SUMS.txt" -OutFile $SumsPath

    $SumLine = Get-Content -LiteralPath $SumsPath | Where-Object { $_ -match "\s+\*?$([regex]::Escape($Archive))$" } | Select-Object -First 1
    if (-not $SumLine) {
        throw "Checksum entry for $Archive not found in SHA256SUMS.txt"
    }
    $Expected = ($SumLine -split "\s+")[0].ToLowerInvariant()
    $Actual = (Get-FileHash -LiteralPath $ArchivePath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($Actual -ne $Expected) {
        throw "SHA-256 mismatch for $Archive! Expected $Expected, got $Actual"
    }

    $ExtractDir = Join-Path $TmpDir "extract"
    Expand-Archive -LiteralPath $ArchivePath -DestinationPath $ExtractDir -Force
    $SrcDir = Join-Path $ExtractDir "slicestream-$Version-$Target"

    New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
    Copy-Item -Path (Join-Path $SrcDir "*") -Destination $InstallDir -Recurse -Force

    if (-not $SkipPath) {
        $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
        if ($UserPath -notlike "*$InstallDir*") {
            $NewPath = if ($UserPath) { "$UserPath;$InstallDir" } else { $InstallDir }
            [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
            Write-Host "Added $InstallDir to your User PATH (restart terminal to pick up)."
        }
    }

    Write-Host ""
    Write-Host "SliceStream $Version installed to $InstallDir"
    Write-Host "Bundled plugins: $(Join-Path $InstallDir 'plugins')"
    Write-Host "Polyglot SDKs (Python, JS/TS, Java): $(Join-Path $InstallDir 'sdk')"
    Write-Host "Run: slicestream-server.exe serve"
}
finally {
    if (Test-Path -LiteralPath $TmpDir) {
        Remove-Item -LiteralPath $TmpDir -Recurse -Force
    }
}
