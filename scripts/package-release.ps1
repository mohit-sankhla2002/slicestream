<#
.SYNOPSIS
  Package a self-contained SliceStream release .zip archive for Windows
  including slicestream-server.exe, web console, and bundled plugins.
#>
param(
    [Parameter(Mandatory = $true)][string]$Version,
    [Parameter(Mandatory = $true)][string]$Target,
    [Parameter(Mandatory = $true)][string]$Binary,
    [string]$EventBridgeBin = "",
    [string]$OrthancCompatBin = "",
    [string]$WasmPluginDir = "",
    [string]$OutDir = "dist/release"
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path -LiteralPath $Binary -PathType Leaf)) {
    throw "Binary not found: $Binary"
}

$ArchiveName = "slicestream-$Version-$Target"
$StageDir = Join-Path ([System.IO.Path]::GetTempPath()) ("slicestream-pkg-" + [guid]::NewGuid().ToString("N"))
$PkgDir = Join-Path $StageDir $ArchiveName

try {
    New-Item -ItemType Directory -Path $PkgDir -Force | Out-Null
    New-Item -ItemType Directory -Path $OutDir -Force | Out-Null

    Copy-Item -LiteralPath $Binary -Destination (Join-Path $PkgDir "slicestream-server.exe")
    Copy-Item -Path "web" -Destination (Join-Path $PkgDir "web") -Recurse
    $WebTests = Join-Path $PkgDir "web/tests"
    if (Test-Path -LiteralPath $WebTests) {
        Remove-Item -LiteralPath $WebTests -Recurse -Force
    }

    foreach ($file in @("slicestream.example.toml", "README.md", "LICENSE-MIT", "LICENSE-APACHE")) {
        Copy-Item -LiteralPath $file -Destination (Join-Path $PkgDir $file)
    }
    if (Test-Path -LiteralPath "docs/PLUGINS.md") {
        Copy-Item -LiteralPath "docs/PLUGINS.md" -Destination (Join-Path $PkgDir "PLUGINS.md")
    }

    if ($EventBridgeBin -and (Test-Path -LiteralPath $EventBridgeBin -PathType Leaf)) {
        $Dest = Join-Path $PkgDir "plugins/event-bridge"
        New-Item -ItemType Directory -Path $Dest -Force | Out-Null
        Copy-Item -LiteralPath $EventBridgeBin -Destination (Join-Path $Dest "slicestream-plugin-event-bridge.exe")
        Copy-Item -LiteralPath "plugins/bundled/event-bridge/plugin.toml" -Destination (Join-Path $Dest "plugin.toml")
    }

    if ($OrthancCompatBin -and (Test-Path -LiteralPath $OrthancCompatBin -PathType Leaf)) {
        $Dest = Join-Path $PkgDir "plugins/orthanc-compat"
        New-Item -ItemType Directory -Path $Dest -Force | Out-Null
        Copy-Item -LiteralPath $OrthancCompatBin -Destination (Join-Path $Dest "slicestream-plugin-orthanc-compat.exe")
        Copy-Item -LiteralPath "plugins/bundled/orthanc-compat/plugin.toml" -Destination (Join-Path $Dest "plugin.toml")
    }

    if ($WasmPluginDir -and (Test-Path -LiteralPath (Join-Path $WasmPluginDir "plugin.wasm"))) {
        $PluginDest = Join-Path $PkgDir "plugins/modality-router"
        New-Item -ItemType Directory -Path $PluginDest -Force | Out-Null
        Copy-Item -LiteralPath (Join-Path $WasmPluginDir "plugin.wasm") -Destination (Join-Path $PluginDest "plugin.wasm")
        Copy-Item -LiteralPath (Join-Path $WasmPluginDir "plugin.toml") -Destination (Join-Path $PluginDest "plugin.toml")
    }

    $OutFile = Join-Path $OutDir "$ArchiveName.zip"
    if (Test-Path -LiteralPath $OutFile) {
        Remove-Item -LiteralPath $OutFile -Force
    }
    Compress-Archive -Path $PkgDir -DestinationPath $OutFile -CompressionLevel Optimal
    Write-Host "Packaged $OutFile"
}
finally {
    if (Test-Path -LiteralPath $StageDir) {
        Remove-Item -LiteralPath $StageDir -Recurse -Force
    }
}
