#requires -Version 7.4
param([switch]$Manual)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location $PSScriptRoot
$previous = $env:NATS_URL
$container = $null
try {
    ./generate.ps1
    & ./node_modules/.bin/tsc
    $ext = if ($IsWindows) { '.exe' } else { '' }
    New-Item -ItemType Directory -Force run | Out-Null
    $flags = if ($Manual) { @("--features","manual") } else { @() }
    cargo build --locked --target-dir target @flags
    Copy-Item "target/debug/rpc-lab$ext" "run/base$ext" -Force
    cargo build --locked --target-dir target @flags --features next
    Copy-Item "target/debug/rpc-lab$ext" "run/next$ext" -Force
    $image = 'nats@sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523'
    $container = docker run --rm -d -p 127.0.0.1::4222 $image
    $env:NATS_URL = 'nats://' + (docker port $container 4222/tcp)
    for ($i=0; $i -lt 50; $i++) {
        if (docker logs $container 2>&1 | Select-String 'Server is ready') { break }
        Start-Sleep -Milliseconds 100
    }
    if ($i -eq 50) { throw 'NATS не запустился' }
    node dist/test.js
} finally {
    $env:NATS_URL = $previous
    Pop-Location
    if ($container) { docker stop $container | Out-Null }
}
