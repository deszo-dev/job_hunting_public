#requires -Version 7.4
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Push-Location $PSScriptRoot
$network = "p5-$([guid]::NewGuid().ToString('N'))"
$server = 'rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620'
$curl = 'curlimages/curl:8.17.0@sha256:935d9100e9ba842cdb060de42472c7ca90cfe9a7c96e4dacb55e79e560b3ff40'
$id = $netId = $null
$names = 'RUSTFS_ACCESS_KEY','RUSTFS_SECRET_KEY','LAB_ENDPOINT','LAB_NETWORK','LAB_CURL','RUST_S3_SKIP_LOCATION_CONSTRAINT'
$old = @{}
foreach ($name in $names) { $old[$name] = [Environment]::GetEnvironmentVariable($name) }
try {
    cargo build --locked
    if ($LASTEXITCODE) { throw 'Ошибка сборки' }
    $netId = docker network create --label io.deszo.project=job-hunting-p5 $network
    if (!$netId) { throw 'Сеть не создана' }
    $env:LAB_CURL = $curl
    $env:LAB_NETWORK = $network
    $env:RUSTFS_ACCESS_KEY = [guid]::NewGuid().ToString('N').Substring(0,18)
    $env:RUSTFS_SECRET_KEY = [guid]::NewGuid().ToString('N')
    $id = docker run --rm -d --network $network --network-alias store --label io.deszo.project=job-hunting-p5 `
        --log-driver none --memory 1g --tmpfs /data:rw,size=256m,mode=1777 -p 127.0.0.1::9000 `
        -e RUSTFS_ACCESS_KEY -e RUSTFS_SECRET_KEY -e RUSTFS_CONSOLE_ENABLE=false $server
    if (!$id) { throw 'Сервер не создан' }
    $env:LAB_ENDPOINT = 'http://' + (docker port $id 9000/tcp)
    for ($i = 0; $i -lt 60; $i++) {
        try {
            $r = Invoke-WebRequest "$env:LAB_ENDPOINT/" -SkipHttpErrorCheck -TimeoutSec 2 -NoProxy
            if ($r.StatusCode -lt 500) { break }
        } catch { }
        Start-Sleep -Milliseconds 500
    }
    if ($i -eq 60) { throw 'S3 не готов' }
    $env:RUST_S3_SKIP_LOCATION_CONSTRAINT = "1"
    cargo run --locked
    if ($LASTEXITCODE) { throw 'Ошибка эксперимента' }
    docker stop $id
    $id = $null
    cargo run --locked -- outage
} finally {
    foreach ($name in $names) { [Environment]::SetEnvironmentVariable($name, $old[$name]) }
    Pop-Location
    try { if ($id) { docker stop $id } }
    finally { if ($netId) { docker network rm $netId } }
}
