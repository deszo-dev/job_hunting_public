$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
Set-Location $PSScriptRoot
foreach ($variant in 'base','next') {
    $dir = "gen/$variant"
    New-Item -ItemType Directory -Force $dir | Out-Null
    $schema = Get-Content -Raw operations.proto
    if ($variant -eq 'next') {
        $schema = $schema.Replace('  rpc Get(', "  rpc Cancel(GetRequest) returns (GetResponse);
  rpc Get(")
        $schema = $schema.Replace('saved_messages = 6;', "saved_messages = 6;
  string note = 7;")
    }
    $schema | Set-Content "$dir/operations.proto"
    $template = @{
        version='v2'
        plugins=@(@{
            local=@('node','node_modules/ts-proto/protoc-gen-ts_proto')
            out=$dir
            opt=@('forceLong=bigint','outputServices=default','esModuleInterop=true')
        })
    } | ConvertTo-Json -Depth 5
    & ./node_modules/.bin/buf build $dir --as-file-descriptor-set -o "gen/$variant.bin"
    & ./node_modules/.bin/buf generate $dir --template $template
}
& ./node_modules/.bin/buf breaking gen/next --against gen/base
