# Requires PowerShell 7.5+ and a separately started PetClinic acceptance project.
param(
    [Parameter(Mandatory)] [string] $Output,
    [string] $Project = 'opspilot-petclinic-replay',
    [string] $Python = 'python'
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$compose = @('compose', '-p', $Project, '-f', "$PSScriptRoot/compose.yaml")
$capture = "$PSScriptRoot/capture.py"
$workload = 'http://' + (docker @compose port workload-gateway 8081)
$read = 'http://' + (docker @compose port read-gateway 8080)
$loki = 'http://' + (docker @compose port loki 3100)

function Confirm-Healthy {
    $deadline = (Get-Date).AddSeconds(90)
    do {
        $probe = Invoke-WebRequest -Uri "$read/health" -TimeoutSec 8 -SkipHttpErrorCheck
        if ($probe.StatusCode -eq 200) { return }
        Start-Sleep -Seconds 2
    } while ((Get-Date) -lt $deadline)
    throw 'PetClinic did not reach HTTP 200.'
}

Confirm-Healthy
New-Item -ItemType Directory -Path $Output | Out-Null
& $Python $capture capture --origin $workload --expect healthy --output "$Output/A.json"
try {
    docker @compose stop mysql
    docker @compose ps -a --format json mysql customers-service |
        Set-Content "$Output/fault-container-states.jsonl" -Encoding utf8
    & $Python $capture capture --origin $workload --expect failed --output "$Output/B.json"
} finally {
    docker @compose start --wait --wait-timeout 80 mysql
}
Confirm-Healthy
docker @compose ps -a --format json mysql customers-service |
    Set-Content "$Output/recovered-container-states.jsonl" -Encoding utf8
& $Python $capture capture --origin $workload --expect healthy --output "$Output/C.json"
docker @compose logs --no-color --no-log-prefix workload-gateway | Set-Content "$Output/access.jsonl" -Encoding utf8
docker @compose logs --no-color --no-log-prefix customers-service | Set-Content "$Output/customers.jsonl" -Encoding utf8
docker @compose images --format json | Set-Content "$Output/images.json" -Encoding utf8
& $Python $capture publish --loki $loki --access "$Output/access.jsonl" --customers "$Output/customers.jsonl" `
    --windows "$Output/A.json" "$Output/B.json" "$Output/C.json" --output "$Output/log-provenance.json"
& $Python "$PSScriptRoot/verify_sources.py" --read-origin $read --captures $Output
