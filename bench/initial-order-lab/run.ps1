param(
    [Parameter(Mandatory)][string]$Baseline,
    [Parameter(Mandatory)][string]$Candidate,
    [Parameter(Mandatory)][string]$Project,
    [Parameter(Mandatory)][int]$FirstVoucher,
    [ValidateSet('A1','B1','B2','A2','B3')][string[]]$Rounds = @('A1','B1','B2','A2'),
    [int]$Seconds = 20,
    [int]$PeakRate = 1000,
    [string]$Output = (Join-Path $PSScriptRoot 'results')
)

$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot 'compose.yml'
$labPath = $PSScriptRoot.Replace('\', '/')
$outputPath = (New-Item -ItemType Directory -Force $Output).FullName.Replace('\', '/')
$worktrees = @{ A = (Resolve-Path $Baseline).Path; B = (Resolve-Path $Candidate).Path }
$voucher = $FirstVoucher

function Invoke-Load([string]$Name, [int]$Rate, [int]$Duration, [string]$Revision, [int]$Voucher) {
    if (Test-Path -LiteralPath (Join-Path $outputPath "$Name.json.gz")) {
        throw "Raw result already exists for $Name; use a new output directory to repeat the round"
    }
    $stats = Start-Job -ArgumentList $Project -ScriptBlock {
        param($Project)
        $ids = docker ps -q --filter "label=com.docker.compose.project=$Project"
        while ($true) {
            $sample = docker stats --no-stream --format '{{json .}}' $ids
            [pscustomobject]@{
                unix_ms = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
                containers = @($sample | ConvertFrom-Json)
            } | ConvertTo-Json -Depth 4 -Compress
            Start-Sleep -Seconds 2
        }
    }
    try {
        docker run --rm --network "${Project}_default" `
            --mount "type=bind,source=$labPath,target=/lab,readonly" `
            --mount "type=bind,source=$outputPath,target=/out" `
            voucher-initial-order-lab-client:20261203 python /lab/load.py --project $Project `
            --voucher $Voucher --rate $Rate --seconds $Duration --revision $Revision --output "/out/$Name.json.gz"
        if ($LASTEXITCODE) {
            docker compose -p $Project -f $compose logs --tail 120 app
            throw "Load driver failed for $Name"
        }
    } finally {
        Stop-Job $stats
        Receive-Job $stats | Set-Content -Encoding utf8 (Join-Path $outputPath "$Name-resources.jsonl")
        Remove-Job $stats
    }
}

foreach ($round in $Rounds) {
    $tree = $worktrees[$round.Substring(0, 1)]
    if (git -C $tree status --porcelain) {
        throw "Source worktree is dirty for round $round"
    }
    $env:LAB_JAR = (Resolve-Path (Join-Path $tree 'target/voucher-engine-1.0.0.jar')).Path.Replace('\', '/')
    $revision = git -C $tree rev-parse HEAD
    if ($LASTEXITCODE) { throw 'Failed to resolve experiment revision' }
    docker compose -p $Project -f $compose up -d --force-recreate --no-deps app
    if ($LASTEXITCODE) { throw 'Failed to start experiment app' }

    Invoke-Load "$round-warmup" 150 5 $revision ($voucher++)
    Invoke-Load "$round-normal" 150 $Seconds $revision ($voucher++)
    Invoke-Load "$round-peak" $PeakRate $Seconds $revision ($voucher++)
}
