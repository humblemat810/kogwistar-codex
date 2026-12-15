$ErrorActionPreference = "Stop"
$repo = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..")).Path
$wslRepo = "/mnt/" + ($repo.Substring(0, 1).ToLower()) + $repo.Substring(2).Replace("\", "/")
$sourceHome = if ($env:CODEX_HOME) { $env:CODEX_HOME } else { Join-Path $env:USERPROFILE ".codex" }
$tempBase = [IO.Path]::GetFullPath($env:TEMP)
$liveHome = Join-Path $tempBase ("kogwistar-codex-core-" + [guid]::NewGuid().ToString("N"))
$outputFile = Join-Path $liveHome "events.jsonl"

New-Item -ItemType Directory -Path $liveHome -Force | Out-Null
Get-ChildItem -LiteralPath $sourceHome -Filter "*.toml" -ErrorAction SilentlyContinue |
    Copy-Item -Destination $liveHome -Force
if (Test-Path -LiteralPath (Join-Path $sourceHome "auth.json")) {
    Copy-Item -LiteralPath (Join-Path $sourceHome "auth.json") -Destination $liveHome -Force
}

$preserveArtifacts = $false
try {
    wsl bash -lc "cd '$wslRepo' && cargo build --bin kogwistar_codex"
    if ($LASTEXITCODE -ne 0) { throw "Failed to build kogwistar_codex under WSL" }

    $env:WSLENV = "LITELLM_MASTER_KEY:NVIDIA_ROUTER_KEY:OPENAI_API_KEY"
    $wslHome = "/mnt/" + $liveHome.Substring(0, 1).ToLower() + $liveHome.Substring(2).Replace("\", "/")
    wsl bash -lc "export CODEX_HOME='$wslHome'; cd '$wslRepo'; ./target/debug/kogwistar_codex 'Return exactly CORE-WIRED-OK'" |
        Tee-Object -FilePath $outputFile
    if ($LASTEXITCODE -ne 0) { throw "Kogwistar Codex core run failed; see $outputFile" }

    $events = Get-Content -LiteralPath $outputFile -Raw
    if ($events -notmatch "CORE-WIRED-OK") {
        throw "Codex did not return the expected model response; see $outputFile"
    }
    $historyLine = $events -split "`r?`n" | Where-Object { $_ -match '"type":"kogwistar.history"' } |
        Select-Object -Last 1
    if (-not $historyLine) {
        throw "No Kogwistar history summary was emitted; see $outputFile"
    }
    $history = $historyLine | ConvertFrom-Json
    if ([int]$history.items -lt 2) {
        throw "Kogwistar history has no persisted turn items; see $outputFile"
    }
    if ([int]$history.revision -lt 1) {
        throw "Kogwistar history revision did not advance; see $outputFile"
    }
    Write-Output "CORE_WRITE_THROUGH_PASS items=$($history.items) revision=$($history.revision) thread=$($history.thread_id)"
}
catch {
    $preserveArtifacts = $true
    throw
}
finally {
    if ($preserveArtifacts) {
        Write-Output "Core experiment artifacts preserved at $liveHome"
    }
    elseif (Test-Path -LiteralPath $liveHome) {
        $resolved = (Resolve-Path -LiteralPath $liveHome).Path
        if (-not $resolved.StartsWith($tempBase + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Refusing to clean path outside temp: $resolved"
        }
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
}
