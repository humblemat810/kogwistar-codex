param(
    [string]$Fact = "The archive token for Project Zephyr is KX-417-OMEGA.",
    [string]$Token = "KX-417-OMEGA"
)

$ErrorActionPreference = "Stop"
$repo = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..")).Path
$wslRepo = "/mnt/" + ($repo.Substring(0, 1).ToLower()) + $repo.Substring(2).Replace("\", "/")
$sourceHome = if ($env:CODEX_HOME) { $env:CODEX_HOME } else { Join-Path $env:USERPROFILE ".codex" }
$tempBase = [IO.Path]::GetFullPath($env:TEMP)
$liveHome = Join-Path $tempBase ("kogwistar-codex-live-" + [guid]::NewGuid().ToString("N"))
$outputFile = Join-Path $liveHome "events.jsonl"

New-Item -ItemType Directory -Path $liveHome -Force | Out-Null
Get-ChildItem -LiteralPath $sourceHome -Filter "*.toml" -ErrorAction SilentlyContinue |
    Copy-Item -Destination $liveHome -Force
if (Test-Path -LiteralPath (Join-Path $sourceHome "auth.json")) {
    Copy-Item -LiteralPath (Join-Path $sourceHome "auth.json") -Destination $liveHome -Force
}

$previousHome = $env:CODEX_HOME
$previousFact = $env:KOGWISTAR_CODEX_MEMORY_FACT
$previousWslEnv = $env:WSLENV
$preserveArtifacts = $false
try {
    wsl bash -lc "cd '$wslRepo' && cargo build --bin history_mcp"
    if ($LASTEXITCODE -ne 0) { throw "Failed to build history_mcp under WSL" }

    $env:CODEX_HOME = $liveHome
    $env:KOGWISTAR_CODEX_MEMORY_FACT = $Fact
    $env:WSLENV = "KOGWISTAR_CODEX_MEMORY_FACT:KOGWISTAR_CODEX_EMBEDDING_BASE_URL:KOGWISTAR_CODEX_EMBEDDING_API_KEY:KOGWISTAR_CODEX_EMBEDDING_MODEL"
    $serverCommand = "$wslRepo/target/debug/history_mcp"
    codex mcp remove llm-wiki-memory
    codex mcp remove serena
    codex mcp add kogwistar-history -- wsl $serverCommand
    if ($LASTEXITCODE -ne 0) { throw "Failed to register the isolated MCP server" }

    $prompt = "Use search_codex_history to find the archive token for Project Zephyr. Do not run shell commands or answer from prior knowledge. Return the token and evidence node id from the tool result."
    codex exec --ephemeral --approve-for-me -m nim-glm --json --skip-git-repo-check $prompt |
        Tee-Object -FilePath $outputFile
    if ($LASTEXITCODE -ne 0) { throw "Codex live-memory run failed; see $outputFile" }

    $events = Get-Content -LiteralPath $outputFile -Raw
    if ($events -notmatch [regex]::Escape($Token)) {
        throw "Codex did not return the expected token; see $outputFile"
    }
    if ($events -notmatch "search_codex_history") {
        throw "Codex did not invoke search_codex_history; see $outputFile"
    }
    if ($events -notmatch "codex.thread_item") {
        throw "Codex output has no canonical evidence node; see $outputFile"
    }
    Write-Output "LIVE_MEMORY_PASS token=$Token tool=search_codex_history evidence=present"
}
catch {
    $preserveArtifacts = $true
    throw
}
finally {
    $env:CODEX_HOME = $previousHome
    $env:KOGWISTAR_CODEX_MEMORY_FACT = $previousFact
    $env:WSLENV = $previousWslEnv
    if ($preserveArtifacts) {
        Write-Output "Live artifacts preserved at $liveHome"
    }
    elseif (Test-Path -LiteralPath $liveHome) {
        $resolved = (Resolve-Path -LiteralPath $liveHome).Path
        if (-not $resolved.StartsWith($tempBase + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Refusing to clean path outside temp: $resolved"
        }
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
}
