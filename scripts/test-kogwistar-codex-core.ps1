# CODEX-08 provider-backed E2E gate. Docker-only; WSL is never used.
#
# The six frozen observable assertions run against newline-delimited JSON
# events on the binary's stdout:
#   1. startup_gate_open         - memory pipeline gate open, internal-thread runner
#   2. durable_rollout_claimed   - old eligible rollout claimed from durable history
#   3. internal_thread_started   - Internal(MemoryConsolidation) thread with exact sources
#   4. memory_artifacts_valid    - MEMORY.md non-empty, memory_summary.md first line v1
#   5. internal_thread_terminated - spawned thread reaches its terminal lifecycle state
#   6. internal_history_durable  - fresh reader observes persisted internal history

[CmdletBinding()]
param(
    [string] $BuilderContainer = "codex-rust-builder",
    [string] $PostgresContainer = "kogwistar-postgres",
    [string] $Model = "nim-qwen4",
    [switch] $SkipBuild
)

$ErrorActionPreference = "Stop"
$remoteRepo = "/workspace"
$binRel = "target/docker-codex08/debug/kogwistar_codex"
$remoteBin = "$remoteRepo/$binRel"
$remoteHome = "/workspace/e2e-codex08-home"
$dsn = "postgresql://postgres:kogwistar@kogwistar-postgres:5432/codex"
$routerHost = "nvidia-codex-router-router-1"
$routerKey = $env:NVIDIA_ROUTER_KEY
if (-not $routerKey) {
    throw "NVIDIA_ROUTER_KEY must be set for the provider-backed E2E run"
}

$tempBase = [IO.Path]::GetFullPath($env:TEMP)
$runDir = Join-Path $tempBase ("kogwistar-codex08-e2e-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $runDir -Force | Out-Null
$preserve = $true

function Save-HostArtifacts {
    param([string] $Name, [string] $Content)
    $path = Join-Path $runDir $Name
    Set-Content -LiteralPath $path -Value $Content -Encoding utf8
}

function Read-EventLines {
    param([string[]] $Lines)
    $events = @()
    foreach ($line in $Lines) {
        if ($line -match '"type"\s*:\s*"kogwistar\.') {
            $events += ($line | ConvertFrom-Json)
        }
    }
    return ,$events
}

try {
    # --- preflight ------------------------------------------------------------
    $running = docker ps --format "{{.Names}}"
    if ($running -notcontains $BuilderContainer) { throw "builder container $BuilderContainer is not running" }
    if ($running -notcontains $PostgresContainer) { throw "postgres container $PostgresContainer is not running" }
    docker exec $BuilderContainer bash -lc "getent hosts $routerHost >/dev/null"
    if ($LASTEXITCODE -ne 0) { throw "builder cannot resolve router host $routerHost" }
    docker exec $BuilderContainer bash -lc "getent hosts $PostgresContainer >/dev/null"
    if ($LASTEXITCODE -ne 0) { throw "builder cannot resolve postgres host $PostgresContainer" }

    # --- build ----------------------------------------------------------------
    if (-not $SkipBuild) {
        Write-Output "building kogwistar_codex in $BuilderContainer ..."
        docker exec -e CARGO_TARGET_DIR=/workspace/target/docker-codex08 -w $remoteRepo $BuilderContainer cargo build --bin kogwistar_codex
        if ($LASTEXITCODE -ne 0) { throw "cargo build failed" }
    }
    docker exec $BuilderContainer bash -lc "test -x $remoteBin"
    if ($LASTEXITCODE -ne 0) { throw "binary $remoteBin missing; run without -SkipBuild" }

    # --- isolated CODEX_HOME with container-local provider config --------------
    $configToml = @"
model = "$Model"
model_provider = "nvidia_router"
model_reasoning_effort = "low"
model_catalog_url = "http://${routerHost}:4000/v1/models"

[features]
memories = true

[model_providers.nvidia_router]
name = "NVIDIA Router"
base_url = "http://${routerHost}:4000/v1"
env_key = "NVIDIA_ROUTER_KEY"
wire_api = "responses"

[memories]
version = "v1"
generate_memories = true
use_memories = true
extract_model = "$Model"
consolidation_model = "$Model"
"@
    $configPath = Join-Path $runDir "config.toml"
    Set-Content -LiteralPath $configPath -Value $configToml -Encoding ascii

    $sourceHome = if ($env:CODEX_HOME) { $env:CODEX_HOME } else { Join-Path $env:USERPROFILE ".codex" }
    $authSource = Join-Path $sourceHome "auth.json"
    if (-not (Test-Path -LiteralPath $authSource)) { throw "auth.json not found at $authSource" }

    docker exec $BuilderContainer bash -lc "rm -rf $remoteHome && mkdir -p $remoteHome"
    if ($LASTEXITCODE -ne 0) { throw "failed to reset $remoteHome" }
    docker cp $configPath "${BuilderContainer}:$remoteHome/config.toml"
    if ($LASTEXITCODE -ne 0) { throw "failed to copy config.toml" }
    docker cp $authSource "${BuilderContainer}:$remoteHome/auth.json"
    if ($LASTEXITCODE -ne 0) { throw "failed to copy auth.json" }

    # --- seed run: persist one interactive (cli) thread in durable Postgres ----
    Write-Output "seed run: persisting one cli thread in durable mode ..."
    $seedLines = @(docker exec -e CODEX_HOME=$remoteHome -e NVIDIA_ROUTER_KEY=$routerKey -e RUST_LOG=warn `
        $BuilderContainer $remoteBin --session-source cli --postgres-dsn $dsn --model $Model "Return exactly CORE-WIRED-OK" 2>&1 |
        ForEach-Object { [string]$_ })
    $seedExit = $LASTEXITCODE
    Save-HostArtifacts "seed-events.txt" ($seedLines -join "`n")
    if ($seedExit -ne 0) { throw "seed run failed (exit $seedExit); see $runDir\seed-events.txt" }
    $seedEvents = Read-EventLines $seedLines
    $seedHistory = $seedEvents | Where-Object { $_.type -eq "kogwistar.history" } | Select-Object -Last 1
    if (-not $seedHistory -or -not $seedHistory.thread_id) {
        throw "seed run emitted no kogwistar.history event; see $runDir\seed-events.txt"
    }
    $seedThread = [string] $seedHistory.thread_id
    Write-Output "seed thread persisted: $seedThread"

    # --- backdate the seed thread so it is an old eligible rollout -------------
    # Default idle window is 6h and max age 10d; 12h ago sits inside [max-age, idle].
    $oldStamp = (Get-Date).ToUniversalTime().AddHours(-12).ToString("yyyy-MM-ddTHH:mm:ssZ")
    # The binary's graph scope is "codex", so the store creates the codex schema
    # with codex.gke_nodes; leftover test schemas in this shared database make
    # unqualified names ambiguous, so the table is always schema-qualified.
    $nodesTable = "codex.gke_nodes"
    $tableExists = docker exec $PostgresContainer psql -U postgres -d codex -t -A -c `
        "SELECT to_regclass('$nodesTable') IS NOT NULL"
    if ($LASTEXITCODE -ne 0 -or ([string] $tableExists).Trim() -ne "t") { throw "$nodesTable does not exist in database codex" }
    $backdated = docker exec $PostgresContainer psql -U postgres -d codex -t -A -c `
        "UPDATE $nodesTable SET metadata = jsonb_set(metadata, '{updated_at}', to_jsonb('$oldStamp'::text)) WHERE id = 'codex.thread:$seedThread' RETURNING metadata->>'updated_at'"
    if ($LASTEXITCODE -ne 0) { throw "failed to backdate seed thread $seedThread" }
    if (-not ([string] $backdated).Trim()) { throw "no node row updated for codex.thread:$seedThread in $nodesTable" }
    Write-Output "backdated seed thread updated_at to $oldStamp (table $nodesTable)"

    # --- E2E run: startup pipeline claims the old rollout and spawns the thread -
    # Remove any artifacts from the seed run so artifact validity is proven fresh.
    docker exec $BuilderContainer bash -lc "rm -rf $remoteHome/memories"
    if ($LASTEXITCODE -ne 0) { throw "failed to clear memory artifacts before the E2E run" }
    Write-Output "E2E run: exercising the provider-backed memory pipeline ..."
    $e2eLines = @(docker exec -e CODEX_HOME=$remoteHome -e NVIDIA_ROUTER_KEY=$routerKey -e RUST_LOG=warn `
        $BuilderContainer $remoteBin --postgres-dsn $dsn --model $Model "Return exactly CORE-WIRED-OK" 2>&1 |
        ForEach-Object { [string]$_ })
    $e2eExit = $LASTEXITCODE
    Save-HostArtifacts "e2e-events.txt" ($e2eLines -join "`n")
    if ($e2eExit -ne 0) { throw "E2E run failed (exit $e2eExit); see $runDir\e2e-events.txt" }
    $e2eEvents = Read-EventLines $e2eLines

    # Assertion 1: startup_gate_open
    $gate = $e2eEvents | Where-Object { $_.type -eq "kogwistar.memory_startup_gate" } | Select-Object -First 1
    if (-not $gate -or $gate.gate -ne "open" -or $gate.runner -ne "internal_thread") {
        throw "startup_gate_open: no open memory startup gate with the internal-thread runner"
    }
    Write-Output "PASS 1/6 startup_gate_open"

    # Assertion 2: durable_rollout_claimed
    $startup = $e2eEvents | Where-Object { $_.type -eq "kogwistar.memory_startup" } | Select-Object -Last 1
    if (-not $startup -or $startup.outcome -ne "completed") {
        throw "durable_rollout_claimed: startup pipeline did not complete (outcome: $($startup.outcome))"
    }
    if ([int] $startup.stage1_claimed -lt 1) {
        throw "durable_rollout_claimed: stage1_claimed=$($startup.stage1_claimed), expected >= 1"
    }
    Write-Output "PASS 2/6 durable_rollout_claimed stage1_claimed=$($startup.stage1_claimed)"

    # Assertion 3: internal_thread_started
    $started = $e2eEvents | Where-Object { $_.type -eq "kogwistar.internal_thread_started" } | Select-Object -First 1
    if (-not $started -or -not $started.thread_id) {
        throw "internal_thread_started: no internal consolidation thread was started"
    }
    $sourceProps = @($started.session_source.PSObject.Properties)
    if ($sourceProps.Count -ne 1 -or $sourceProps[0].Name -ne "internal" -or $sourceProps[0].Value -ne "memory_consolidation") {
        throw "internal_thread_started: unexpected session_source $($started.session_source | ConvertTo-Json -Compress)"
    }
    if ($started.thread_source -ne "memory_consolidation") {
        throw "internal_thread_started: thread_source=$($started.thread_source), expected memory_consolidation"
    }
    if ($started.turn_trigger -ne "memory_consolidation") {
        throw "internal_thread_started: turn_trigger=$($started.turn_trigger), expected memory_consolidation"
    }
    $internalThread = [string] $started.thread_id
    Write-Output "PASS 3/6 internal_thread_started thread=$internalThread"

    # Assertion 4: memory_artifacts_valid
    docker exec $BuilderContainer bash -lc "test -s $remoteHome/memories/MEMORY.md"
    if ($LASTEXITCODE -ne 0) { throw "memory_artifacts_valid: $remoteHome/memories/MEMORY.md missing or empty" }
    $summaryFirstLine = docker exec $BuilderContainer bash -lc "head -n 1 $remoteHome/memories/memory_summary.md"
    if ($LASTEXITCODE -ne 0) { throw "memory_artifacts_valid: memory_summary.md unreadable" }
    if (([string] $summaryFirstLine).Trim() -ne "v1") {
        throw "memory_artifacts_valid: memory_summary.md first line is '$summaryFirstLine', expected 'v1'"
    }
    Write-Output "PASS 4/6 memory_artifacts_valid"

    # Assertion 5: internal_thread_terminated
    $terminated = $e2eEvents | Where-Object {
        $_.type -eq "kogwistar.internal_thread_terminated" -and $_.thread_id -eq $internalThread
    } | Select-Object -First 1
    if (-not $terminated) {
        throw "internal_thread_terminated: thread $internalThread never reached its terminal lifecycle state"
    }
    Write-Output "PASS 5/6 internal_thread_terminated"

    # Assertion 6: internal_history_durable (fresh reader, fresh process)
    $verifyLines = @(docker exec -e CODEX_HOME=$remoteHome -e RUST_LOG=warn `
        $BuilderContainer $remoteBin --verify-thread-history $internalThread --postgres-dsn $dsn 2>&1 |
        ForEach-Object { [string]$_ })
    $verifyExit = $LASTEXITCODE
    Save-HostArtifacts "verify-events.txt" ($verifyLines -join "`n")
    if ($verifyExit -ne 0) { throw "internal_history_durable: fresh reader failed (exit $verifyExit)" }
    $verifyEvents = Read-EventLines $verifyLines
    $verifyHistory = $verifyEvents | Where-Object { $_.type -eq "kogwistar.history" } | Select-Object -First 1
    if (-not $verifyHistory) { throw "internal_history_durable: fresh reader emitted no history summary" }
    if ([int] $verifyHistory.items -lt 1) { throw "internal_history_durable: items=$($verifyHistory.items), expected >= 1" }
    if ([int] $verifyHistory.revision -lt 1) { throw "internal_history_durable: revision=$($verifyHistory.revision), expected >= 1" }
    Write-Output "PASS 6/6 internal_history_durable items=$($verifyHistory.items) revision=$($verifyHistory.revision)"

    $preserve = $false
    Write-Output "CODEX08_E2E_PASS frozen=6 pass=6 fail=0 unrun=0 seed_thread=$seedThread internal_thread=$internalThread"
}
catch {
    Write-Output "CODEX08_E2E_FAIL: $_"
    throw
}
finally {
    if ($preserve) {
        $keptHome = Join-Path $runDir "container-home"
        New-Item -ItemType Directory -Path $keptHome -Force | Out-Null
        docker cp "${BuilderContainer}:$remoteHome" $keptHome 2>$null
        Write-Output "E2E artifacts preserved at $runDir (host events and container home copy)"
    }
    elseif (Test-Path -LiteralPath $runDir) {
        $resolved = (Resolve-Path -LiteralPath $runDir).Path
        if (-not $resolved.StartsWith($tempBase + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Refusing to clean path outside temp: $resolved"
        }
        Remove-Item -LiteralPath $resolved -Recurse -Force
    }
}
