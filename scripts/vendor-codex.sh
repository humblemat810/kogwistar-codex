#!/usr/bin/env bash
set -euo pipefail

codex_rev="cc02805fc5bdf6690c3aae14678d5785c55909f8"
codex_dir="vendor/openai-codex"

if [[ ! -d "${codex_dir}/.git" ]]; then
    mkdir -p vendor
    git clone --filter=blob:none --no-checkout https://github.com/openai/codex.git "${codex_dir}"
fi

current_rev="$(git -C "${codex_dir}" rev-parse HEAD 2>/dev/null || true)"
if [[ "${current_rev}" != "${codex_rev}" ]]; then
    git -C "${codex_dir}" fetch --depth 1 origin "${codex_rev}"
    git -C "${codex_dir}" checkout --detach "${codex_rev}"
fi

test "$(git -C "${codex_dir}" rev-parse HEAD)" = "${codex_rev}"

codex_patch="$(pwd)/patches/openai-codex/${codex_rev}.patch"
if [[ -f "${codex_patch}" ]] && ! git -C "${codex_dir}" diff --quiet; then
    echo "Codex vendor already contains tracked patches; leaving as-is"
elif [[ -f "${codex_patch}" ]]; then
    echo "Applying tracked Codex vendor patch"
    git -C "${codex_dir}" apply "${codex_patch}"
fi
