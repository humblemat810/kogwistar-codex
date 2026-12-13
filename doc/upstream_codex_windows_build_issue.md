# Upstream Issue: Codex PTY Utility Fails On Windows

## Status

Ready to report to the OpenAI Codex maintainers. The vendored source is not
modified by this repository.

## Baseline

- Repository: `openai/codex`
- Commit: `cc02805fc5bdf6690c3aae14678d5785c55909f8`
- Toolchain: `rustc 1.97.1-x86_64-pc-windows-msvc`
- Dependency: `portable-pty 0.9.0`

## Reproduction

Build a crate with this path dependency on Windows:

```toml
codex-thread-store = { path = "vendor/openai-codex/codex-rs/thread-store" }
```

The transitive `codex-utils-pty` build fails in:

- `codex-rs/utils/pty/src/win/conpty.rs`: `ConPty::raw_handle()` returns
  `winapi::ctypes::c_void`, but `pseudoconsole_handle()` returns
  `std::os::windows::io::RawHandle` (`std::ffi::c_void`).
- `codex-rs/utils/pty/src/win/procthreadattr.rs`: the same mismatch occurs in
  two `UpdateProcThreadAttribute` call paths.

Rust reports three `E0308` mismatched-type errors. The same build proceeds
past this crate on Linux because the Windows module is not compiled.

## Suggested Upstream Fix

Make the handle type conversion explicit at the portable-pty and Win32 FFI
boundaries, then add a Windows compile check for `codex-utils-pty` and
`codex-thread-store` to CI. Do not suppress the errors with a global type
alias or unrelated dependency downgrade.
