# agent-harness

Shared Rust library for invoking and managing installed Claude Code, Codex, and Antigravity (`agy`) harnesses.

## Commands

- `just setup`: fetch locked Cargo dependencies.
- `just fmt` / `just fmt-check`: format or check Rust sources.
- `just lint`: run Clippy with warnings as errors.
- `just test` / `just test-affected`: run unit, integration, and doc tests.
- `just coverage`: enforce 90% line and function coverage across non-test sources.
- `just check`: aggregate formatting, Clippy, tests, coverage, and doc build.

## Contract

- Keep all harness-specific discovery, native CLI flags, settings schema validation, TOML override encoding, session/resume wiring, capability reporting, process-tree management, and error classification in this crate. Callers should not branch on harness names.
- Delegate live stream protocol decoding to `agent-parser` rather than duplicating harness protocol parsers here.
- Validate Claude and Antigravity settings against the bundled native schemas (`src/schemas/`) before launching a harness. Keep upstream provenance and licensing (`SOURCE.md` and `LICENSE`) with the assets.
- Never read, copy, or log native authentication files or raw harness stderr. Clean mode suppresses customizations while preserving native authentication and administrator policy.
- Always stage temporary settings and output schema files inside an owned OS temporary directory and remove it before returning.
- On timeout, interrupt the harness first with a bounded grace window so it can flush final cost/usage records, then terminate the entire process group. Preserve observed session ID, model, usage, and cost on failures.
- Keep tests offline and hermetic using local child-process fixtures. Maintain at least 90% line and function coverage.
