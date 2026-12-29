`agent-harness` is a Rust library for launching, configuring, and supervising installed Claude Code (`claude`), Codex (`codex`), and Antigravity (`agy`) harnesses through one typed interface, for tools that need uniform harness execution without duplicating native CLI plumbing.

# What It Does

- **Unified harness invocation**: Runs fresh one-shot requests, persistent resumable sessions, or long-lived two-way interactive sessions across `claude`, `codex`, and `agy`.
- **Live two-way session runtime**: Exposes `live::LiveSession`, `live::LiveProcess`, and `live::discover_models` for bidirectional prompts, mid-turn steering, approval/dialog responses, interrupts, and process-group teardown.
- **Capability reporting**: Exposes each harness's supported options (resume, named agents, dollar budgets, session cost, effort levels, thinking controls) so callers can validate features before launch.
- **Schema and config validation**: Validates JSON input/output schemas locally (no network `$ref` fetches) and checks Claude and Antigravity JSON overlays against bundled native settings schemas before spawning a process.
- **Process-tree ownership**: Isolates spawned harnesses in a process group (or Windows Job Object), interrupts gracefully on timeout so harnesses can flush cost and usage, and terminates surviving descendants.
- **Typed failures with surviving metadata**: Classifies budget exhaustion, model/API errors, timeouts, cancellations, and invalid outputs while retaining observed session ID, model, token usage, and session cost.
- **Live event and native record hooks**: Streams normalized `agent-parser` events and optional untouched native JSON records through an observer trait.

# How It Works

1. Build a `RunRequest` with the target `Harness`, prompt, optional input/schemas, configuration baseline, timeout, and `SessionMode` (`Fresh` or `Session`).
2. Call `run(&request, &mut observer)` (blocking) or `run_async(&request, &mut observer)` (inside an existing Tokio runtime).
3. `agent-harness` validates inputs, schemas, and native settings, stages disposable files in a temporary directory, spawns the native executable, and streams stdout through `agent-parser`.
4. After the process exits and any output schema validates, `agent-harness` cleans up the temporary workspace and returns `RunOutcome` or a typed `HarnessError`.

# How it Really Works

- Authentication belongs entirely to the installed harness. `agent-harness` never reads, copies, or logs credential stores and sends native stderr to null so secrets cannot leak into caller diagnostics.
- Clean mode suppresses personal and project customizations while keeping native authentication and administrator policy: `--safe-mode --setting-sources ""` on Claude, `--ignore-user-config --ignore-rules` plus untrusted project overrides on Codex, and default agent mode (file edits need permission) with slash commands disabled on Antigravity.
- Disposable settings and output-schema files are written into a private OS temporary directory per run and removed before returning success or error.
- On timeout, Unix targets send `SIGINT` to the harness and keep draining stdout for up to `interrupt_grace` (default 5 seconds) so the harness can emit a final cost/usage record before `SIGKILL` terminates the process group.
- Budget caps (`max_budget_usd`) are enforced natively on Claude (`--max-budget-usd`) and fail before launch with `ErrorCode::UnsupportedOption` on Codex and Antigravity.
- `agent` runs the request as a named native agent definition through `--agent` on Claude and Antigravity, and fails before launch with `ErrorCode::UnsupportedOption` on Codex. The harness resolves the name from its own agent directories.
- `run()` creates a single-threaded Tokio runtime per call; callers already running on Tokio should use `run_async()`.

# Prerequisites

- Rust 2024 edition toolchain.
- At least one installed, authenticated harness executable on `PATH` (or passed via `RunRequest::executable`): Claude Code, Codex, or Antigravity (`agy`).

# Installation

Pin the Git commit SHA in `Cargo.toml`:

```toml
[dependencies]
agent-harness = { git = "https://github.com/alexgorbatchev/agent-harness.git", rev = "<commit-sha>" }
```

# Quick Start

```rust,no_run
use agent_harness::{Harness, NoopObserver, RunRequest, SessionMode, run};
use std::time::Duration;

let mut request = RunRequest::new(Harness::Claude, "Reply with OK");
request.timeout = Duration::from_secs(60);
request.session = SessionMode::Session { resume_id: None };
request.max_budget_usd = Some(1.0);

let outcome = run(&request, &mut NoopObserver)?;
println!("{:?} ({:?})", outcome.output, outcome.session_id);
# Ok::<(), agent_harness::HarnessError>(())
```

# API

| Export | Signature | Description |
| :--- | :--- | :--- |
| `run` | `(&RunRequest, &mut dyn Observer) -> Result<RunOutcome, HarnessError>` | Execute a request or session turn synchronously |
| `run_async` | `async (&RunRequest, &mut dyn Observer) -> Result<RunOutcome, HarnessError>` | Execute a request or session turn on an existing Tokio runtime |
| `run_async_with_cancel` | `async (&RunRequest, &mut dyn Observer, impl Future<Output = ()>) -> Result<RunOutcome, HarnessError>` | Execute with both OS signal and caller-triggered cancellation |
| `Harness::parse` | `(&str) -> Result<Harness, HarnessError>` | Parse `claude`, `codex`, `agy`, or `antigravity` |
| `Harness::capabilities` | `(self) -> Capabilities` | Report native feature support for a harness |
| `Observer` | trait | Receive `started`, normalized `ParsedEvent`, and optional untouched native JSON records |

# Configuration

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `config_mode` | `ConfigMode` | `ConfigMode::Inherit` | Inherit native settings or suppress customizations (`Clean`) |
| `config_file` | `Option<PathBuf>` | `None` | Claude JSON, Codex TOML, or Antigravity JSON overlay |
| `home_dir` | `Option<PathBuf>` | `None` | Alternate harness home (`CLAUDE_CONFIG_DIR`, `CODEX_HOME`, or `HOME`) |
| `session` | `SessionMode` | `SessionMode::Fresh` | Ephemeral request or persistent/resumed session |
| `max_budget_usd` | `Option<f64>` | `None` | Per-call USD spending limit (Claude only) |
| `agent` | `Option<String>` | `None` | Named native agent to run as (Claude and Antigravity) |
| `timeout` | `Duration` | `5m` | Execution deadline before graceful interrupt and process-group kill |
| `interrupt_grace` | `Duration` | `5s` | Grace window after `SIGINT` before killing the process group |

# License

[MIT](https://github.com/alexgorbatchev/agent-harness/blob/main/LICENSE), copyright 2026 Alex Gorbatchev.
