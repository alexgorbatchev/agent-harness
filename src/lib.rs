#![doc = include_str!("../README.md")]

pub mod invocation;
pub mod live;
pub mod process;
pub mod schema;
mod types;

pub use agent_parser::{LiveResult, ParsedEvent, TokenUsage, parse_go_duration};
pub use invocation::{Invocation, build as build_invocation};
pub use schema::{PreparedPrompt, compile_schema, prepare as prepare_prompt};
pub use types::{
    Capabilities, ConfigMode, DEFAULT_INTERRUPT_GRACE, DEFAULT_TIMEOUT, ErrorCode, ErrorMetadata,
    Harness, HarnessError, InputFormat, NoopObserver, Observer, OutputKind, RunOutcome, RunRequest,
    SchemaInput, SessionMode, Thinking, ThinkingOffSupport, redact_event,
};

use agent_parser::LiveParser;
use std::future::Future;

/// Execute a harness request or session turn synchronously using a single-threaded Tokio runtime.
pub fn run(request: &RunRequest, observer: &mut dyn Observer) -> Result<RunOutcome, HarnessError> {
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
    else {
        return Err(HarnessError::harness("Cannot initialize process runtime"));
    };
    runtime.block_on(run_async(request, observer))
}

/// Execute a harness request or session turn on the caller's Tokio runtime.
pub async fn run_async(
    request: &RunRequest,
    observer: &mut dyn Observer,
) -> Result<RunOutcome, HarnessError> {
    run_async_with_cancel(request, observer, std::future::pending()).await
}

/// Execute a harness request or session turn, cancelling when either OS signals or `cancel` fires.
pub async fn run_async_with_cancel(
    request: &RunRequest,
    observer: &mut dyn Observer,
    cancel: impl Future<Output = ()>,
) -> Result<RunOutcome, HarnessError> {
    let prepared = schema::prepare(request)?;
    let Ok(workspace) = tempfile::Builder::new().prefix("agent-harness-").tempdir() else {
        return Err(HarnessError::configuration(
            "Cannot create request workspace",
        ));
    };
    let invocation = invocation::build(request, &prepared, workspace.path())?;
    let Ok(mut live) = LiveParser::new(request.harness.name()) else {
        return Err(HarnessError::invalid_request("Unsupported harness"));
    };
    let status = process::execute_with_cancel(
        invocation,
        request.harness,
        request.timeout,
        request.interrupt_grace,
        &mut live,
        observer,
        cancel,
    )
    .await?;

    if let Some(native) = live.result()
        && native.is_error
    {
        return Err(process::classify_native_error(request.harness, native));
    }
    if !status.success() {
        return Err(HarnessError::harness("Harness exited unsuccessfully")
            .with_live_metadata(live.snapshot()));
    }
    let Some(native) = live.result() else {
        return Err(
            HarnessError::harness("Harness did not return a successful final result")
                .with_live_metadata(live.snapshot()),
        );
    };
    let (output, output_kind) = match prepared.validate_output(native) {
        Ok(value) => value,
        Err(error) => return Err(error.with_live_metadata(native)),
    };
    let outcome = RunOutcome::from_live(request.harness, native, output, output_kind);
    if workspace.close().is_err() {
        return Err(HarnessError::configuration(
            "Cannot remove request workspace",
        ));
    }
    Ok(outcome)
}
